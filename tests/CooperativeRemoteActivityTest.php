<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class CooperativeRemoteActivityTest extends TestCase
{
    private string $directory;

    protected function setUp(): void
    {
        if (!CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Remote activity supervision requires Unix process control.');
        }
        $this->directory = sys_get_temp_dir().'/dw-remote-owner-'.bin2hex(random_bytes(8));
        self::assertTrue(mkdir($this->directory, 0700));
    }

    protected function tearDown(): void
    {
        if (isset($this->directory)) {
            foreach (glob($this->directory.'/*') ?: [] as $file) { unlink($file); }
            rmdir($this->directory);
        }
    }

    public static function stopProvider(): array
    {
        return [['cancel'], ['lease'], ['backend'], ['mismatch'], ['shutdown']];
    }

    /** @return iterable<string, array{bool, string, string}> */
    public static function endedActivities(): iterable
    {
        foreach (['in the worker' => false, 'in its own process' => true] as $name => $cooperative) {
            foreach (['returns', 'throws'] as $end) {
                foreach (['cancelled', 'expired'] as $attempt) {
                    yield "{$name}, {$end}, {$attempt}" => [$cooperative, $end, $attempt];
                }
            }
        }
        yield 'in the worker, heartbeat, cancelled' => [false, 'heartbeat', 'cancelled'];
    }

    /** sdk-php#804: with wait_cancellation_completed, the Server waits for this before it wakes the workflow. */
    #[DataProvider('endedActivities')]
    public function testAnActivityThatEndedAfterItsCancellationIsConfirmedAsStopped(bool $cooperative, string $end, string $attempt): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->closedAttempt = $attempt;
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue',
            workerId: 'owner', activityProcesses: $cooperative,
            diagnosticListener: static function (string $event) use ($transport): void { $transport->events[] = $event; });
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($end, $transport): string {
            if ($end === 'heartbeat') {
                $transport->status['can_continue'] = false;
                $transport->status['cancel_requested'] = true;
                $context->heartbeat();
            }

            return $end === 'returns' ? 'done' : throw new RuntimeException('it fails');
        });
        self::assertTrue($worker->tick(0));

        self::assertCount($end === 'returns' ? 1 : 0, $transport->completions);
        self::assertCount($end === 'returns' ? 0 : 1, $transport->failures);
        self::assertSame($attempt === 'cancelled' ? ['local-request'] : [], array_column($transport->acknowledgments, 'request_id'));
        self::assertNotContains('worker.activity_cancellation_acknowledgement_failed', $transport->events);
    }

    #[DataProvider('stopProvider')]
    public function testBlockedRemoteCallbackStopsWithoutProgressOrLatePublication(string $reason): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $pids = [];
        $worker = $this->worker($transport, $pids, $reason === 'shutdown' ? 0.0 : null);
        $transport->onAcknowledgment = static function () use (&$pids): void {
            self::assertCount(2, $pids);
            foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0), 'Receipt cannot precede actual process stop.'); }
        };
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered, $reason, $worker): void {
            if (!is_file($entered)) { return; }
            if ($reason === 'backend') { throw new TransportException('status unavailable'); }
            if ($reason === 'shutdown') { $worker->requestShutdown(); return; }
            if ($reason === 'mismatch') { $transport->status['lease_owner'] = 'replacement'; return; }
            $transport->status['can_continue'] = false;
            $transport->status['cancel_requested'] = $reason === 'cancel';
            $transport->status['reason'] = $reason === 'cancel' ? 'activity_cancelled' : 'lease_expired';
            if ($reason === 'cancel') { $transport->status['cancellation_acknowledgement'] = RemoteOwnerTransport::receipt(); }
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return 'too late';
        });
        $started = microtime(true);
        self::assertTrue($worker->tick(0));
        self::assertLessThan(3, microtime(true) - $started);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->userHeartbeats);
        self::assertSame($reason === 'cancel' ? [['activity_attempt_id' => 'attempt', 'lease_owner' => 'owner', 'request_id' => 'local-request']] : [],
            $transport->acknowledgments);
        if ($reason === 'cancel') {
            self::assertContains('worker.activity_cancelled', $transport->events);
            self::assertNotContains('worker.claim_aborted', $transport->events);
        }
        self::assertCount(2, $pids);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
        foreach ($transport->requests as $request) {
            self::assertSame('1.20', $request['headers']['X-Durable-Workflow-Protocol-Version'] ?? '1.20');
            self::assertGreaterThanOrEqual(1, $request['timeout']);
            self::assertLessThanOrEqual(5, $request['timeout']);
        }
    }

    /** @return iterable<string, array{list<float>, bool, ?float, bool}> when signals arrive, whether every process gets them, the time limit, whether the activity finishes */
    public static function stopSignals(): iterable
    {
        yield 'one signal' => [[0.0], false, null, true];
        yield 'one signal to every process, as from systemd' => [[0.0], true, null, true];
        yield 'one signal, delivered twice' => [[0.0, 0.2], true, null, true];
        yield 'a second signal' => [[0.0, 1.2], false, null, false];
        yield 'a time limit' => [[0.0], false, 1.0, false];
        yield 'a time limit that is long enough' => [[0.0], false, 30.0, true];
    }

    /**
     * A worker that is asked to stop finishes its running activity (sdk-php#831).
     *
     * @param list<float> $signals
     */
    #[DataProvider('stopSignals')]
    public function testAStoppingWorkerFinishesItsActivity(array $signals, bool $everyProcess, ?float $limit, bool $finishes): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $pids = [];
        $worker = $this->worker($transport, $pids, $limit);
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered, $finishes): string {
            file_put_contents($entered, 'entered');
            for ($end = microtime(true) + ($finishes ? 2.5 : 20); microtime(true) < $end;) { usleep(20_000); }
            return 'finished';
        });
        // The signals come from outside, while the worker waits for its activity.
        $sender = pcntl_fork();
        if ($sender === 0) {
            $owner = posix_getppid();
            for ($end = microtime(true) + 15; !is_file($entered) && microtime(true) < $end;) { usleep(10_000); }
            $started = microtime(true);
            foreach ($signals as $at) {
                usleep((int) max(1, ($started + $at - microtime(true)) * 1e6));
                $targets = [$owner];
                foreach ($everyProcess ? (glob('/proc/[0-9]*/stat') ?: []) : [] as $file) {
                    if (preg_match('/^(\d+) \(.*\) \S (\d+)/s', (string) @file_get_contents($file), $process) === 1
                        && in_array((int) $process[2], $targets, true) && (int) $process[1] !== getmypid()) {
                        $targets[] = (int) $process[1];
                    }
                }
                foreach ($targets as $target) { posix_kill($target, SIGTERM); }
            }
            posix_kill(getmypid(), SIGKILL);
        }
        try {
            $started = microtime(true);
            $worker->run(0);
        } finally {
            pcntl_waitpid($sender, $status);
            pcntl_signal(SIGTERM, SIG_DFL);
            pcntl_signal(SIGINT, SIG_DFL);
        }

        self::assertFileExists($entered);
        self::assertCount($finishes ? 1 : 0, $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame($finishes ? [] : ['Worker shutdown abandoned its remote activity claim.'], $transport->aborts);
        self::assertLessThan(10, microtime(true) - $started);
        self::assertCount(1, array_filter($transport->requests, static fn (array $request): bool => str_ends_with($request['uri'], '/activity-tasks/poll')));
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    /** A status request without an answer doesn't stop the callback (sdk-php#773). */
    public function testAnActivityKeepsRunningWhileTheServerCannotBeReached(): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $pids = [];
        $unanswered = 0;
        $worker = $this->worker($transport, $pids);
        $transport->observe = static function () use ($entered, &$unanswered): void {
            if (!is_file($entered) || $unanswered === 3) { return; }
            throw ++$unanswered === 2 ? new TransportException('Bad gateway.', status: 502)
                : new TransportException('Connection refused.', transientConnectionFailure: true);
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): string {
            file_put_contents($entered, 'entered');
            for ($until = microtime(true) + 4; microtime(true) < $until;) { usleep(50_000); }
            return 'finished';
        });
        $worker->tick(0);
        self::assertSame(3, $unanswered);
        self::assertCount(1, $transport->completions);
        self::assertSame('finished', (new \DurableWorkflow\Codec\AvroPayloadCodec())->decode($transport->completions[0]['result']['blob']));
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->aborts);
        self::assertCount(1, array_keys($transport->events, 'worker.activity_observation_unanswered', true));
    }

    public function testACancellationIsNoticedOnceTheServerAnswersAgain(): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $pids = [];
        $unanswered = 0;
        $worker = $this->worker($transport, $pids);
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered, &$unanswered): void {
            if (!is_file($entered)) { return; }
            if (++$unanswered <= 2) { throw new TransportException('Connection refused.', transientConnectionFailure: true); }
            $transport->status['can_continue'] = false;
            $transport->status['cancel_requested'] = true;
            $transport->status['reason'] = 'activity_cancelled';
            $transport->status['cancellation_acknowledgement'] = RemoteOwnerTransport::receipt();
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): never {
            file_put_contents($entered, 'entered');
            sleep(60);
            throw new RuntimeException('Late callback must not run.');
        });
        $started = microtime(true);
        $worker->tick(0);
        self::assertLessThan(10, microtime(true) - $started);
        self::assertCount(1, $transport->acknowledgments);
        self::assertSame([], $transport->completions);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    /** Without an answer, the lease the Server last confirmed is all this attempt has. */
    public function testAnUnansweredActivityStopsWhenItsLeaseEnds(): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $pids = [];
        $ends = microtime(true) + 3;
        $transport->status['lease_expires_at'] = \DateTimeImmutable::createFromFormat('U.u', sprintf('%.6F', $ends))->format('Y-m-d\TH:i:s.uP');
        $worker = $this->worker($transport, $pids);
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered, $ends): void {
            if (is_file($entered) && microtime(true) < $ends + 2) { throw new TransportException('Connection refused.', transientConnectionFailure: true); }
            $transport->status['can_continue'] = !is_file($entered);
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): never {
            file_put_contents($entered, 'entered');
            sleep(60);
            throw new RuntimeException('Late callback must not run.');
        });
        $worker->tick(0);
        self::assertGreaterThanOrEqual($ends, microtime(true));
        // Then the worker asks whether the activity was cancelled, until the Server is back.
        self::assertLessThan($ends + 7, microtime(true));
        self::assertSame(['Remote activity ownership or execution deadline elapsed.'], $transport->aborts);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    /** The registration is over, but the attempt's status and lease are what decide about the activity. */
    public function testASupersededWorkerFinishesItsRunningActivity(): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->supersededHeartbeats = true;
        $entered = $this->directory.'/entered';
        // An hour passes once the activity runs, so a worker heartbeat is due.
        $worker = new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'owner', activityProcesses: true, stopOnStaleRegistration: true,
            clock: static fn (): float => microtime(true) + (is_file($entered) ? 3600 : 0));
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): string {
            file_put_contents($entered, 'entered');
            usleep(2_500_000);
            return 'finished';
        });
        try {
            $worker->run(0);
            self::fail('A superseded worker stops.');
        } catch (\DurableWorkflow\Exception\ServerException $stopped) {
            self::assertSame('worker_registration_superseded', $stopped->reason);
        }
        self::assertCount(1, $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertGreaterThan(1, $transport->supersededAnswers);
    }

    /** The worker finishes what it's doing first. A workflow task goes back to the queue when the worker registers again. */
    #[TestWith([true])]
    #[TestWith([false])]
    public function testASupersededWorkerReportsItsActivityBeforeItRegistersAgain(bool $activityProcesses): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->supersededHeartbeats = true;
        $entered = $this->directory.'/entered';
        $worker = null;
        $worker = new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'owner', activityProcesses: $activityProcesses,
            diagnosticListener: static function (string $event) use (&$worker, $transport): void {
                if ($event === 'worker.reregistered') {
                    $transport->supersededHeartbeats = false;
                    $worker->requestShutdown();
                }
            },
            clock: static fn (): float => microtime(true) + (is_file($entered) ? 3600 : 0));
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): string {
            file_put_contents($entered, 'entered');
            usleep(1_500_000);
            return 'finished';
        });
        $worker->run(0);

        self::assertCount(1, $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame(['register', 'complete', 'register'], $transport->order);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testAWorkerWhoseIdIsTakenReportsItsRunningActivityBeforeItStops(bool $activityProcesses): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->supersededHeartbeats = true;
        $transport->registrationRefusal = 'lease_credential_mismatch';
        $entered = $this->directory.'/entered';
        $worker = new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'owner', activityProcesses: $activityProcesses,
            clock: static fn (): float => microtime(true) + (is_file($entered) ? 3600 : 0));
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): string {
            file_put_contents($entered, 'entered');
            usleep(1_500_000);
            return 'finished';
        });
        try {
            $worker->run(0);
            self::fail('The worker has to stop.');
        } catch (\RuntimeException $stopped) {
            self::assertStringStartsWith('Another process has registered the worker ID "owner"', $stopped->getMessage());
        }
        self::assertSame(['register', 'complete'], $transport->order);
        self::assertSame([], $transport->failures);
    }

    public static function invalidReceiptProvider(): array
    {
        return [
            ['absent', null], ['request_id', ''], ['root_request_id', []],
            ['cleanup_deadline_at', null], ['cancellation_history_event_id', false],
            ['callback_state', 'fenced'], ['cancel_requested', false], ['heartbeat_recorded', true],
            ['task_id', 'another-task'], ['activity_attempt_id', 'another-attempt'],
            ['lease_owner', 'another-owner'], ['can_continue', true],
        ];
    }

    #[DataProvider('invalidReceiptProvider')]
    public function testStopWithoutCanonicalCancellationCannotProduceReceipt(string $field, mixed $value): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered, $field, $value): void {
            if (!is_file($entered)) { return; }
            $transport->status['can_continue'] = false;
            $transport->status['cancel_requested'] = true;
            $receipt = RemoteOwnerTransport::receipt();
            if (in_array($field, ['cancel_requested', 'heartbeat_recorded', 'task_id', 'activity_attempt_id', 'lease_owner', 'can_continue'], true)) { $transport->status[$field] = $value; }
            else { $receipt[$field] = $value; }
            $transport->status['cancellation_acknowledgement'] = $field === 'absent' ? null : $receipt;
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): never {
            file_put_contents($entered, 'entered');
            sleep(60);
            throw new RuntimeException('Late callback must not run.');
        });
        $worker->tick(0);
        self::assertSame([], $transport->acknowledgments);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        $event = $field === 'cancel_requested' ? 'worker.activity_cancellation_acknowledgement_skipped'
            : 'worker.activity_cancellation_acknowledgement_failed';
        self::assertContains($event, $transport->events);
        self::assertNotContains('worker.activity_cancellation_acknowledged', $transport->events);
        $report = array_values(array_filter($transport->diagnostics, static fn (array $entry): bool => $entry['event'] === $event));
        self::assertCount(1, $report);
        self::assertTrue($report[0]['context']['callback_stopped']);
        self::assertSame('task', $report[0]['context']['task_id']);
        self::assertSame('attempt', $report[0]['context']['activity_attempt_id']);
        self::assertCount(2, $pids);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    public static function failedAcknowledgmentProvider(): array
    {
        return [['transport'], ['refused'], ['mismatched'], ['unproved']];
    }

    #[DataProvider('failedAcknowledgmentProvider')]
    public function testUnprovedReceiptCannotBeReportedAsAcceptedOrPublishAResult(string $failure): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->acknowledgmentFailure = $failure;
        $entered = $this->directory.'/entered';
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered): void {
            if (!is_file($entered)) { return; }
            $transport->status['can_continue'] = false;
            $transport->status['cancel_requested'] = true;
            $transport->status['cancellation_acknowledgement'] = RemoteOwnerTransport::receipt();
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): never {
            file_put_contents($entered, 'entered');
            sleep(60);
            throw new RuntimeException('Late callback must not run.');
        });
        $worker->tick(0);
        self::assertCount(1, $transport->acknowledgments);
        self::assertNotContains('worker.activity_cancellation_acknowledged', $transport->events);
        self::assertContains('worker.activity_cancellation_acknowledgement_failed', $transport->events);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->userHeartbeats);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    public static function transientReceiptProvider(): array
    {
        return [['status'], ['connection'], ['upstream'], ['lost_reply'], ['database']];
    }

    #[DataProvider('transientReceiptProvider')]
    public function testJoinedCallbackReceiptRecoversTransientFailureWithOriginalIdentity(string $fault): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->transientAcknowledgmentFault = $fault === 'status' ? null : $fault;
        $entered = $this->directory.'/entered';
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $statusFailed = false;
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered, $fault, &$statusFailed, &$pids): void {
            if (!is_file($entered)) { return; }
            $transport->status['can_continue'] = false;
            $transport->status['cancel_requested'] = true;
            $transport->status['cancellation_acknowledgement'] = RemoteOwnerTransport::receipt();
            if ($fault === 'status' && !$statusFailed && count($pids) === 2
                && !posix_kill($pids[0], 0) && !posix_kill($pids[1], 0)) {
                $statusFailed = true;
                throw new TransportException('Stop receipt discovery connection failed.', transientConnectionFailure: true);
            }
        };
        $transport->onAcknowledgment = static function () use (&$pids): void {
            foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0), 'A receipt requires a stopped and joined callback.'); }
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): never {
            file_put_contents($entered, 'entered');
            sleep(60);
            throw new RuntimeException('Stopped callback must not resume.');
        });
        $started = microtime(true);
        $worker->tick(0);
        self::assertLessThan(3, microtime(true) - $started);
        self::assertSame($fault === 'status', $statusFailed);
        self::assertCount($fault === 'status' ? 1 : 2, $transport->acknowledgments);
        foreach ($transport->acknowledgments as $request) {
            self::assertSame(['activity_attempt_id' => 'attempt', 'lease_owner' => 'owner', 'request_id' => 'local-request'], $request);
        }
        self::assertContains('worker.activity_cancellation_acknowledged', $transport->events);
        self::assertNotContains('worker.activity_cancellation_acknowledgement_failed', $transport->events);
        self::assertSame(1, $transport->retainedStopReceipts);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->userHeartbeats);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    public static function receiptBudgetProvider(): array
    {
        return [['expired'], ['invalid'], ['original_deadline'], ['persistent'], ['refused']];
    }

    #[DataProvider('receiptBudgetProvider')]
    public function testJoinedStopReportCannotRestartBudgetOrPublishAfterRefusal(string $fault): void
    {
        $transport = new RemoteOwnerTransport();
        $entered = $this->directory.'/entered';
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $transport->persistentTransientFailure = in_array($fault, ['persistent', 'original_deadline', 'expired'], true);
        $transport->transientAcknowledgmentFault = match ($fault) { 'invalid' => null, 'refused' => 'refused', default => 'connection' };
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($entered, $fault, &$pids): void {
            if (!is_file($entered)) { return; }
            $transport->status['can_continue'] = false;
            $transport->status['cancel_requested'] = true;
            $receipt = RemoteOwnerTransport::receipt();
            if ($fault === 'expired') { $receipt['cleanup_deadline_at'] = '2000-01-01T00:00:00Z'; }
            if ($fault === 'invalid') { $receipt['cleanup_deadline_at'] = '2026-02-30T00:00:00Z'; }
            if (in_array($fault, ['original_deadline', 'persistent'], true) && count($pids) === 2
                && !posix_kill($pids[0], 0) && !posix_kill($pids[1], 0)) {
                $receipt['cleanup_deadline_at'] = (new \DateTimeImmutable($fault === 'persistent' ? '+6 seconds' : '+1 second'))
                    ->modify('+200 milliseconds')->format('Y-m-d\TH:i:s.uP');
            }
            $transport->status['cancellation_acknowledgement'] = $receipt;
        };
        $transport->onAcknowledgment = static function () use (&$pids, $fault): void {
            foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
            if ($fault === 'original_deadline') { usleep(350_000); }
        };
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): never {
            file_put_contents($entered, 'entered');
            sleep(60);
            throw new RuntimeException('Stopped callback must not resume.');
        });
        $started = microtime(true);
        $worker->tick(0);
        self::assertLessThan($fault === 'persistent' ? 8 : 3, microtime(true) - $started);
        // The report is sent at least once, and again until the cleanup time is over: after 0.25, 0.5, 1 and 2 seconds.
        self::assertCount(match ($fault) { 'persistent' => 5, 'original_deadline' => 2, 'invalid' => 0, default => 1 }, $transport->acknowledgments);
        self::assertSame(0, $transport->retainedStopReceipts);
        self::assertNotContains('worker.activity_cancellation_acknowledged', $transport->events);
        self::assertContains('worker.activity_cancellation_acknowledgement_failed', $transport->events);
        self::assertSame(in_array($fault, ['persistent', 'original_deadline'], true) ? 1 : 0,
            count(array_keys($transport->events, 'worker.activity_cancellation_acknowledgement_retrying', true)));
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->userHeartbeats);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    public function testUserProgressIsProxiedAndResultTypesSurvive(): void
    {
        $transport = new RemoteOwnerTransport();
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $worker->registerActivity('remote', static function (ActivityContext $context): array {
            $context->heartbeat(['message' => 'authored', 'current' => 1]);
            return ['bytes' => \DurableWorkflow\Codec\AvroBinaryValue::fromBytes("\0\xff"), 'value' => 42, 'null' => null];
        });
        $worker->tick(0);
        self::assertCount(1, $transport->userHeartbeats);
        self::assertSame(['message' => 'authored', 'current' => 1], $transport->userHeartbeats[0]['details']);
        self::assertCount(1, $transport->completions);
        $decoded = (new \DurableWorkflow\Codec\AvroPayloadCodec())->decode($transport->completions[0]['result']['blob']);
        self::assertInstanceOf(\DurableWorkflow\Codec\AvroBinaryValue::class, $decoded['bytes']);
        self::assertSame("\0\xff", $decoded['bytes']->bytes);
        self::assertSame(42, $decoded['value']);
        self::assertNull($decoded['null']);
        self::assertSame([], $transport->failures);
    }

    /**
     * cloud#752: a cooperative remote activity's user heartbeat rides out a
     * transient Server error like the inline heartbeat, instead of abandoning
     * its claim. Each copy carries the original attempt and lease.
     */
    public function testUserHeartbeatRidesOutA500ThenA503WithRetryAfter(): void
    {
        $transport = new RemoteOwnerTransport();
        $serverError = ['reason' => 'server_error', 'message' => 'Database runtime credential authentication is enabled but unavailable.'];
        $unavailable = ['message' => 'Service Unavailable'];
        $transport->heartbeatFaults = [
            TransportException::fromResponse(500, $serverError, json_encode($serverError, JSON_THROW_ON_ERROR)),
            TransportException::fromResponse(503, $unavailable, json_encode($unavailable, JSON_THROW_ON_ERROR), ['retry-after' => '4']),
        ];
        $pids = [];
        $now = (float) time();
        $slept = 0.0;
        $retries = [];
        $worker = new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'owner', activityProcesses: true,
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $microseconds) use (&$now, &$slept): void {
                // Injected: simulated time only, the test never really sleeps.
                $now += $microseconds / 1_000_000;
                $slept += $microseconds / 1_000_000;
            },
            transientPollRetryObserver: static function (string $operation, int $attempt, float $delay) use (&$retries): void {
                $retries[] = [$operation, $attempt, $delay];
            },
            diagnosticListener: static function (string $event, array $context) use (&$pids, $transport): void {
                $transport->events[] = $event;
                if ($event === 'worker.activity_process_started') { $pids = [$context['relay_pid'], $context['callback_pid']]; }
                if ($event === 'worker.claim_aborted') { $transport->aborts[] = $context['message']; }
            });
        $worker->registerActivity('remote', static function (ActivityContext $context): string {
            $context->heartbeat(['progress' => 1]);

            return 'done after heartbeat';
        });
        $started = microtime(true);
        self::assertTrue($worker->tick(0));
        self::assertLessThan(3, microtime(true) - $started, 'Retry waits use the injected sleeper.');

        self::assertSame([], $transport->aborts, 'The claim was not abandoned.');
        self::assertNotContains('worker.claim_aborted', $transport->events);
        self::assertSame([], $transport->failures);
        self::assertCount(3, $transport->userHeartbeats, 'A 500, a 503, then the heartbeat that is recorded.');
        self::assertCount(1, array_unique(array_map('serialize', $transport->userHeartbeats)),
            'Repeated with its original attempt, lease and details.');
        self::assertSame('attempt', $transport->userHeartbeats[0]['activity_attempt_id']);
        self::assertSame('owner', $transport->userHeartbeats[0]['lease_owner']);
        self::assertSame(['progress' => 1], $transport->userHeartbeats[0]['details']);
        self::assertSame([['activity_heartbeat', 1], ['activity_heartbeat', 2]],
            array_map(static fn (array $retry): array => [$retry[0], $retry[1]], $retries));
        self::assertGreaterThanOrEqual(0.0, $retries[0][2]);
        self::assertLessThanOrEqual(0.25, $retries[0][2], 'The first retry waits within the jitter ceiling.');
        self::assertSame(4.0, $retries[1][2], 'The 503 waits its Retry-After.');
        self::assertEqualsWithDelta($retries[0][2] + $retries[1][2], $slept, 0.001);
        self::assertCount(1, $transport->completions);
        self::assertSame('done after heartbeat',
            (new \DurableWorkflow\Codec\AvroPayloadCodec())->decode($transport->completions[0]['result']['blob']));
        self::assertCount(2, $pids);
        foreach ($pids as $pid) { self::assertFalse(posix_kill($pid, 0)); }
    }

    public function testReceivedRetryAndWorkflowIdentityReachTheSupervisedCallback(): void
    {
        foreach ([[], ['attempt_number' => 3, 'retry_policy' => ['max_attempts' => 3, 'future' => [true]],
            'workflow_id' => 'workflow', 'run_id' => 'original-run']] as $metadata) {
            $transport = new RemoteOwnerTransport();
            $transport->taskMetadata = $metadata;
            $pids = [];
            $worker = $this->worker($transport, $pids);
            $worker->registerActivity('remote', static fn (ActivityContext $context): array => [
                'attempt' => $context->retryInfo->attemptNumber,
                'policy' => $context->retryInfo->policy(),
                'provided' => $context->retryInfo->policyProvided,
                'last' => $context->retryInfo->isLastConfiguredAttempt(),
                'workflow_id' => $context->workflowId,
                'run_id' => $context->runId,
            ]);
            self::assertTrue($worker->tick(0));
            self::assertSame([], $transport->failures);
            self::assertCount(1, $transport->completions);
            $result = (new \DurableWorkflow\Codec\AvroPayloadCodec())->decode($transport->completions[0]['result']['blob']);
            self::assertSame($metadata['attempt_number'] ?? 1, $result['attempt']);
            self::assertSame($metadata['retry_policy'] ?? null, $result['policy']);
            self::assertSame($metadata !== [], $result['provided']);
            self::assertSame($metadata === [] ? null : true, $result['last']);
            self::assertSame($metadata['workflow_id'] ?? null, $result['workflow_id']);
            self::assertSame($metadata['run_id'] ?? null, $result['run_id']);
        }
    }

    public function testTheReceivedHeartbeatCheckpointReachesTheSupervisedCallback(): void
    {
        $transport = new RemoteOwnerTransport();
        $transport->pollEnvelope = ['server_capabilities' => ['activity_heartbeat_resume' => ['supported' => true, 'version' => 1]]];
        $transport->taskMetadata = ['attempt_number' => 2, 'namespace' => 'default', 'workflow_id' => 'workflow',
            'run_id' => 'run', 'activity_execution_id' => 'execution',
            'last_heartbeat_details' => ['cursor' => 7], 'last_heartbeat_at' => '2026-11-14T09:00:00.123456789Z'];
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $worker->registerActivity('remote', static function (ActivityContext $context): array {
            $context->heartbeat(['cursor' => 8]);

            return ['version' => $context->heartbeatResumeVersion(), 'details' => $context->lastHeartbeatDetails(),
                'at' => $context->lastHeartbeatAt()];
        });
        self::assertTrue($worker->tick(0));
        self::assertSame([], $transport->failures);
        self::assertSame([['cursor' => 8]], array_column($transport->userHeartbeats, 'details'));
        $result = (new \DurableWorkflow\Codec\AvroPayloadCodec())->decode($transport->completions[0]['result']['blob']);
        self::assertSame(['version' => 1, 'details' => ['cursor' => 7], 'at' => '2026-11-14T09:00:00.123456789Z'], $result);
    }

    public function testOwnershipLossDiscardsAResultBeforeEncoding(): void
    {
        $transport = new RemoteOwnerTransport();
        $ready = $this->directory.'/ready';
        $transport->observe = static function (RemoteOwnerTransport $transport) use ($ready): void {
            if (is_file($ready)) { $transport->status['can_continue'] = false; }
        };
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($ready): \stdClass {
            file_put_contents($ready, 'ready');
            return new \stdClass();
        });
        $worker->tick(0);
        self::assertFileExists($ready);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
    }

    public static function failureProvider(): array
    {
        return [['business'], ['cancelled']];
    }

    #[DataProvider('failureProvider')]
    public function testApplicationFailurePreservesItsOriginalClassification(string $kind): void
    {
        $transport = new RemoteOwnerTransport();
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($kind): never {
            throw $kind === 'business' ? new RemoteOwnerBusinessFailure('original') : new ActivityCancelled('authored cancel');
        });
        $worker->tick(0);
        self::assertSame([], $transport->completions);
        self::assertCount(1, $transport->failures);
        self::assertSame($kind === 'business' ? RemoteOwnerBusinessFailure::class : ActivityCancelled::class,
            $transport->failures[0]['failure']['type']);
        self::assertSame($kind === 'cancelled', $transport->failures[0]['failure']['non_retryable']);
    }

    public static function deadlineProvider(): array
    {
        return [['lease_expires_at'], ['heartbeat'], ['start_to_close'], ['schedule_to_close'], ['invalid']];
    }

    #[DataProvider('deadlineProvider')]
    public function testExpiredOrInvalidObservedDeadlinePreventsCallbackStart(string $field): void
    {
        $transport = new RemoteOwnerTransport();
        $expired = '2000-01-01T00:00:00Z';
        if ($field === 'invalid') { $transport->status['lease_expires_at'] = 'tomorrow'; }
        elseif ($field === 'lease_expires_at') { $transport->status[$field] = $expired; }
        else { $transport->status['deadlines'] = [$field => $expired]; }
        $entered = $this->directory.'/entered';
        $pids = [];
        $worker = $this->worker($transport, $pids);
        $worker->registerActivity('remote', static function (ActivityContext $context) use ($entered): string {
            file_put_contents($entered, 'unsafe');
            return 'unsafe';
        });
        $worker->tick(0);
        self::assertFileDoesNotExist($entered);
        self::assertSame([], $pids);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
    }

    private function worker(RemoteOwnerTransport $transport, array &$pids, ?float $shutdownTimeout = null): Worker
    {
        return new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'owner', activityProcesses: true, shutdownTimeoutSeconds: $shutdownTimeout,
            diagnosticListener: static function (string $event, array $context) use (&$pids, $transport): void {
                $transport->events[] = $event;
                $transport->diagnostics[] = ['event' => $event, 'context' => $context];
                if ($event === 'worker.activity_process_started') { $pids = [$context['relay_pid'], $context['callback_pid']]; }
                if ($event === 'worker.claim_aborted') { $transport->aborts[] = $context['message']; }
            });
    }
}

final class RemoteOwnerBusinessFailure extends RuntimeException {}

final class RemoteOwnerTransport implements BoundedTransport
{
    public array $taskMetadata = [];
    public array $pollEnvelope = [];
    public array $status = ['task_id' => 'task', 'activity_attempt_id' => 'attempt', 'lease_owner' => 'owner',
        'can_continue' => true, 'cancel_requested' => false, 'heartbeat_recorded' => false,
        'reason' => null, 'lease_expires_at' => '2100-01-01T00:00:00Z'];
    public array $completions = [];
    public array $failures = [];
    public array $userHeartbeats = [];
    public array $requests = [];
    public array $aborts = [];
    public array $acknowledgments = [];
    public array $events = [];
    public array $diagnostics = [];
    public ?string $acknowledgmentFailure = null;
    public ?string $transientAcknowledgmentFault = null;
    public bool $persistentTransientFailure = false;
    public int $retainedStopReceipts = 0;
    public ?\Closure $onAcknowledgment = null;
    public ?\Closure $observe = null;
    /** @var list<\Throwable> Thrown, in order, by the next user heartbeats. */
    public array $heartbeatFaults = [];
    /** Answer worker heartbeats as the Server does after another worker took over this worker's tasks. */
    public bool $supersededHeartbeats = false;
    public string $registrationRefusal = 'worker_registration_superseded';
    /** @var list<string> The registrations and the outcomes, in the order of their arrival. */
    public array $order = [];
    public int $supersededAnswers = 0;
    /** Refuse the activity's outcome as Server 3.74.0 does after the attempt was "cancelled" or "expired". */
    public ?string $closedAttempt = null;
    private bool $polled = false;

    private function refuse(string $outcome): void
    {
        if ($this->closedAttempt === null) { return; }
        $this->status['can_continue'] = false;
        $this->status['cancel_requested'] = $this->closedAttempt === 'cancelled';
        $this->status['reason'] = $this->closedAttempt === 'cancelled' ? 'activity_cancelled' : 'lease_expired';
        $this->status['cancellation_acknowledgement'] = $this->closedAttempt === 'cancelled' ? self::receipt() : null;
        $refusal = ['outcome' => $outcome, 'recorded' => false, 'reason' => 'stale_attempt', 'task_id' => 'task',
            'activity_attempt_id' => 'attempt'] + ($outcome === 'failed' ? [] : ['lease_owner' => 'owner',
                'attempt_status' => $this->closedAttempt, 'activity_status' => $this->closedAttempt === 'cancelled' ? 'cancelled' : 'pending', 'task_status' => 'cancelled']);
        throw TransportException::fromResponse(409, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
    }

    public function supportsBoundedRequests(): bool { return true; }

    public static function receipt(): array
    {
        return ['request_id' => 'local-request', 'root_request_id' => 'root-request',
            'cleanup_deadline_at' => '2100-01-01T00:00:00Z', 'cancellation_history_event_id' => 'cancel-history',
            'callback_state' => 'unknown', 'history_event_id' => null, 'acknowledged_at' => null,
            'received_after_deadline' => null];
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        $this->requests[] = ['uri' => $uri, 'headers' => $headers, 'body' => $body, 'timeout' => $timeoutSeconds];
        return $this->send($method, $uri, $headers, $body);
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        if (str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.77.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => ['cooperative_cancellation' => true]]];
        }
        if (in_array(basename($uri), ['register', 'complete'], true)) { $this->order[] = basename($uri); }
        if (str_ends_with($uri, '/worker/register')) { return ['registered' => true]; }
        if (str_ends_with($uri, '/activity-tasks/poll')) {
            if ($this->polled) { return ['task' => null]; }
            $this->polled = true;
            return $this->pollEnvelope + ['task' => $this->taskMetadata + ['task_id' => 'task', 'activity_attempt_id' => 'attempt', 'lease_owner' => 'owner',
                'activity_type' => 'remote', 'attempt_number' => 1, 'arguments' => null, 'payload_codec' => 'avro']];
        }
        if (str_ends_with($uri, '/poll')) { return ['task' => null]; }
        if (str_ends_with($uri, '/status')) {
            $this->observe?->__invoke($this);
            return $this->status;
        }
        if (str_ends_with($uri, '/activity-tasks/task/heartbeat')) {
            $this->userHeartbeats[] = $body;
            if ($this->heartbeatFaults !== []) { throw array_shift($this->heartbeatFaults); }
            return array_replace($this->status, ['heartbeat_recorded' => true]);
        }
        if ($this->supersededHeartbeats && str_ends_with($uri, '/worker/heartbeat')) {
            ++$this->supersededAnswers;
            $refusal = ['reason' => $this->registrationRefusal, 'worker_id' => 'owner'];
            throw TransportException::fromResponse(409, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
        }
        if (str_ends_with($uri, '/worker/heartbeat')) { return ['heartbeat_recorded' => true]; }
        if (str_ends_with($uri, '/acknowledge-cancellation')) {
            $this->onAcknowledgment?->__invoke();
            $this->acknowledgments[] = $body;
            if ($this->acknowledgmentFailure === 'transport') { throw new TransportException('Receipt transport unavailable.'); }
            if ((count($this->acknowledgments) === 1 || $this->persistentTransientFailure) && $this->transientAcknowledgmentFault !== null) {
                if ($this->transientAcknowledgmentFault === 'lost_reply') { $this->retainedStopReceipts = 1; }
                throw match ($this->transientAcknowledgmentFault) {
                    'upstream' => new TransportException('Temporary upstream unavailable.', status: 503),
                    'database' => new TransportException('Storage is unavailable.', 503, ['reason' => 'storage_unavailable']),
                    'refused' => new TransportException('No.', 503, ['reason' => 'gone', 'retryable' => false]),
                    default => new TransportException('Stop receipt connection interrupted.', transientConnectionFailure: true),
                };
            }
            $duplicate = $this->retainedStopReceipts === 1;
            if ($this->acknowledgmentFailure === null) { $this->retainedStopReceipts = 1; }
            return ['task_id' => 'task', 'activity_attempt_id' => 'attempt', 'lease_owner' => 'owner',
                'request_id' => $this->acknowledgmentFailure === 'mismatched' ? 'other' : $body['request_id'],
                'acknowledged' => $this->acknowledgmentFailure !== 'refused', 'duplicate' => $duplicate,
                'reason' => $this->acknowledgmentFailure === 'refused' ? 'stale' : null,
                'history_event_id' => $this->acknowledgmentFailure === 'unproved' ? null : 'stop-history', 'heartbeat_recorded' => false];
        }
        if (str_ends_with($uri, '/complete')) { $this->completions[] = $body; $this->refuse('completed'); return ['recorded' => true]; }
        if (str_ends_with($uri, '/fail')) { $this->failures[] = $body; $this->refuse('failed'); return ['recorded' => true]; }
        if ($method === 'DELETE' && str_ends_with($uri, '/worker/registrations/owner')) { return ['worker_id' => 'owner', 'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0]; }
        throw new RuntimeException('Unexpected remote worker request: '.$uri);
    }
}
