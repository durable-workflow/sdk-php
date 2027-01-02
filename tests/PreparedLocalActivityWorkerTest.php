<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\Registration;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Transport\RequestBudget;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationPolicy;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class PreparedLocalActivityWorkerTest extends TestCase
{
    private string $directory;

    protected function setUp(): void
    {
        if (!CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Prepared callback execution requires Unix process control.');
        }
        $this->directory = sys_get_temp_dir().'/dw-prepared-worker-'.bin2hex(random_bytes(8));
        self::assertTrue(mkdir($this->directory, 0700));
    }

    protected function tearDown(): void
    {
        if (isset($this->directory)) {
            foreach (glob($this->directory.'/*') ?: [] as $file) { unlink($file); }
            rmdir($this->directory);
        }
    }

    public function test_prepared_activity_retains_parent_ids_with_unknown_server_retry_snapshot(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static fn (ActivityContext $context): array => [
            'workflow_id' => $context->workflowId, 'run_id' => $context->runId,
            'activity_execution_id' => $context->activityExecutionId,
            'provided' => $context->retryInfo->policyProvided, 'last' => $context->retryInfo->isLastConfiguredAttempt(),
        ]);
        $worker->run(0);
        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->operations('outcome'));
        $command = $transport->completions[0]['commands'][0];
        self::assertSame('complete_workflow', $command['type']);
        self::assertSame(['workflow_id' => 'workflow', 'run_id' => 'run', 'activity_execution_id' => 'backend-execution-1',
            'provided' => false, 'last' => null],
            (new AvroPayloadCodec())->decodeEnvelope($command['result']));
    }

    public function test_managed_worker_checkpoints_once_and_executes_more_than_three_admitted_calls(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $worker = $this->worker($transport);
        $calls = $this->directory.'/calls';
        $prefixCalls = 0;
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use (&$prefixCalls): int {
            $prefix = $context->sideEffect(static function () use (&$prefixCalls): int { ++$prefixCalls; return 10; });
            $result = 0;
            for ($i = 0; $i < 5; ++$i) { $result += $context->localActivity('effect', [$prefix + $i], ['cancellation_policy' => 'try_cancel']); }
            return $result;
        });
        $worker->registerActivity('effect', static function (ActivityContext $context, int $value) use ($calls): int {
            file_put_contents($calls, $context->activityAttemptId.'\n', FILE_APPEND);
            return $value;
        });
        $worker->run(0);
        self::assertSame([], $transport->failures);
        self::assertSame(1, $prefixCalls);
        self::assertCount(1, $transport->operations('checkpoint'));
        $checkpoint = $transport->operations('checkpoint')[0]['body'];
        self::assertSame(
            \DurableWorkflow\Worker\PreparedLocalCheckpointId::for('task', 'original', 4, $checkpoint['start_sequence'], $checkpoint['commands']),
            $checkpoint['checkpoint_id'],
        );
        self::assertCount(5, $transport->operations('prepare'));
        self::assertCount(5, $transport->operations('outcome'));
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame(60, (new AvroPayloadCodec())->decodeEnvelope($transport->completions[0]['commands'][0]['result']));
        self::assertSame(5, substr_count((string) file_get_contents($calls), 'backend-attempt-'));
        self::assertContains('prepared_local_activities', $transport->registration['capabilities']);
        foreach ($transport->localRequests as $request) {
            self::assertSame('original', $request['body']['lease_owner']);
            self::assertSame(4, $request['body']['workflow_task_attempt']);
        }
        foreach ($transport->historyRequests as $request) {
            self::assertSame('opaque-origin', $request['next_history_page_token']);
            self::assertSame(4, $request['workflow_task_attempt']);
        }
    }

    public function test_real_application_heartbeat_uses_its_separate_endpoint(): void
    {
        $transport = new PreparedWorkerTransport();
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) =>
            $context->localActivity('effect', [], ['cancellation_policy' => 'try_cancel', 'heartbeat_timeout' => 8]));
        $worker->registerActivity('effect', static function (ActivityContext $context): string {
            $context->heartbeat(['phase' => 'real application progress']);
            usleep(1_300_000); // After a second, the worker asks by itself.
            return 'done';
        });
        $worker->tick(0);
        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->operations('heartbeat'));
        self::assertSame(['details' => ['phase' => 'real application progress']], $transport->operations('heartbeat')[0]['body']['progress']);
        self::assertNotEmpty($transport->operations('control'));
        foreach ($transport->operations('control') as $request) {
            self::assertSame(true, $request['body']['renew_lease']);
            self::assertArrayNotHasKey('progress', $request['body']);
        }
    }

    /**
     * Only the worker's own question renews the lease, so heartbeats mustn't take its place. If the answers to them get lost, the
     * answer to that question shows a limit that the worker doesn't know yet.
     */
    #[\PHPUnit\Framework\Attributes\TestWith([0])]
    #[\PHPUnit\Framework\Attributes\TestWith([2])]
    public function testHeartbeatsDontStopTheRenewalOfTheLease(int $outage): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->heartbeatsFailForSeconds = $outage;
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'original', activityProcesses: true);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', [], ['cancellation_policy' => 'try_cancel', 'heartbeat_timeout' => 8]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($outage): string {
            for ($i = 0; $i < ($outage > 0 ? 1 : 12); ++$i) {
                $context->heartbeat(['i' => $i]);
                usleep(300_000);
            }

            return 'done';
        });
        $worker->run(0);

        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->completions);
        $requests = array_map(static fn (array $request): string => basename($request['uri']), $transport->localRequests);
        $beforeTheLastHeartbeat = array_slice($requests, 0, max(array_keys($requests, 'heartbeat', true)));
        self::assertContains('control', $beforeTheLastHeartbeat);
    }

    /** A Server that is a little slower than the first limit is heard at the next try. */
    #[\PHPUnit\Framework\Attributes\TestWith(['prepare'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['outcome'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['history'])]
    public function testARepeatedRequestHasMoreTimeThanTheOneBefore(string $operation): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->refusedConnections = [$operation => 1];
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'original', activityProcesses: true);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', [], ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static fn (ActivityContext $context): string => 'done');
        $worker->run(0);

        self::assertCount(1, $transport->completions);
        [$first, $second] = $transport->timeoutsOf[$operation];
        self::assertLessThanOrEqual(5, $first);
        self::assertGreaterThan(5, $second);
    }

    /** The Server takes the task of a worker that says nothing for too long. */
    public function testTheWorkerStaysAliveWhileItReadsALongHistory(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->historyPages = 3;
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'original', heartbeatIntervalSeconds: 15,
            clock: static fn (): float => 16.0 * count($transport->historyRequests), activityProcesses: true);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->all([
            static fn (): mixed => $context->localActivity('effect')]));
        $worker->registerActivity('effect', static fn (ActivityContext $context): string => 'done');
        $worker->run(0);

        self::assertCount(1, $transport->completions);
        self::assertCount(6, $transport->historyRequests);
        self::assertSame([], array_diff([1, 2, 4, 5], $transport->signsOfLife), 'A heartbeat goes out before each further page.');
    }

    public function test_a_policy_is_registered_and_prepared_before_the_real_callback(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) =>
            $context->localActivity('effect', [], ['cancellation_policy' => CancellationPolicy::WaitCancellationCompleted]));
        $called = $this->directory.'/called';
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($called): string { file_put_contents($called, 'admitted'); return 'done'; });
        $worker->run(0);
        self::assertSame([], $transport->failures);
        self::assertSame('admitted', file_get_contents($called));
        self::assertContains('prepared_local_activity_cancellation_policies', $transport->registration['capabilities']);
        self::assertSame('wait_cancellation_completed', $transport->operations('prepare')[0]['body']['descriptor']['cancellation_policy']);
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
    }

    public function test_a_group_is_recorded_before_its_local_activities_run_one_after_the_other(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->outcomeFile = $this->directory.'/settled';
        $worker = $this->worker($transport);
        $prefixCalls = 0;
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use (&$prefixCalls): array {
            $context->sideEffect(static function () use (&$prefixCalls): string { ++$prefixCalls; return 'prefix'; });
            return $context->all([
                static fn () => $context->localActivity('effect', [0]),
                static fn () => $context->localActivity('effect', [1]),
            ]);
        });
        $directory = $this->directory;
        $worker->registerActivity('effect', static function (ActivityContext $context, int $index) use ($directory, $transport): string {
            $done = [count($transport->operations('checkpoint-group')), count($transport->operations('prepare')), is_file($transport->outcomeFile)];
            if ($done !== [1, $index + 1, $index === 1]) { throw new \RuntimeException('Started too early: '.json_encode($done)); }
            file_put_contents($directory.'/entered-'.$index, (string) getmypid());
            return 'result-'.$index;
        });
        $worker->run(0);
        self::assertSame([], $transport->failures);
        self::assertSame(1, $prefixCalls);
        self::assertCount(1, $transport->operations('checkpoint'));
        self::assertCount(1, $transport->operations('checkpoint-group'));
        $group = $transport->operations('checkpoint-group')[0]['body'];
        self::assertSame(2, $group['start_sequence']);
        self::assertCount(2, $group['commands']);
        self::assertSame(
            \DurableWorkflow\Worker\PreparedLocalCheckpointId::for('task', 'original', 4, 2, $group['commands']),
            $group['checkpoint_id'],
        );
        self::assertCount(2, $transport->operations('prepare'));
        self::assertCount(2, $transport->operations('outcome'));
        self::assertContains('prepared_local_activity_groups', $transport->registration['capabilities']);
        self::assertSame(['result-0', 'result-1'], (new AvroPayloadCodec())->decodeEnvelope($transport->completions[0]['commands'][0]['result']));
        self::assertSame([2, 3], array_column(array_column($transport->operations('prepare'), 'body'), 'sequence'));
        foreach ([0, 1] as $index) { self::assertFalse(posix_kill((int) file_get_contents($directory.'/entered-'.$index), 0)); }
    }

    public function test_a_cancelled_group_stops_the_running_member_starts_no_other_and_runs_a_cleanup_group(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->cancelAfterFiles = [$this->directory.'/entered-0'];
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context): void {
            try { $context->all([
                static fn () => $context->localActivity('effect', [0]),
                static fn () => $context->localActivity('effect', [1]),
            ]); } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn () => $context->all([
                    static fn () => $context->localActivity('cleanup', [0]),
                    static fn () => $context->localActivity('cleanup', [1]),
                ]));
                throw $cancelled;
            }
        });
        $directory = $this->directory;
        $worker->registerActivity('effect', static function (ActivityContext $context, int $index) use ($directory): string {
            file_put_contents($directory.'/entered-'.$index, (string) getmypid());
            sleep(60);
            file_put_contents($directory.'/late-'.$index, 'stale');
            return 'stale';
        });
        $worker->registerActivity('cleanup', static function (ActivityContext $context, int $index) use ($directory): string {
            file_put_contents($directory.'/cleaned-'.$index, $context->activityAttemptId);
            return 'cleaned';
        });
        $started = hrtime(true) / 1e9;
        $worker->run(0);
        self::assertLessThan(3, hrtime(true) / 1e9 - $started);
        self::assertSame([], $transport->failures);
        self::assertCount(2, $transport->operations('checkpoint-group'));
        self::assertCount(3, $transport->operations('prepare'));
        self::assertCount(1, $transport->operations('acknowledge-cancellation'));
        self::assertFileDoesNotExist($directory.'/entered-1');
        self::assertCount(0, $transport->operations('heartbeat'));
        self::assertCount(2, $transport->operations('outcome'));
        self::assertSame([false], $transport->callbacksAliveAtStopAcknowledgment);
        self::assertCount(1, array_filter($transport->history, static fn (array $event): bool => $event['event_type'] === 'CooperativeCancellationDelivered'));
        foreach ([0, 1] as $index) {
            self::assertFileDoesNotExist($directory.'/late-'.$index);
            self::assertFileExists($directory.'/cleaned-'.$index);
        }
        foreach (array_slice($transport->operations('prepare'), 1) as $request) {
            self::assertSame(['request_id' => 'root-request', 'delivery_history_event_id' => 'delivery'], $request['body']['descriptor']['cancellation_cleanup']);
        }
        foreach (array_slice($transport->attempts, 1) as $attempt) {
            self::assertSame('2026-10-02T00:00:30.000000Z', $attempt['cancellation_cleanup']['cleanup_deadline_at']);
        }
        self::assertSame(WorkflowCancelled::class, $transport->completions[0]['commands'][0]['exception_type']);
    }

    public function test_a_group_with_an_incomplete_receipt_starts_no_callbacks(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->malformedGroupReceipt = true;
        $worker = $this->worker($transport);
        $entered = $this->directory.'/unsafe';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->all([
            static fn () => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']),
            static fn () => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']),
        ]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, 'unsafe'); });
        $worker->run(0);
        self::assertFileDoesNotExist($entered);
        self::assertCount(1, $transport->operations('checkpoint-group'));
        self::assertCount(0, $transport->operations('prepare'));
        self::assertSame([], $transport->completions);
        self::assertContains('prepared_local_activity_groups', $transport->registration['capabilities']);
    }

    /** The run then shows the reason, and the next try comes with a growing pause (.github#1089). */
    #[\PHPUnit\Framework\Attributes\DataProvider('requestsBeforeACallback')]
    public function testARefusedRequestBeforeTheCallbackFailsTheTask(string $operation): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->refused = $operation;
        if ($operation === 'recover') {
            $transport->event('ActivityScheduled', ['sequence' => 1, 'activity_type' => 'effect', 'execution_mode' => 'local']);
            $transport->event('ActivityStarted', ['sequence' => 1, 'activity_execution_id' => 'old-execution', 'activity_attempt_id' => 'old-attempt']);
        }
        $worker = $this->worker($transport);
        $entered = $this->directory.'/entered';
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use ($operation): void {
            $operation === 'checkpoint' && $context->sideEffect(static fn (): int => 1);
            $call = static fn (): mixed => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']);
            $operation === 'checkpoint-group' ? $context->all([$call, $call]) : $call();
        });
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, 'x'); });
        $worker->run(0);
        self::assertFileDoesNotExist($entered);
        self::assertSame([], $transport->completions);
        self::assertCount(1, $transport->failures);
        self::assertStringEndsWith('The Server answered '.PreparedWorkerTransport::REFUSALS[$operation][1].': Refused.', $transport->failures[0]['failure']['message']);
        // An earlier try may have run the one that has to be recovered.
        self::assertSame(!in_array($operation, ['checkpoint', 'recover'], true), str_contains($transport->failures[0]['failure']['message'], ' ran.')
            || str_contains($transport->failures[0]['failure']['message'], "didn't run."));
    }

    /** Another step has ended before the retry is due. The worker kept the task, and the run stood still until the lease was over. */
    public function testTheWorkflowWaitsIfTheRetryIsNotDue(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->refused = 'prepare';
        $transport->refusal = [409, 'local_activity_retry_not_due'];
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static fn (ActivityContext $context): string => 'done');
        $worker->run(0);

        self::assertSame([], $transport->completions);
        self::assertSame(['WorkflowTaskWaitingForHistory'], array_map(static fn (array $request): string => $request['failure']['type'], $transport->failures));
    }

    /**
     * The first function can run so far past its limit that the task's lease is nearly over. If the Server then recorded the start of the next
     * one, and the worker had no time left to run it, that attempt would be lost.
     */
    #[\PHPUnit\Framework\Attributes\TestWith([false, 2])]
    #[\PHPUnit\Framework\Attributes\TestWith([true, 1])]
    public function testTheWorkerRenewsTheTaskBeforeItPreparesTheNextLocalActivity(bool $lost, int $prepared): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->losesTheTaskAfterPreparing = $lost ? 1 : null;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->all([
            static fn (): mixed => $context->localActivity('effect', [1_100_000]),
            static fn (): mixed => $context->localActivity('effect', [0]),
        ]));
        $worker->registerActivity('effect', static function (ActivityContext $context, int $microseconds): string {
            usleep($microseconds);
            return 'done';
        });
        $worker->run(0);

        self::assertContains(1, $transport->preparedAtRenewal);
        self::assertCount($prepared, $transport->operations('prepare'));
        self::assertCount($prepared, $transport->operations('outcome'));
        self::assertCount($lost ? 0 : 1, $transport->completions);
        self::assertSame([], $transport->failures);
    }

    /** The Server restarts. The worker gave the attempt up at the first request that didn't get through, and its result was lost. */
    #[\PHPUnit\Framework\Attributes\TestWith(['checkpoint-group'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['prepare'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['control'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['heartbeat'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['outcome'])]
    public function testEachRequestIsRepeatedDuringAnOutage(string $operation): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->refusedConnections = [$operation => 3];
        $now = 0.0;
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'original',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $microseconds) use (&$now): void { $now += $microseconds / 1_000_000; }, activityProcesses: true);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->all([static fn (): mixed => $context->localActivity('effect')]));
        $calls = $this->directory.'/calls';
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($calls, $operation): string {
            file_put_contents($calls, 'x', FILE_APPEND);
            $context->heartbeat(['step' => 1]);
            usleep($operation === 'control' ? 2_500_000 : 0); // After a second, the worker asks by itself.
            return 'done';
        });
        $worker->run(0);

        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->completions);
        self::assertSame('x', file_get_contents($calls));
        $bodies = array_column(array_slice($transport->operations($operation), 0, 4), 'body');
        self::assertCount(4, $bodies);
        self::assertCount(1, array_unique(array_map(serialize(...), $bodies)));
    }

    /** Its function runs in the worker, so another process has to keep the task meanwhile. */
    public function testNoAttemptIsPreparedWithoutTheProcessThatKeepsTheTask(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $bootstrap = (string) tempnam($this->directory, 'bootstrap');
        file_put_contents($bootstrap, '<?php exit(1);');
        $worker = new Worker((new Client('https://server.example', transport: $transport))->withActivityLeaseBootstrap($bootstrap),
            'queue', workerId: 'original', clock: static fn (): float => 0);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static fn (ActivityContext $context): string => 'done');
        $worker->run(0);

        self::assertSame([], $transport->operations('prepare'));
        self::assertCount(1, $transport->failures);
        self::assertStringContainsString('The local activity was not started', $transport->failures[0]['failure']['message']);
    }

    #[\PHPUnit\Framework\Attributes\TestWith(['local_activity_previous_attempt_unresolved', true])]
    #[\PHPUnit\Framework\Attributes\TestWith(['workflow_claim_expired', false])]
    #[\PHPUnit\Framework\Attributes\TestWith(['run_closed', false])]
    public function testOnlyALostTaskIsNotReported(string $reason, bool $reported): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->refused = 'prepare';
        $transport->refusal = [409, $reason];
        $lost = [];
        $worker = $this->worker($transport, static function (string $event, array $fields) use (&$lost): void {
            $event === 'worker.claim_aborted' && $lost[] = $fields['reason'];
        });
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static fn (ActivityContext $context): string => 'done');
        $worker->run(0);

        self::assertSame($reported ? [] : [$reason], $lost);
        self::assertSame($reported ? ["PHP workflow task execution failed: The Server didn't accept the local activity, so it didn't run. The Server answered {$reason}: Refused."] : [],
            array_map(static fn (array $request): string => $request['failure']['message'], $transport->failures));
    }

    /** @return iterable<string, array{string}> */
    public static function requestsBeforeACallback(): iterable
    {
        foreach (array_keys(PreparedWorkerTransport::REFUSALS) as $operation) {
            yield $operation => [$operation];
        }
    }

    public function test_a_cancellation_between_two_members_starts_no_other(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->cancelOnSecondPreparation = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context): void {
            try { $context->all([
                static fn () => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']),
                static fn () => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']),
            ]); } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn () => $context->localActivity('cleanup', options: ['cancellation_policy' => 'try_cancel']));
                throw $cancelled;
            }
        });
        $directory = $this->directory;
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($directory): void { file_put_contents($directory.'/effect', '.', FILE_APPEND); });
        $worker->registerActivity('cleanup', static function (ActivityContext $context) use ($directory): string {
            file_put_contents($directory.'/cleaned', 'done');
            return 'cleaned';
        });
        $worker->run(0);
        self::assertSame([], $transport->failures);
        self::assertSame('.', file_get_contents($directory.'/effect'));
        self::assertFileExists($directory.'/cleaned');
        self::assertCount(0, $transport->operations('acknowledge-cancellation'));
        self::assertCount(2, $transport->operations('outcome'));
        self::assertSame(WorkflowCancelled::class, $transport->completions[0]['commands'][0]['exception_type']);
    }

    /** The first refusal can be a race with a cancellation. The worker asked again without end, and said nothing. */
    #[DataProvider('refusedCleanups')]
    public function test_a_local_activity_that_is_refused_again_fails_the_task(bool $group): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->cancelOnSecondPreparation = true;
        $transport->refuseCleanup = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use ($group): void {
            $two = static fn (string $type): array => $context->all([
                static fn () => $context->localActivity($type), static fn () => $context->localActivity($type),
            ]);
            try { $two('effect'); } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn () => $group ? $two('cleanup') : $context->localActivity('cleanup', options: ['cancellation_policy' => 'try_cancel']));
                throw $cancelled;
            }
        });
        $entered = $this->directory.'/unsafe';
        $worker->registerActivity('effect', static fn (ActivityContext $context): string => 'done');
        $worker->registerActivity('cleanup', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, 'unsafe'); });
        $worker->run(0);

        self::assertCount(2, array_filter($transport->operations('prepare'), static fn (array $request): bool => isset($request['body']['descriptor']['cancellation_cleanup'])));
        self::assertSame([], $transport->completions);
        self::assertStringEndsWith('twice because of a cancellation.', $transport->failures[0]['failure']['message']);
        self::assertFileDoesNotExist($entered);
    }

    /** @return iterable<string, array{bool}> */
    public static function refusedCleanups(): iterable
    {
        yield 'one local activity' => [false];
        yield 'a group' => [true];
    }

    public function test_partial_canonical_group_never_admits_or_executes_a_missing_sibling(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $path = [['parallel_group_id' => 'parallel-activities:1:2', 'parallel_group_kind' => 'activity',
            'parallel_group_base_sequence' => 1, 'parallel_group_size' => 2, 'parallel_group_index' => 0]];
        $transport->event('ActivityScheduled', ['sequence' => 1, 'activity_type' => 'effect', 'execution_mode' => 'local',
            ...$path[0], 'parallel_group_path' => $path]);
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->all([
            static fn () => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']),
            static fn () => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']),
        ]));
        $entered = $this->directory.'/unsafe';
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, 'unsafe'); });
        $worker->run(0);
        self::assertFileDoesNotExist($entered);
        self::assertSame([], $transport->localRequests);
        self::assertSame([], $transport->completions);
        self::assertCount(1, $transport->failures);
        self::assertStringContainsString('missing a declared member', $transport->failures[0]['failure']['message']);
    }

    public static function cancellationPolicies(): array
    {
        return [[CancellationPolicy::TryCancel], [CancellationPolicy::WaitCancellationCompleted]];
    }

    #[DataProvider('cancellationPolicies')]
    public function test_blocked_callback_stops_without_heartbeats_then_shielded_cleanup_keeps_root_budget(CancellationPolicy $policy): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->cancelAfterFile = $this->directory.'/entered';
        $worker = $this->worker($transport);
        $late = $this->directory.'/late';
        $cleaned = $this->directory.'/cleaned';
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use ($policy): void {
            try { $context->localActivity('effect', [], ['cancellation_policy' => $policy]); }
            catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn () => $context->localActivity('cleanup', options: ['cancellation_policy' => 'try_cancel']));
                throw $cancelled;
            }
        });
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($transport, $late): string {
            file_put_contents($transport->cancelAfterFile, (string) getmypid());
            sleep(60);
            file_put_contents($late, 'stale side effect');
            return 'stale';
        });
        $worker->registerActivity('cleanup', static function (ActivityContext $context) use ($cleaned): string {
            file_put_contents($cleaned, $context->activityAttemptId);
            return 'cleaned';
        });
        $started = hrtime(true) / 1e9;
        $worker->run(0);
        self::assertLessThan(3, hrtime(true) / 1e9 - $started);
        self::assertSame([], $transport->failures);
        self::assertFileDoesNotExist($late);
        self::assertFileExists($cleaned);
        self::assertCount(0, $transport->operations('heartbeat'));
        self::assertCount(1, $transport->operations('acknowledge-cancellation'));
        self::assertFalse($transport->callbackAliveAtStopAcknowledgment);
        self::assertCount(1, $transport->operations('outcome'), 'The original cancelled callback published an outcome.');
        self::assertSame(['fail_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame(WorkflowCancelled::class, $transport->completions[0]['commands'][0]['exception_type']);
        $cleanup = $transport->operations('prepare')[1]['body']['descriptor']['cancellation_cleanup'];
        self::assertSame(['request_id' => 'root-request', 'delivery_history_event_id' => 'delivery'], $cleanup);
        self::assertSame('2026-10-02T00:00:30.000000Z', $transport->attempt['cancellation_cleanup']['cleanup_deadline_at']);
    }

    /** The cancellation arrives while the function runs, and the Server refuses the result because of it. */
    public function test_a_cancellation_that_refuses_the_outcome_is_delivered_in_the_same_task(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->cancelAtOutcome = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context): void {
            try {
                $context->localActivity('effect', [], ['cancellation_policy' => 'try_cancel']);
            } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn () => $context->localActivity('cleanup', options: ['cancellation_policy' => 'try_cancel']));
                throw $cancelled;
            }
        });
        foreach (['effect', 'cleanup'] as $name) {
            $file = $this->directory.'/'.$name;
            $worker->registerActivity($name, static fn (ActivityContext $context): mixed => file_put_contents($file, 'x', FILE_APPEND));
        }
        $worker->run(0);
        self::assertSame([], $transport->failures);
        self::assertSame(['x', 'x'], [file_get_contents($this->directory.'/effect'), file_get_contents($this->directory.'/cleanup')]);
        self::assertCount(1, $transport->operations('acknowledge-cancellation'));
        self::assertSame(WorkflowCancelled::class, $transport->completions[0]['commands'][0]['exception_type']);
    }

    /** Another worker took the task over while the function ran. The result isn't recorded, and nothing else is reported. */
    #[\PHPUnit\Framework\Attributes\TestWith(['workflow_claim_mismatch'])]
    #[\PHPUnit\Framework\Attributes\TestWith(['workflow_claim_expired'])]
    public function testARefusedResultEndsATaskThatWasLost(string $reason): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->lostAtOutcome = $reason;
        $lost = [];
        $worker = $this->worker($transport, static function (string $event, array $fields) use (&$lost): void {
            $event === 'worker.claim_aborted' && $lost[] = $fields['reason'];
        });
        $calls = $this->directory.'/calls';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static fn (ActivityContext $context): mixed => file_put_contents($calls, 'x', FILE_APPEND));
        $worker->run(0);

        self::assertSame([$reason], $lost);
        self::assertSame('x', file_get_contents($calls));
        self::assertCount(1, $transport->operations('outcome'));
        self::assertSame([[], []], [$transport->completions, $transport->failures]);
    }

    public function test_refused_admission_never_starts_a_callback(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->malformedAdmission = true;
        $worker = $this->worker($transport);
        $entered = $this->directory.'/entered';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, 'unsafe'); });
        $worker->tick(0);
        self::assertFileDoesNotExist($entered);
        self::assertSame([], $transport->completions);
        self::assertCount(0, $transport->operations('outcome'));
    }

    /** The Server lets the worker keep the task before a retry if another attempt of that task still runs. */
    #[\PHPUnit\Framework\Attributes\TestWith([false, true], 'the retry is due')]
    #[\PHPUnit\Framework\Attributes\TestWith([false, false], 'the retry is not due')]
    #[\PHPUnit\Framework\Attributes\TestWith([true, true], 'a recovered attempt, and the retry is due')]
    #[\PHPUnit\Framework\Attributes\TestWith([true, false], 'a recovered attempt, and the retry is not due')]
    public function testATaskThatTheWorkerKeepsBeforeARetryGoesOn(bool $recovered, bool $due): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->keepsTheTask = true;
        $transport->retryIsDue = $due;
        if ($recovered) {
            $transport->event('ActivityScheduled', ['sequence' => 1, 'activity_type' => 'effect', 'execution_mode' => 'local', 'cancellation_policy' => 'try_cancel']);
            $transport->event('ActivityStarted', ['sequence' => 1, 'activity_execution_id' => 'old-execution', 'activity_attempt_id' => 'old-attempt']);
        } else {
            $transport->retryOutcome = true;
        }
        $worker = $this->worker($transport);
        $calls = $this->directory.'/calls';
        file_put_contents($calls, $recovered ? 'x' : '');
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context): mixed => $context->localActivity('effect', options: [
            'cancellation_policy' => 'try_cancel', 'retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [60]],
        ]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($calls): string {
            file_put_contents($calls, 'x', FILE_APPEND);

            return file_get_contents($calls) === 'x' ? throw new \RuntimeException('retry me') : 'done';
        });
        $worker->tick(0);

        self::assertSame($due ? 'xx' : 'x', file_get_contents($calls));
        self::assertSame($due ? ['complete_workflow'] : [], array_column($transport->completions[0]['commands'] ?? [], 'type'));
        self::assertSame($due ? [] : ['WorkflowTaskWaitingForHistory'], array_map(static fn (array $request): string => $request['failure']['type'], $transport->failures));
    }

    public function test_retry_is_durably_scheduled_without_inline_callback_or_backoff(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->retryOutcome = true;
        $worker = $this->worker($transport);
        $calls = $this->directory.'/calls';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->localActivity('effect', [], ['cancellation_policy' => 'try_cancel', 
            'retry_policy' => ['max_attempts' => 3, 'backoff_seconds' => [60]],
        ]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($calls): never {
            file_put_contents($calls, 'once', FILE_APPEND);
            throw new \RuntimeException('retry me');
        });
        $started = hrtime(true) / 1e9;
        $worker->tick(0);
        self::assertLessThan(2, hrtime(true) / 1e9 - $started);
        self::assertSame('once', file_get_contents($calls));
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->operations('prepare'));
        self::assertCount(1, $transport->operations('outcome'));
    }

    public function test_lost_outcome_acknowledgment_replays_history_without_reexecuting_callback(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->loseOutcomeAck = true;
        $worker = $this->worker($transport);
        $calls = $this->directory.'/calls';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($calls): string {
            file_put_contents($calls, 'once', FILE_APPEND);
            return 'durable';
        });
        $worker->tick(0);
        self::assertSame([], $transport->completions);
        $transport->epoch = 5;
        $worker->tick(0);
        self::assertSame('once', file_get_contents($calls));
        self::assertCount(1, $transport->operations('prepare'));
        self::assertCount(1, $transport->operations('outcome'));
        self::assertSame('durable', (new AvroPayloadCodec())->decodeEnvelope($transport->completions[0]['commands'][0]['result']));
    }

    public function test_unresolved_started_attempt_requests_recovery_without_starting_application_code(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->event('ActivityScheduled', ['sequence' => 1, 'activity_type' => 'effect', 'execution_mode' => 'local']);
        $transport->event('ActivityStarted', ['sequence' => 1, 'activity_execution_id' => 'old-execution', 'activity_attempt_id' => 'old-attempt']);
        $worker = $this->worker($transport);
        $entered = $this->directory.'/entered';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, 'unsafe'); });
        $worker->tick(0);
        self::assertFileDoesNotExist($entered);
        self::assertCount(1, $transport->operations('recover'));
        self::assertCount(0, $transport->operations('prepare'));
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->completions);
    }

    public function test_authority_budget_never_rounds_past_the_original_deadline(): void
    {
        $transport = new PreparedWorkerTransport();
        $client = (new Client('https://server.example', transport: $transport))->withBoundedWorkerRequests();
        $client->preparedLocalActivityOperation('task', 'original', 4, 'control', [], 'attempt', new RequestBudget(5, hrtime(true) / 1e9 + 1.9));
        self::assertSame(1, $transport->timeouts[array_key_last($transport->timeouts)]);
        $before = count($transport->localRequests);
        try {
            $client->preparedLocalActivityOperation('task', 'original', 4, 'control', [], 'attempt', new RequestBudget(5, hrtime(true) / 1e9 + 0.9));
            self::fail('A whole-second transport cannot begin within a subsecond authority budget.');
        } catch (\DurableWorkflow\Exception\ServerException) {
            self::assertCount($before, $transport->localRequests);
        }
    }

    /** @return iterable<string, array{string, int, int, bool}> */
    public static function functionsThatEndInTime(): iterable
    {
        foreach (['start_to_close_timeout', 'schedule_to_close_timeout', 'heartbeat_timeout'] as $limit) {
            foreach ([[1, 200_000], [2, 1_200_000]] as [$seconds, $microseconds]) {
                yield "{$limit} of {$seconds} s, in a group" => [$limit, $seconds, $microseconds, true];
                yield "{$limit} of {$seconds} s, with a policy" => [$limit, $seconds, $microseconds, false];
            }
        }
    }

    #[DataProvider('functionsThatEndInTime')]
    public function testAFunctionMayRunUntilItsLimit(string $limit, int $seconds, int $microseconds, bool $group): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use ($limit, $seconds, $group): mixed {
            $call = static fn (): mixed => $context->localActivity('effect', options: [$limit => $seconds] + ($group ? [] : ['cancellation_policy' => 'try_cancel']));

            return $group ? $context->all([$call]) : $call();
        });
        $calls = $this->directory.'/calls';
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($microseconds, $calls): string {
            file_put_contents($calls, '.', FILE_APPEND);
            usleep($microseconds);

            return 'done';
        });
        $worker->run(0);

        self::assertSame([], $transport->failures);
        self::assertSame(['completed'], array_column(array_column(array_column($transport->operations('outcome'), 'body'), 'report'), 'outcome'));
        self::assertSame('.', file_get_contents($calls));
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
    }

    /** The lease of a cancelled run's task ends with its cleanup, and no worker gets the task after that. */
    public function testACleanupMayRunUntilTheEndOfItsTime(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->cancelAfterFile = $this->directory.'/entered';
        $transport->cleanupDeadline = '2026-10-02T00:00:02.000000Z';
        $worker = $this->worker($transport);
        $entered = $this->directory.'/entered';
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context): void {
            try {
                $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel']);
            } finally {
                $context->cancellationShield(static fn (): mixed => $context->localActivity('cleanup', options: ['cancellation_policy' => 'try_cancel']));
            }
        });
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): void { file_put_contents($entered, (string) getmypid()); sleep(60); });
        $worker->registerActivity('cleanup', static function (ActivityContext $context): string { usleep(1_200_000); return 'clean'; });
        $worker->run(0);

        $reports = array_column(array_column($transport->operations('outcome'), 'body'), 'report');
        self::assertSame(['completed'], array_column($reports, 'outcome'));
        self::assertSame('clean', (new AvroPayloadCodec())->decodeEnvelope($reports[0]['result']));
    }

    /** The Server looks for ended limits too, and can come before the worker. */
    #[\PHPUnit\Framework\Attributes\TestWith([1])]
    #[\PHPUnit\Framework\Attributes\TestWith([2])]
    public function testTheTaskGoesOnIfTheServerEndedTheAttemptFirst(int $attempts): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->endsAttemptsWithin = $attempts;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context) use ($attempts): string {
            try {
                return $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel', 'start_to_close_timeout' => 1,
                    'retry_policy' => ['max_attempts' => $attempts]]);
            } catch (\DurableWorkflow\Exception\ActivityTimedOut) {
                return 'timed out';
            }
        });
        $called = $this->directory.'/called';
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($called): string {
            if (!is_file($called)) {
                touch($called);
                sleep(60);
            }

            return 'done';
        });
        $worker->run(0);

        self::assertSame([], $transport->failures);
        self::assertSame($attempts === 1 ? 'timed out' : 'done', (new AvroPayloadCodec())->decodeEnvelope($transport->completions[0]['commands'][0]['result']));
        $started = array_column(array_column($transport->operations('prepare'), 'body'), 'worker_attempt_id');
        self::assertCount($attempts, $started);
        self::assertSame($started, array_unique($started), 'The Server refuses an identity that an earlier attempt had.');
    }

    public function testTheWorkerAsksAgainIfTheServersClockWasSetBack(): void
    {
        $transport = new PreparedWorkerTransport();
        $transport->stopAuxiliaryPolls = true;
        $transport->timeoutsNotDue = 2;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('prepared', static function (WorkflowContext $context): string {
            try {
                return $context->localActivity('effect', options: ['cancellation_policy' => 'try_cancel', 'start_to_close_timeout' => 1]);
            } catch (\DurableWorkflow\Exception\ActivityTimedOut) {
                return 'timed out';
            }
        });
        $worker->registerActivity('effect', static function (ActivityContext $context): void { sleep(60); });
        $worker->run(0);

        self::assertSame([], $transport->failures);
        self::assertCount(3, $transport->operations('outcome'));
        self::assertSame('timed out', (new AvroPayloadCodec())->decodeEnvelope($transport->completions[0]['commands'][0]['result']));
    }

    public function test_fixed_server_deadline_stops_a_blocked_callback_despite_repeated_live_controls(): void
    {
        $transport = new PreparedWorkerTransport();
        $worker = $this->worker($transport);
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $worker->registerWorkflow('prepared', static fn (WorkflowContext $context) => $context->localActivity('effect', [], ['cancellation_policy' => 'try_cancel', 'start_to_close_timeout' => 2]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, (string) getmypid());
            sleep(60);
            file_put_contents($late, 'too late');
            return 'late';
        });
        $started = hrtime(true) / 1e9;
        $worker->tick(0);
        self::assertEqualsWithDelta(2.5, hrtime(true) / 1e9 - $started, 0.5);
        self::assertFileExists($entered);
        self::assertFalse(posix_kill((int) file_get_contents($entered), 0));
        self::assertFileDoesNotExist($late);
        self::assertSame([['outcome' => 'timed_out']], array_column(array_column($transport->operations('outcome'), 'body'), 'report'));
        self::assertCount(0, $transport->operations('acknowledge-cancellation'));
        self::assertSame([], $transport->failures);
        self::assertSame(['fail_workflow'], array_column($transport->completions[0]['commands'], 'type'), 'The workflow gets the timeout.');
    }

    private function worker(PreparedWorkerTransport $transport, ?\Closure $listener = null): Worker
    {
        return new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'original', clock: static fn (): float => 0,
            diagnosticListener: $listener, activityProcesses: true);
    }
}

/** Protocol fixture with real callbacks. It does not simulate a physical callback stop. */
final class PreparedWorkerTransport implements BoundedTransport
{
    public array $history = [['event_type' => 'WorkflowStarted', 'payload' => []]];
    public array $localRequests = [];
    public array $historyRequests = [];
    public array $completions = [];
    public array $failures = [];
    public array $registration = [];
    public array $timeouts = [];
    /** @var array<string, list<int>> */
    public array $timeoutsOf = [];
    public array $attempt = [];
    public int $epoch = 4;
    public bool $malformedAdmission = false;
    public int $heartbeatsFailForSeconds = 0;
    private ?float $firstHeartbeat = null;
    public bool $retryOutcome = false;
    public bool $keepsTheTask = false;
    public bool $retryIsDue = true;
    public bool $loseOutcomeAck = false;
    public bool $stopAuxiliaryPolls = false;
    public bool $malformedGroupReceipt = false;
    /** How Server 3.84.0 answers if something in the request is wrong. */
    public const REFUSALS = [
        'checkpoint' => [422, 'validation_failed'],
        'checkpoint-group' => [409, 'invalid_local_activity_checkpoint_commands'],
        'prepare' => [409, 'invalid_local_activity_preparation'],
        'recover' => [422, 'validation_failed'],
    ];

    public string $cleanupDeadline = '2026-10-02T00:00:30.000000Z';
    /** With so many attempts allowed, the Server ends the first one at its limit. */
    public int $endsAttemptsWithin = 0;
    public int $timeoutsNotDue = 0;

    public ?string $refused = null;
    /** @var ?array{int, string} instead of the usual one */
    public ?array $refusal = null;
    public bool $cancelOnSecondPreparation = false;
    public bool $refuseCleanup = false;
    public bool $cancelAtOutcome = false;
    /** How many local activities had been prepared at each renewal of the workflow task. @var list<int> */
    public array $preparedAtRenewal = [];
    public ?int $losesTheTaskAfterPreparing = null;
    /** How many requests of an operation don't get through. @var array<string, int> */
    public array $refusedConnections = [];
    public int $historyPages = 1;
    /** How many history pages the worker had read at each of its heartbeats. @var list<int> */
    public array $signsOfLife = [];
    /** Why the Server refuses the result and every later request of this task. */
    public ?string $lostAtOutcome = null;
    private bool $lost = false;
    public array $attempts = [];
    public array $cancelAfterFiles = [];
    public array $callbacksAliveAtStopAcknowledgment = [];
    public ?string $outcomeFile = null;
    public ?string $cancelAfterFile = null;
    public ?bool $callbackAliveAtStopAcknowledgment = null;
    private ?array $cancellation = null;
    private int $sequence = 0;
    private int $attemptCount = 0;
    private array $scheduledMembers = [];
    private array $attemptSequences = [];
    private float $preparedAt = 0.0;

    public function supportsBoundedRequests(): bool { return true; }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        $this->timeouts[] = $timeoutSeconds;
        $this->timeoutsOf[basename($uri)][] = $timeoutSeconds;
        return $this->send($method, $uri, $headers, $body);
    }

    public function operations(string $operation): array
    {
        return array_values(array_filter($this->localRequests, static fn (array $request): bool => str_ends_with($request['uri'], '/'.$operation)));
    }

    public function event(string $type, array $payload, ?string $id = null): void
    {
        $this->history[] = ['id' => $id ?? 'event-'.count($this->history), 'event_type' => $type,
            'recorded_at' => '2026-10-02T00:00:00.000000Z', 'payload' => $payload];
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): array
    {
        if (str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.85.0'];
        }
        if (str_ends_with($uri, '/worker/heartbeat')) { $this->signsOfLife[] = count($this->historyRequests); }
        if (str_ends_with($uri, '/worker/register')) { $this->registration = $body; return Registration::accepted(); }
        if (str_ends_with($uri, '/deregister')) { return Registration::ended($uri); }
        if (str_ends_with($uri, '/workflow-tasks/poll')) {
            return ['task' => ['task_id' => 'task', 'workflow_id' => 'workflow', 'run_id' => 'run',
                'workflow_type' => 'prepared', 'lease_owner' => 'original', 'workflow_task_attempt' => $this->epoch,
                'payload_codec' => 'avro', 'history_events' => $this->history], 'poll_status' => 'leased'];
        }
        if (str_ends_with($uri, '/poll')) {
            return $this->stopAuxiliaryPolls ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                : ['task' => null, 'poll_status' => 'empty'];
        }
        if (str_ends_with($uri, '/history')) {
            $this->historyRequests[] = $body;
            if (($this->refusedConnections['history'] ?? 0) > 0) {
                --$this->refusedConnections['history'];
                throw new \DurableWorkflow\Exception\TransportException('Connection refused.', transientConnectionFailure: true);
            }
            $page = preg_match('/^page-(\d+)$/', (string) ($body['next_history_page_token'] ?? ''), $token) === 1 ? (int) $token[1] : 0;
            $last = $page + 1 === $this->historyPages;
            return ['history_events' => array_slice($this->history, $page, $last ? null : 1), 'next_history_page_token' => $last ? null : 'page-'.($page + 1)];
        }
        if (str_ends_with($uri, '/deliver-cancellation')) {
            $this->event('CooperativeCancellationDelivered', ['workflow_run_id' => 'run', 'workflow_command_id' => 'root-request',
                'cancellation' => $this->cancellation, 'sequence' => $body['sequence'], 'call_kind' => $body['call_kind'],
                'sequence_span' => $body['sequence_span']], 'delivery');
            return ['delivered' => true, 'task_id' => 'task', 'request_id' => 'root-request', 'sequence' => $body['sequence'],
                'call_kind' => $body['call_kind'], 'sequence_span' => $body['sequence_span'],
                'operation_sequence' => null, 'operation_sequence_span' => 1];
        }
        if (str_contains($uri, '/local-activities/') || str_ends_with($uri, '/checkpoint')) {
            $this->localRequests[] = compact('uri', 'body');
            if (($this->refusedConnections[basename($uri)] ?? 0) > 0) {
                --$this->refusedConnections[basename($uri)];
                throw new \DurableWorkflow\Exception\TransportException('Connection refused.', transientConnectionFailure: true);
            }
            $this->firstHeartbeat ??= str_ends_with($uri, '/heartbeat') ? hrtime(true) / 1e9 : null;
            if (str_ends_with($uri, '/heartbeat') && hrtime(true) / 1e9 < $this->firstHeartbeat + $this->heartbeatsFailForSeconds) {
                // The Server has recorded it, and the next answer shows the new limit.
                $this->attempts[basename(dirname($uri))]['heartbeat_deadline_at'] = '2026-10-02T00:00:09.000000Z';
                throw new \DurableWorkflow\Exception\TransportException('Connection refused.', transientConnectionFailure: true);
            }
            if ($this->refused !== null && str_ends_with($uri, '/'.$this->refused)) {
                throw new \DurableWorkflow\Exception\ServerException('Refused.', ...($this->refusal ?? self::REFUSALS[$this->refused]));
            }
            $cursor = ['history_refresh_page_token' => 'opaque-origin'];
            if (str_ends_with($uri, '/checkpoint-group')) {
                $locals = [];
                foreach ($body['commands'] as $offset => $command) {
                    $sequence = $body['start_sequence'] + $offset;
                    if ($command['type'] !== 'prepare_local_activity') { throw new \RuntimeException('This worker fixture only accepts complete local groups.'); }
                    $this->scheduledMembers[$sequence] = ['sequence' => $sequence, 'activity_type' => $command['activity_type'],
                        ...(isset($command['cancellation_policy']) ? ['cancellation_policy' => $command['cancellation_policy']] : []),
                        'execution_mode' => 'local', 'parallel_group_path' => $command['parallel_group_path'],
                        ...$command['parallel_group_path'][0], 'activity_execution_id' => 'group-execution-'.$sequence];
                    $this->event('ActivityScheduled', $this->scheduledMembers[$sequence]);
                    $locals[] = ['sequence' => $sequence, 'activity_execution_id' => 'group-execution-'.$sequence];
                }
                return ['checkpointed' => true, 'duplicate' => false, 'reason' => null, 'task_id' => 'task',
                    'workflow_run_id' => 'run', 'lease_owner' => 'original', 'workflow_task_attempt' => $this->epoch,
                    'checkpoint_id' => $body['checkpoint_id'], 'start_sequence' => $body['start_sequence'],
                    'next_sequence' => $body['start_sequence'] + count($body['commands']),
                    'local_activities' => $this->malformedGroupReceipt ? array_slice($locals, 0, 1) : $locals, ...$cursor];
            }
            if (str_ends_with($uri, '/checkpoint')) {
                foreach ($body['commands'] as $offset => $command) {
                    $this->event('SideEffectRecorded', ['sequence' => $body['start_sequence'] + $offset, 'result' => $command['result']]);
                }
                return ['checkpointed' => true, 'duplicate' => false, 'reason' => null, 'task_id' => 'task',
                    'workflow_run_id' => 'run', 'lease_owner' => 'original', 'workflow_task_attempt' => $this->epoch,
                    'checkpoint_id' => $body['checkpoint_id'], 'start_sequence' => $body['start_sequence'],
                    'next_sequence' => $body['start_sequence'] + count($body['commands']), ...$cursor];
            }
            if (str_ends_with($uri, '/recover')) {
                if ($this->keepsTheTask) {
                    $this->event('ActivityRetryScheduled', ['sequence' => $body['sequence'], 'activity_execution_id' => 'old-execution', 'activity_attempt_id' => 'old-attempt',
                        'local_recovery' => ['workflow_task_id' => 'task', 'workflow_task_attempt' => $this->epoch, 'lease_owner' => 'original', 'callback_stop_state' => 'unknown']], 'recovery');
                }
                return ['recovered' => true, 'duplicate' => false, 'reason' => null, 'workflow_task_id' => 'task',
                    'activity_execution_id' => 'old-execution', 'activity_attempt_id' => 'old-attempt',
                    'callback_stop_state' => 'unknown', 'event_id' => 'recovery', 'event_type' => 'ActivityRetryScheduled',
                    'claim_released' => !$this->keepsTheTask, 'created_task_ids' => ['retry'], ...$cursor];
            }
            if (str_ends_with($uri, '/prepare')) {
                $descriptor = $body['descriptor'];
                if (!$this->retryIsDue && in_array('ActivityRetryScheduled', array_column($this->history, 'event_type'), true)) {
                    throw new \DurableWorkflow\Exception\ServerException('Refused.', 409, 'local_activity_retry_not_due');
                }
                if ($this->cancelOnSecondPreparation && count($this->attempts) === 1 && !isset($descriptor['cancellation_cleanup'])) {
                    $this->requestCancellation();
                    throw new \DurableWorkflow\Exception\ServerException('Cancellation fenced group admission.', 409, 'cancellation_requested');
                }
                if ($this->refuseCleanup && isset($descriptor['cancellation_cleanup'])) {
                    throw new \DurableWorkflow\Exception\ServerException('Refused.', 409, 'cancellation_requested');
                }
                $this->sequence = $body['sequence'];
                ++$this->attemptCount;
                $this->preparedAt = hrtime(true) / 1e9;
                $cleanup = isset($descriptor['cancellation_cleanup']) ? [
                    ...$descriptor['cancellation_cleanup'], 'root_request_id' => 'root-request',
                    'cleanup_deadline_at' => $this->cleanupDeadline,
                ] : null;
                $this->attempt = ['prepared' => true, 'duplicate' => false, 'reason' => null,
                    'workflow_task_id' => 'task', 'workflow_task_attempt' => $this->epoch, 'lease_owner' => 'original',
                    'worker_attempt_id' => $body['worker_attempt_id'], 'attempt_number' => 1,
                    'activity_execution_id' => $this->scheduledMembers[$this->sequence]['activity_execution_id'] ?? 'backend-execution-'.$this->attemptCount,
                    'activity_attempt_id' => 'backend-attempt-'.$this->attemptCount,
                    'server_time' => '2026-10-02T00:00:00.000000Z',
                    'lease_expires_at' => self::boundedDeadline('2026-10-02T00:00:00.000000Z', 10, $cleanup['cleanup_deadline_at'] ?? null),
                    // Like the prepared-local contract (Workflow PortableLocalActivityCleanup::bound),
                    // the attempt deadline is server time plus the authored start-to-close, capped
                    // by any cancellation cleanup deadline.
                    'start_to_close_deadline_at' => isset($descriptor['start_to_close_timeout'])
                        ? self::boundedDeadline('2026-10-02T00:00:00.000000Z', (int) $descriptor['start_to_close_timeout'], $cleanup['cleanup_deadline_at'] ?? null)
                        : ($cleanup['cleanup_deadline_at'] ?? null),
                    'schedule_to_close_deadline_at' => isset($descriptor['schedule_to_close_timeout'])
                        ? self::boundedDeadline('2026-10-02T00:00:00.000000Z', (int) $descriptor['schedule_to_close_timeout'], $cleanup['cleanup_deadline_at'] ?? null)
                        : ($cleanup['cleanup_deadline_at'] ?? null),
                    'heartbeat_deadline_at' => isset($descriptor['heartbeat_timeout'])
                        ? self::boundedDeadline('2026-10-02T00:00:00.000000Z', (int) $descriptor['heartbeat_timeout'], $cleanup['cleanup_deadline_at'] ?? null)
                        : ($cleanup['cleanup_deadline_at'] ?? null),
                    'cancellation_cleanup' => $cleanup];
                $this->attempts[$this->attempt['activity_attempt_id']] = $this->attempt;
                $this->attemptSequences[$this->attempt['activity_attempt_id']] = $this->sequence;
                if (!isset($this->scheduledMembers[$this->sequence])) {
                    $this->scheduledMembers[$this->sequence] = ['sequence' => $this->sequence, 'activity_type' => $descriptor['activity_type'], 'execution_mode' => 'local',
                        ...(isset($descriptor['cancellation_policy']) ? ['cancellation_policy' => $descriptor['cancellation_policy']] : [])];
                    $this->event('ActivityScheduled', $this->scheduledMembers[$this->sequence]);
                }
                $this->event('ActivityStarted', [...$this->scheduledMembers[$this->sequence], 'activity_execution_id' => $this->attempt['activity_execution_id'],
                    'activity_attempt_id' => $this->attempt['activity_attempt_id']]);
                return [...$this->attempt, ...$cursor, ...($this->malformedAdmission ? ['workflow_task_attempt' => 99] : [])];
            }
            preg_match('#/local-activities/([^/]+)/#', $uri, $match);
            $attempt = $this->attempts[$match[1] ?? ''] ?? $this->attempt;
            if ($attempt === []) { return ['active' => true]; }
            $attemptNumber = (int) substr($attempt['activity_attempt_id'], strlen('backend-attempt-'));
            $sequence = $this->attemptSequences[$attempt['activity_attempt_id']];
            $member = $this->scheduledMembers[$sequence];
            if (str_ends_with($uri, '/acknowledge-cancellation')) {
                $file = $this->cancelAfterFiles[$sequence - 1] ?? $this->cancelAfterFile;
                $this->callbackAliveAtStopAcknowledgment = $file !== null && is_file($file) && posix_kill((int) file_get_contents($file), 0);
                $this->callbacksAliveAtStopAcknowledgment[] = $this->callbackAliveAtStopAcknowledgment;
                return ['acknowledged' => true, 'duplicate' => false, 'reason' => null, 'history_event_id' => 'joined-stop', ...$cursor];
            }
            if ($this->endsAttemptsWithin > 0 && $attemptNumber === 1 && hrtime(true) / 1e9 >= $this->preparedAt + 1) {
                $kind = $this->endsAttemptsWithin > 1 ? 'ActivityRetryScheduled' : 'ActivityTimedOut';
                if (!in_array($kind, array_column($this->history, 'event_type'), true)) {
                    $this->event($kind, [...$member, 'message' => 'Too late.', 'timeout_kind' => 'start_to_close'], 'sweep');
                }
                throw new \DurableWorkflow\Exception\ServerException('Refused.', 409, 'stale_activity_attempt', $cursor);
            }
            if (str_ends_with($uri, '/outcome')) {
                if ($body['report']['outcome'] === 'timed_out' && $this->timeoutsNotDue-- > 0) {
                    throw new \DurableWorkflow\Exception\ServerException('Refused.', 409, 'local_activity_timeout_not_due', $cursor);
                }
                if ($this->cancelAtOutcome && $attempt['cancellation_cleanup'] === null) {
                    $this->requestCancellation();
                    throw new \DurableWorkflow\Exception\ServerException('Refused.', 409, 'cancellation_requested');
                }
                if ($this->lostAtOutcome !== null) {
                    $this->lost = true;
                    throw new \DurableWorkflow\Exception\ServerException('Refused.', 409, $this->lostAtOutcome, $cursor);
                }
                $retry = $this->retryOutcome && !($this->keepsTheTask && $attemptNumber > 1);
                $late = $body['report']['outcome'] === 'timed_out';
                $kind = $retry ? 'ActivityRetryScheduled' : ($late ? 'ActivityTimedOut' : 'ActivityCompleted');
                $this->event($kind, [...$member, ...($late ? ['message' => 'Too late.', 'timeout_kind' => 'start_to_close'] : ['result' => $body['report']['result'] ?? null])], 'outcome-'.$attemptNumber);
                if ($this->outcomeFile !== null) { file_put_contents($this->outcomeFile, $attempt['activity_attempt_id']); }
                if ($this->loseOutcomeAck) { $this->loseOutcomeAck = false; throw new TransportException('Lost committed outcome acknowledgment.'); }
                return [...$attempt, 'recorded' => true, 'workflow_run_id' => 'run', 'event_id' => 'outcome-'.$attemptNumber,
                    'event_type' => $kind, 'recorded_at' => '2026-10-02T00:00:00.000000Z',
                    'claim_released' => $retry && !$this->keepsTheTask, 'created_task_ids' => $retry ? ['retry'] : [], ...$cursor];
            }
            $reply = [...$attempt, 'active' => true, 'renewed' => $body['renew_lease'] ?? false, 'stop_required' => false,
                'workflow_lease_expires_at' => '2026-10-02T00:00:10.000000Z',
                'heartbeat_recorded' => str_ends_with($uri, '/heartbeat'),
                'heartbeat_history_event_id' => str_ends_with($uri, '/heartbeat') ? 'heartbeat-event' : null, ...$cursor];
            if ($this->lost) {
                return [...$reply, 'active' => false, 'renewed' => false, 'stop_required' => true, 'reason' => $this->lostAtOutcome];
            }
            $cancelFiles = $this->cancelAfterFiles !== [] ? $this->cancelAfterFiles : ($this->cancelAfterFile === null ? [] : [$this->cancelAfterFile]);
            $cancel = $cancelFiles !== [] && count(array_filter($cancelFiles, 'is_file')) === count($cancelFiles);
            if (($cancel || $this->cancellation !== null) && $attempt['cancellation_cleanup'] === null) {
                $this->requestCancellation();
                return [...$reply, 'active' => false, 'renewed' => false, 'stop_required' => true,
                    'heartbeat_recorded' => false, 'heartbeat_history_event_id' => null,
                    'reason' => 'cancellation_requested', 'cancellation_request' => $this->cancellation,
                    'fenced' => true, 'cancellation_history_event_id' => 'activity-cancelled'];
            }
            return $reply;
        }
        if (str_ends_with($uri, '/complete')) { $this->completions[] = $body; return ['completed' => true]; }
        if (str_ends_with($uri, '/fail')) { $this->failures[] = $body; return ['failed' => true]; }
        if (str_ends_with($uri, '/heartbeat')) {
            if (str_contains($uri, '/workflow-tasks/')) {
                $this->preparedAtRenewal[] = count($this->operations('prepare'));
                if (end($this->preparedAtRenewal) === $this->losesTheTaskAfterPreparing) {
                    throw new \DurableWorkflow\Exception\ServerException('Workflow task lease has expired.', 409, 'lease_expired',
                        ['task_id' => 'task', 'lease_owner' => 'original', 'workflow_task_attempt' => $this->epoch, 'task_status' => 'leased']);
                }
            }
            return ['task_id' => 'task', 'lease_owner' => 'original', 'workflow_task_attempt' => $this->epoch, 'renewed' => true,
                'cancellation_request' => $this->cancellation === null ? null : [...$this->cancellation, 'history_refresh_page_token' => 'opaque-origin']];
        }
        throw new \RuntimeException('Unexpected prepared worker fixture request '.$uri);
    }

    private function requestCancellation(): void
    {
        if ($this->cancellation !== null) { return; }
        $this->cancellation = ['schema' => 'durable-workflow.cancellation-context/v1',
            'request_id' => 'root-request', 'root_request_id' => 'root-request',
            'root_workflow_instance_id' => 'workflow', 'root_workflow_run_id' => 'run', 'parent_request_id' => null,
            'reason' => 'operator request', 'requester' => ['type' => 'test'], 'source' => 'control_plane',
            'requested_at' => '2026-10-02T00:00:00.000000Z', 'cleanup_deadline_at' => $this->cleanupDeadline,
            'lineage' => [['request_id' => 'root-request', 'workflow_instance_id' => 'workflow', 'workflow_run_id' => 'run']]];
        $this->event('CooperativeCancellationRequested', ['workflow_run_id' => 'run', 'workflow_command_id' => 'root-request',
            'cleanup_deadline_at' => $this->cancellation['cleanup_deadline_at'], 'reason' => 'operator request',
            'cancellation' => $this->cancellation]);
        foreach ($this->scheduledMembers as $scheduled) { $this->event('ActivityCancelled', $scheduled); }
    }
    private static function boundedDeadline(string $serverTime, int $seconds, ?string $cleanupDeadline): string
    {
        $deadline = (new \DateTimeImmutable($serverTime))->modify('+'.$seconds.' seconds');
        if ($cleanupDeadline !== null && new \DateTimeImmutable($cleanupDeadline) < $deadline) {
            return $cleanupDeadline;
        }

        return $deadline->format('Y-m-d\TH:i:s.u\Z');
    }

    public function testArgumentsThatOnlyFitIntoStorageFailTheTask(): void
    {
        $limits = static fn (): \DurableWorkflow\Transport\PayloadLimits => new \DurableWorkflow\Transport\PayloadLimits(100000, 1000, 100000, true);
        $workflow = static fn (\DurableWorkflow\Worker\WorkflowContext $context, int $bytes): array => $context->all([
            static fn () => $context->localActivity('effect', [str_repeat('x', $bytes)])]);
        $replayer = new \DurableWorkflow\Worker\Replayer(new \DurableWorkflow\Codec\AvroPayloadCodec(), null, 'default', $limits);
        self::assertNotNull($replayer->replay($workflow, [], [500], 'queue')->preparedLocalActivityGroup);

        $this->expectExceptionMessageMatches('/^The local activity "effect" can\'t be sent, .* the limit is 1000\. Store the value elsewhere/');
        $replayer->replay($workflow, [], [2000], 'queue');
    }
}
