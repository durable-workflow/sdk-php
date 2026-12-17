<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\NativeCancellationScopeWaitScenario as Scenario;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * Condition waits in cancellation scopes against a real Server (sdk-php#729,
 * durable-workflow/server#1808).
 *
 * DURABLE_WORKFLOW_SCOPE_WAITS_URL names a Server whose `cancellation_scopes`
 * descriptor lists `condition_wait` and `selection_handle` (Native 3.63.0 or later).
 * DURABLE_WORKFLOW_PRE_SCOPE_WAITS_URL names one that runs scopes without them (for
 * example Native 3.62.0). DURABLE_WORKFLOW_SCOPE_WAIT_EXPORTS names a directory that
 * receives each run's history export, from which the replay fixtures are cut.
 */
final class NativeCancellationScopeWaitTest extends TestCase
{
    private const CANCELLED = 'cancelled: Workflow cancellation was requested.';

    /** @var list<int> */
    private array $workers = [];

    private string $url = '';

    protected function tearDown(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
        $this->workers = [];
    }

    public function testAScopedSignalWaitIsCancelledAndALateSignalReachesTheNextWait(): void
    {
        [$client, $queue, $run] = $this->start('signal');
        $this->waitFor($client, $queue, $run, 'ConditionWaitOpened');
        $scopeId = $client->updateWorkflow($queue, Scenario::STOP_UPDATE, [], 'completed', 30, runId: $run);
        $this->waitFor($client, $queue, $run, 'CancellationScopeDelivered');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['late'], $run);

        self::assertSame(['scope opened', self::CANCELLED, 'after the scope with 1'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $prepared = $this->only($events, 'CancellationScopeDeliveryPrepared');
        self::assertSame(['condition', 2], [$prepared['call_kind'], $prepared['sequence']]);
        self::assertSame([['condition', 2, null]], array_map(static fn (array $member): array =>
            [$member['kind'], $member['sequence'], $member['timer_id']], $prepared['wait_members']));
        $cancelled = $this->only($events, 'ConditionWaitCancelled');
        self::assertSame($prepared['wait_members'][0]['wait_id'], $cancelled['condition_wait_id']);
        self::assertSame(['durable-workflow.scoped-wait-cancellation/v1', $scopeId], [$cancelled['cancellation_scope']['schema'],
            $cancelled['cancellation_scope']['scope_id']]);
        $this->assertOrder($events, ['ConditionWaitCancelled', 'CancellationScopeDelivered', 'SignalReceived', 'SignalApplied', 'WorkflowCompleted']);
        // The late signal is not applied to the cancelled wait: the next wait, outside the scope, takes it.
        $this->assertNotSatisfied($events, $cancelled['condition_wait_id']);
        $this->export($client, $queue, $run, 'signal');
    }

    public function testATimedConditionWaitIsCancelledWithItsTimeoutTimer(): void
    {
        [$client, $queue, $run] = $this->start('condition');
        $this->waitFor($client, $queue, $run, 'TimerScheduled');
        $client->updateWorkflow($queue, Scenario::STOP_UPDATE, [], 'completed', 30, runId: $run);
        $this->waitFor($client, $queue, $run, 'CancellationScopeDelivered');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['late'], $run);

        self::assertSame(['scope opened', self::CANCELLED, 'after the scope with 1'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $member = $this->only($events, 'CancellationScopeDeliveryPrepared')['wait_members'][0];
        self::assertIsString($member['timer_id']);
        $timer = $this->only($events, 'TimerCancelled');
        self::assertSame([$member['timer_id'], 'condition_timeout'], [$timer['timer_id'], $timer['timer_kind']]);
        self::assertSame('durable-workflow.scoped-timer-cancellation/v1', $timer['cancellation_scope']['schema']);
        self::assertSame($member['timer_id'], $this->only($events, 'ConditionWaitCancelled')['timer_id']);
        self::assertNotContains('TimerFired', array_column($events, 'event_type'));
        $this->assertOrder($events, ['CancellationScopeDeliveryPrepared', 'ConditionWaitCancelled', 'TimerCancelled', 'CancellationScopeDelivered']);
        $this->export($client, $queue, $run, 'condition');
    }

    public function testAWaitResolvedBeforeTheCancellationKeepsItsResult(): void
    {
        [$client, $queue, $run] = $this->start('resolved');
        $this->waitFor($client, $queue, $run, 'ConditionWaitOpened');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['first'], $run);

        self::assertSame(['scope opened', 'scoped wait satisfied with 1', self::CANCELLED, 'after the scope with 1'],
            $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $prepared = $this->only($events, 'CancellationScopeDeliveryPrepared');
        // The delivery lands at the scope's timer and still freezes the satisfied wait.
        self::assertSame('timer', $prepared['call_kind']);
        self::assertSame(['condition'], array_column($prepared['wait_members'], 'kind'));
        self::assertNotContains('ConditionWaitCancelled', array_column($events, 'event_type'));
        $this->assertOrder($events, ['ConditionWaitSatisfied', 'ScopeCancellationRequested', 'CancellationScopeDeliveryPrepared',
            'CancellationScopeDelivered', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'resolved');
    }

    /**
     * A signal received while the claim that requests the cancellation is open, before the
     * fence (durable-workflow/server#1882), does not resolve the cancelled wait. Native applies
     * it on its own task after the delivery, and `signals()` reads it after the scope.
     */
    public function testASignalReceivedBeforeTheFenceStaysWithItsCancelledWait(): void
    {
        [$client, $queue, $run] = $this->start('kept');
        $this->waitFor($client, $queue, $run, 'TimerScheduled');
        $handshake = sys_get_temp_dir().'/'.$queue;
        $client->updateWorkflow($queue, Scenario::STOP_UPDATE, [], 'accepted', 30, runId: $run);
        $deadline = microtime(true) + 30;
        while (!is_file($handshake.'.in-update') && microtime(true) < $deadline) {
            usleep(50_000);
        }
        self::assertFileExists($handshake.'.in-update', 'The stop update never ran.');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['kept'], $run);
        touch($handshake.'.signalled');
        $this->waitFor($client, $queue, $run, 'SignalApplied');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['late'], $run);

        self::assertSame(['scope opened', self::CANCELLED, 'after the scope with 2'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $cancelled = $this->only($events, 'ConditionWaitCancelled');
        $this->assertNotSatisfied($events, $cancelled['condition_wait_id']);
        $kinds = array_column($events, 'event_type');
        $received = array_search('SignalReceived', $kinds, true);
        self::assertLessThan(array_search('CancellationScopeDeliveryPrepared', $kinds, true), $received, implode(',', $kinds));
        self::assertGreaterThan(array_search('CancellationScopeDelivered', $kinds, true), array_search('SignalApplied', $kinds, true),
            implode(',', $kinds));
        @unlink($handshake.'.in-update');
        @unlink($handshake.'.signalled');
        $this->export($client, $queue, $run, 'kept');
    }

    public function testAScopeDeliversAtASelectionHandle(): void
    {
        [$client, $queue, $run] = $this->start('handle');
        $this->waitFor($client, $queue, $run, 'CancellationScopeDelivered');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['late'], $run);

        self::assertSame(['scope opened', 'winner child', self::CANCELLED, 'after the scope with 1'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $delivered = $this->only($events, 'CancellationScopeDelivered');
        self::assertSame(['selection_handle', 5, 3, 1], [$delivered['call_kind'], $delivered['sequence'],
            $delivered['operation_sequence'], $delivered['operation_sequence_span']]);
        $this->only($events, 'ConditionWaitCancelled');
        $this->assertOrder($events, ['SelectionResolved', 'ScopeCancellationRequested', 'ConditionWaitCancelled', 'TimerCancelled',
            'CancellationScopeDelivered', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'handle');
    }

    public function testAWaitFencedAtAnotherBoundaryRaisesTheCancellationWhenAwaited(): void
    {
        [$client, $queue, $run] = $this->start('timer');
        $this->waitFor($client, $queue, $run, 'CancellationScopeDelivered');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['late'], $run);

        self::assertSame(['scope opened', 'winner child', 'timer: Workflow cancellation was requested.', self::CANCELLED,
            'after the scope with 1'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $delivered = $this->only($events, 'CancellationScopeDelivered');
        self::assertSame(['timer', 5], [$delivered['call_kind'], $delivered['sequence']]);
        $this->only($events, 'ConditionWaitCancelled');
        $this->export($client, $queue, $run, 'timer');
    }

    public function testAServerWithoutWaitMembersRefusesAScopedWaitBeforeItIsRecorded(): void
    {
        $client = $this->client('DURABLE_WORKFLOW_PRE_SCOPE_WAITS_URL');
        $descriptor = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']['cancellation_scopes'] ?? null;
        self::assertIsArray($descriptor);
        self::assertNotContains('condition_wait', $descriptor['member_kinds'] ?? []);
        $queue = 'php-scope-wait-'.bin2hex(random_bytes(4));
        $log = (string) tempnam(sys_get_temp_dir(), 'dw-scope-wait-refusal-');
        $this->spawn($client, $queue, $log);
        $run = $client->startWorkflow(Scenario::WORKFLOW, $queue, $queue, ['signal'])->selectedRunId;
        $deadline = microtime(true) + 60;
        while (!str_contains((string) file_get_contents($log), 'cancellation_scope_condition_wait_not_supported') && microtime(true) < $deadline) {
            usleep(200_000);
        }
        self::assertStringContainsString('cancellation_scope_condition_wait_not_supported', (string) file_get_contents($log));
        self::assertNotContains('ConditionWaitOpened', array_column($this->history($client, $queue, $run), 'event_type'));
        $client->workflowHandle($queue, $run)->terminateSelectedRun('scoped wait refusal check complete');
        unlink($log);
    }

    /** @return array{Client, string, string} */
    private function start(string $mode): array
    {
        $client = $this->client('DURABLE_WORKFLOW_SCOPE_WAITS_URL');
        $descriptor = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']['cancellation_scopes'] ?? null;
        self::assertIsArray($descriptor);
        self::assertContains('condition_wait', $descriptor['member_kinds']);
        self::assertContains('selection_handle', $descriptor['delivery_call_kinds']);
        $queue = 'php-scope-wait-'.$mode.'-'.bin2hex(random_bytes(4));
        $this->spawn($client, $queue);

        return [$client, $queue, $client->startWorkflow(Scenario::WORKFLOW, $queue, $queue, [$mode])->selectedRunId];
    }

    /** @return list<mixed> */
    private function outcome(Client $client, string $queue, string $run): array
    {
        $result = $client->workflowHandle($queue, $run)->resultOfSelectedRun(60, 0.5);
        self::assertIsArray($result);

        return $result;
    }

    /** @return list<array<string, mixed>> */
    private function history(Client $client, string $queue, string $run): array
    {
        return $client->workflowHistory($queue, $run, 500)['events'];
    }

    private function waitFor(Client $client, string $queue, string $run, string $kind): void
    {
        $deadline = microtime(true) + 60;
        do {
            usleep(200_000);
            $kinds = array_column($this->history($client, $queue, $run), 'event_type');
        } while (!in_array($kind, $kinds, true) && microtime(true) < $deadline);
        self::assertContains($kind, $kinds, implode(',', $kinds));
    }

    /**
     * @param list<array<string, mixed>> $events
     * @return array<string, mixed>
     */
    private function only(array $events, string $kind): array
    {
        $matching = array_values(array_filter($events, static fn (array $event): bool => $event['event_type'] === $kind));
        self::assertCount(1, $matching, $kind.': '.implode(',', array_column($events, 'event_type')));

        return $matching[0]['payload'];
    }

    /**
     * @param list<array<string, mixed>> $events
     * @param list<string> $order
     */
    private function assertOrder(array $events, array $order): void
    {
        $kinds = array_column($events, 'event_type');
        $positions = array_map(static fn (string $kind): int|false => array_search($kind, $kinds, true), $order);
        self::assertNotContains(false, $positions, implode(',', $kinds));
        $sorted = $positions;
        sort($sorted);
        self::assertSame($sorted, $positions, implode(',', $kinds));
    }

    /** @param list<array<string, mixed>> $events */
    private function assertNotSatisfied(array $events, string $waitId): void
    {
        foreach ($events as $event) {
            if (in_array($event['event_type'], ['ConditionWaitSatisfied', 'ConditionWaitTimedOut'], true)) {
                self::assertNotSame($waitId, $event['payload']['condition_wait_id'] ?? null, 'The cancelled wait kept another outcome.');
            }
        }
    }

    private function export(Client $client, string $queue, string $run, string $mode): void
    {
        $directory = getenv('DURABLE_WORKFLOW_SCOPE_WAIT_EXPORTS');
        if (!is_string($directory) || $directory === '') {
            return;
        }
        file_put_contents("{$directory}/{$mode}.json", json_encode(['mode' => $mode, 'workflow_id' => $queue, 'run_id' => $run,
            'history' => $this->history($client, $queue, $run), 'export' => $client->exportWorkflowHistory($queue, $run)],
            JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n");
    }

    private function client(string $variable): Client
    {
        $url = getenv($variable);
        if (!is_string($url) || $url === '') {
            self::markTestSkipped("Set {$variable} to run this connected scoped-wait check.");
        }
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('The connected scoped-wait checks fork their worker.');
        }
        $this->url = $url;

        return $this->connect();
    }

    private function connect(): Client
    {
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($this->url, token: is_string($token) && $token !== '' ? $token : 'test-token');
    }

    /** Fork the worker and wait for its registration, so each run's start records its signal contract. */
    private function spawn(Client $client, string $queue, ?string $log = null): void
    {
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid === 0) {
            $this->work($queue, $log);
        }
        $this->workers[] = $pid;
        $deadline = microtime(true) + 30;
        do {
            usleep(100_000);
            $registered = ($client->listWorkers($queue)['workers'] ?? []) !== [];
        } while (!$registered && microtime(true) < $deadline);
        self::assertTrue($registered, 'The worker did not register.');
    }

    private function work(string $queue, ?string $log): never
    {
        try {
            $worker = new Worker($this->connect(), $queue, workerId: $queue.'-'.getmypid(), enableCooperativeCancellation: true,
                diagnosticListener: static function (string $event, array $context) use ($log): void {
                    if ($log !== null && in_array($event, ['worker.claim_aborted', 'worker.task_failed', 'worker.handler_failed'], true)) {
                        $exception = $context['exception'] ?? null;
                        $message = $context['message'] ?? ($exception instanceof \Throwable ? $exception->getMessage() : null);
                        file_put_contents($log, json_encode(['event' => $event, 'message' => $message])."\n", FILE_APPEND);
                    }
                });
            $worker->registerWorkflow(Scenario::WORKFLOW, Scenario::workflow(...));
            $worker->declareSignal(Scenario::WORKFLOW, Scenario::SIGNAL, static function (string $value): void {});
            $worker->registerUpdate(Scenario::WORKFLOW, Scenario::STOP_UPDATE, static function (QueryContext $context) use ($queue): string {
                if (str_starts_with($queue, 'php-scope-wait-kept-')) {
                    // Hold the claim that requests the cancellation open until the signal is received.
                    $handshake = sys_get_temp_dir().'/'.$queue;
                    touch($handshake.'.in-update');
                    $deadline = microtime(true) + 30;
                    while (!is_file($handshake.'.signalled') && microtime(true) < $deadline) {
                        usleep(50_000);
                    }
                }

                return Scenario::stop($context);
            });
            $worker->registerWorkflow(Scenario::CHILD, static fn (WorkflowContext $context): string => 'child done');
            $worker->run(2);
        } finally {
            posix_kill(getmypid(), SIGKILL);
        }
    }
}
