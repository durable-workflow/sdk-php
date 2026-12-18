<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\NativeScopedAbandonScenario as Scenario;
use DurableWorkflow\Tests\Support\ObservedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use PHPUnit\Framework\TestCase;

/**
 * Scoped Abandon activities against a real Server (sdk-php#741, durable-workflow/server#1808).
 *
 * DURABLE_WORKFLOW_SCOPED_ABANDON_URL names a Server whose `cancellation_scopes` lists
 * `abandon` in `activity_cancellation_policies` (Native 3.67.0 or later).
 * DURABLE_WORKFLOW_PRE_SCOPED_ABANDON_URL names one that runs scopes without it (for example
 * Native 3.65.0). DURABLE_WORKFLOW_SCOPED_ABANDON_EXPORTS names a directory that receives each
 * run's history export, from which the replay fixtures are cut.
 *
 * The workflow and the activity run in separate forked workers. A file next to the task queue's
 * name releases the activity, so each test decides where its outcome lands in history. For
 * `before`, the workflow worker holds its `deliver` request until the activity has completed;
 * for `before-try-cancel` it holds `prepare`.
 */
final class NativeScopedAbandonTest extends TestCase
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

    public function testAnOutcomeRecordedBeforeTheDeliveryIsReturned(): void
    {
        [$client, $queue, $run] = $this->start('before');

        self::assertSame(['scope opened', 'returned done before', 'after'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $this->assertNotFenced($events);
        $this->assertOrder($events, ['ScopeCancellationRequested', 'CancellationScopeDeliveryPrepared', 'ActivityCompleted',
            'CancellationScopeDelivered', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'before');
    }

    public function testTheScopesNextCallAfterAReturnedOutcomeRaisesTheCancellation(): void
    {
        [$client, $queue, $run] = $this->start('before-next');

        self::assertSame(['scope opened', 'returned done before-next', self::CANCELLED, 'after'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $this->assertNotFenced($events);
        self::assertNotContains('TimerScheduled', array_column($events, 'event_type'));
        $this->assertOrder($events, ['CancellationScopeDeliveryPrepared', 'ActivityCompleted', 'CancellationScopeDelivered', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'before-next');
    }

    public function testAnOutcomeRecordedAfterTheDeliveryDoesNotChangeTheCancellation(): void
    {
        [$client, $queue, $run] = $this->start('after');
        $this->waitFor($client, $queue, $run, 'CancellationScopeDelivered');
        touch($this->release($queue));
        $this->waitFor($client, $queue, $run, 'ActivityCompleted');
        // Let the task the late result wakes finish before the signal.
        sleep(2);
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['now'], $run);

        self::assertSame(['scope opened', self::CANCELLED, 'finished', 'after'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $this->assertNotFenced($events);
        $this->assertOrder($events, ['ScopeCancellationRequested', 'CancellationScopeDeliveryPrepared', 'CancellationScopeDelivered',
            'ActivityCompleted', 'SignalReceived', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'after');
    }

    public function testTheRunClosesWhileTheAbandonedActivityRuns(): void
    {
        [$client, $queue, $run] = $this->start('open');

        self::assertSame(['scope opened', self::CANCELLED], $this->outcome($client, $queue, $run));
        touch($this->release($queue));
        $events = $this->history($client, $queue, $run);
        self::assertNotContains('ActivityCompleted', array_column($events, 'event_type'));
        $this->assertOrder($events, ['ScopeCancellationRequested', 'CancellationScopeDelivered', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'open');
    }

    /** The Go SDK's replay refused this shape (sdk-go#425); PHP's reads it for any policy. */
    public function testATryCancelOutcomeBetweenTheUpdatesRequestAndTheDeliveryReplays(): void
    {
        [$client, $queue, $run] = $this->start('before-try-cancel');

        self::assertSame(['scope opened', self::CANCELLED, 'after'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $this->assertOrder($events, ['ScopeCancellationRequested', 'UpdateCompleted', 'ActivityCompleted',
            'CancellationScopeDeliveryPrepared', 'CancellationScopeDelivered', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'before-try-cancel');
    }

    public function testAServerWithoutScopedAbandonRefusesItBeforeItIsRecorded(): void
    {
        $client = $this->client('DURABLE_WORKFLOW_PRE_SCOPED_ABANDON_URL');
        $descriptor = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']['cancellation_scopes'] ?? null;
        self::assertIsArray($descriptor);
        self::assertNotContains('abandon', $descriptor['activity_cancellation_policies'] ?? []);
        $queue = 'php-scope-abandon-refused-'.bin2hex(random_bytes(4));
        $log = (string) tempnam(sys_get_temp_dir(), 'dw-scope-abandon-refusal-');
        $this->spawn($client, $queue, 'workflows', $log);
        $run = $client->startWorkflow(Scenario::WORKFLOW, $queue, $queue, ['after'])->selectedRunId;
        $deadline = microtime(true) + 60;
        while (!str_contains((string) file_get_contents($log), 'cancellation_scope_activity_abandon_not_supported') && microtime(true) < $deadline) {
            usleep(200_000);
        }
        self::assertStringContainsString('cancellation_scope_activity_abandon_not_supported', (string) file_get_contents($log));
        self::assertNotContains('ActivityScheduled', array_column($this->history($client, $queue, $run), 'event_type'));
        $client->workflowHandle($queue, $run)->terminateSelectedRun('scoped abandon refusal check complete');
        unlink($log);
    }

    /** @return array{Client, string, string} */
    private function start(string $mode): array
    {
        $client = $this->client('DURABLE_WORKFLOW_SCOPED_ABANDON_URL');
        $descriptor = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']['cancellation_scopes'] ?? null;
        self::assertIsArray($descriptor);
        self::assertContains('abandon', $descriptor['activity_cancellation_policies']);
        $queue = 'php-scope-abandon-'.$mode.'-'.bin2hex(random_bytes(4));
        @unlink($this->release($queue));
        $this->spawn($client, $queue, 'workflows', null, $mode);
        $this->spawn($client, $queue, 'activities');
        $run = $client->startWorkflow(Scenario::WORKFLOW, $queue, $queue, [$mode])->selectedRunId;
        $this->waitFor($client, $queue, $run, 'ActivityStarted');
        $scopeId = $client->updateWorkflow($queue, Scenario::STOP_UPDATE, [], 'completed', 30, runId: $run);
        self::assertIsString($scopeId);
        self::assertNotSame('root', $scopeId);

        return [$client, $queue, $run];
    }

    private function claims(string $queue): string
    {
        return sys_get_temp_dir().'/'.$queue.'.claims.jsonl';
    }

    private function release(string $queue): string
    {
        return sys_get_temp_dir().'/'.$queue.'.release';
    }

    /** @param list<array<string, mixed>> $events */
    private function assertNotFenced(array $events): void
    {
        foreach ($events as $event) {
            if ($event['event_type'] === 'ActivityCancelled') {
                self::assertNotSame('cancellation_scope', $event['payload']['cancellation_reason'] ?? null,
                    'The delivery fenced the abandoned activity: '.json_encode($event['payload']));
                self::assertArrayNotHasKey('cancellation_scope', $event['payload']);
            }
        }
        $delivered = $this->only($events, 'CancellationScopeDelivered');
        self::assertSame('activity', $delivered['call_kind']);
    }

    /** @return list<mixed> */
    private function outcome(Client $client, string $queue, string $run): array
    {
        $result = $client->workflowHandle($queue, $run)->resultOfSelectedRun(90, 0.5);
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

    private function export(Client $client, string $queue, string $run, string $mode): void
    {
        $directory = getenv('DURABLE_WORKFLOW_SCOPED_ABANDON_EXPORTS');
        if (!is_string($directory) || $directory === '') {
            return;
        }
        $claims = array_map(static fn (string $line): mixed => json_decode($line, true, flags: JSON_THROW_ON_ERROR),
            file($this->claims($queue), FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: []);
        file_put_contents("{$directory}/{$mode}.json", json_encode(['mode' => $mode, 'workflow_id' => $queue, 'run_id' => $run,
            'history' => $this->history($client, $queue, $run), 'export' => $client->exportWorkflowHistory($queue, $run), 'claims' => $claims],
            JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n");
    }

    private function client(string $variable): Client
    {
        $url = getenv($variable);
        if (!is_string($url) || $url === '') {
            self::markTestSkipped("Set {$variable} to run this connected scoped abandon check.");
        }
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('The connected scoped abandon checks fork their workers.');
        }
        $this->url = $url;

        return $this->connect();
    }

    private function connect(?ObservedTransport $transport = null): Client
    {
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');
        $token = is_string($token) && $token !== '' ? $token : 'test-token';

        return new Client($this->url, transport: $transport, token: $token);
    }

    /** Fork a worker and wait for its registration. */
    private function spawn(Client $client, string $queue, string $role, ?string $log = null, ?string $mode = null): void
    {
        $before = count($client->listWorkers($queue)['workers'] ?? []);
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid === 0) {
            $this->work($queue, $role, $log, $mode);
        }
        $this->workers[] = $pid;
        $deadline = microtime(true) + 30;
        do {
            usleep(100_000);
            $registered = count($client->listWorkers($queue)['workers'] ?? []) > $before;
        } while (!$registered && microtime(true) < $deadline);
        self::assertTrue($registered, "The {$role} worker did not register.");
    }

    private function work(string $queue, string $role, ?string $log, ?string $mode): never
    {
        try {
            $release = $this->release($queue);
            $route = match ($mode) {
                'before', 'before-next' => '/cancellation-scopes/deliver',
                'before-try-cancel' => '/cancellation-scopes/prepare',
                default => null,
            };
            $hold = null;
            if ($route !== null) {
                // Release the activity, and send the request only once its outcome is in history.
                $observer = $this->connect();
                $hold = static function (string $uri) use ($route, $release, $observer, $queue): void {
                    if (!str_ends_with(parse_url($uri, PHP_URL_PATH) ?: $uri, $route) || is_file($release)) {
                        return;
                    }
                    touch($release);
                    $deadline = microtime(true) + 30;
                    do {
                        usleep(100_000);
                        $run = $observer->workflowHandle($queue)->describe()->runId;
                        $kinds = array_column($observer->workflowHistory($queue, $run, 500)['events'], 'event_type');
                    } while (!in_array('ActivityCompleted', $kinds, true) && microtime(true) < $deadline);
                };
            }
            // The workflow worker keeps its claims, which the replay fixtures replay.
            $transport = $role === 'workflows' ? new ObservedTransport($hold, ObservedTransport::claimRecorder($this->claims($queue))) : null;
            $worker = new Worker($this->connect($transport), $queue, workerId: $queue.'-'.$role.'-'.getmypid(),
                enableCooperativeCancellation: true,
                diagnosticListener: static function (string $event, array $context) use ($log): void {
                    if ($log !== null && in_array($event, ['worker.claim_aborted', 'worker.task_failed', 'worker.handler_failed'], true)) {
                        $exception = $context['exception'] ?? null;
                        $message = $context['message'] ?? ($exception instanceof \Throwable ? $exception->getMessage() : null);
                        file_put_contents($log, json_encode(['event' => $event, 'message' => $message])."\n", FILE_APPEND);
                    }
                });
            if ($role === 'workflows') {
                $worker->registerWorkflow(Scenario::WORKFLOW, Scenario::workflow(...));
                $worker->declareSignal(Scenario::WORKFLOW, Scenario::SIGNAL, static function (string $value): void {});
                $worker->registerUpdate(Scenario::WORKFLOW, Scenario::STOP_UPDATE, static function (QueryContext $context): string {
                    $scopeId = $context->cancellationScopeId() ?? throw new \RuntimeException('The run is not waiting inside a scope.');
                    $context->requestScopeCancellation($scopeId, 'the stop update arrived', 30);

                    return $scopeId;
                });
            } else {
                $worker->registerActivity(Scenario::ACTIVITY, static function (ActivityContext $context, string $mode) use ($release): string {
                    $deadline = microtime(true) + 60;
                    while (!is_file($release) && microtime(true) < $deadline) {
                        usleep(50_000);
                    }

                    return 'done '.$mode;
                });
                $worker->registerActivity(Scenario::AFTER, static fn (ActivityContext $context): string => 'after');
            }
            $worker->run(2);
        } finally {
            posix_kill(getmypid(), SIGKILL);
        }
    }
}
