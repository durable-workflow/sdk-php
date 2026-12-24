<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\NativeCancellationScopeScenario;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Workflow-requested cancellation scopes against a real Server (sdk-php#702).
 *
 * DURABLE_WORKFLOW_SCOPES_URL names the Server.
 * Workflows and activities run in separate forked workers so a running activity never
 * holds up the workflow task that cancels it.
 */
final class NativeCancellationScopeTest extends TestCase
{
    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
        $this->workers = [];
    }

    /** @return list<array{string}> */
    public static function childPolicies(): array
    {
        return [['try_cancel'], ['wait_cancellation_completed'], ['abandon']];
    }

    #[DataProvider('childPolicies')]
    public function testScopeCancelStopsItsMembersAndTheParentContinues(string $policy): void
    {
        $client = $this->client('DURABLE_WORKFLOW_SCOPES_URL');
        $queue = 'php-scope-'.bin2hex(random_bytes(4));
        $this->spawn($queue, 'workflows');
        $this->spawn($queue, 'activities');

        $handle = $client->startWorkflow(NativeCancellationScopeScenario::PARENT, $queue, $queue, [$policy]);
        self::assertSame(['scope opened', 'child started', 'winner stop',
            'cancelled: Workflow cancellation was requested.', 'after ran'], $handle->resultOfSelectedRun(120, 0.5));

        $kinds = array_column($client->workflowHistory($queue, $handle->selectedRunId, 500)['events'], 'event_type');
        $order = ['CancellationScopeOpened', 'ChildWorkflowScheduled', 'ScopeCancellationRequested',
            'CancellationScopeDeliveryPrepared', 'TimerCancelled', 'ActivityCancelled', 'ChildCancellationRequested',
            'CancellationScopeDelivered', 'WorkflowCompleted'];
        $positions = array_map(static fn (string $kind): int|false => array_search($kind, $kinds, true), $order);
        self::assertNotContains(false, $positions, implode(',', $kinds));
        $sorted = $positions;
        sort($sorted);
        self::assertSame($sorted, $positions, implode(',', $kinds));
        if ($policy === 'wait_cancellation_completed') {
            self::assertLessThan(array_search('CancellationScopeDelivered', $kinds, true),
                array_search('ChildRunCancelled', $kinds, true), 'The waiting child closes before delivery.');
        }
    }

    public function testAnUpdateHandlerCancelsTheScopeTheRunWaitsIn(): void
    {
        $client = $this->client('DURABLE_WORKFLOW_SCOPES_URL');
        $queue = 'php-scope-update-'.bin2hex(random_bytes(4));
        $this->spawn($queue, 'workflows');
        $this->spawn($queue, 'activities');

        $handle = $client->startWorkflow(NativeCancellationScopeScenario::UPDATED, $queue, $queue, []);
        $deadline = microtime(true) + 60;
        do {
            usleep(200_000);
            $kinds = array_column($client->workflowHistory($queue, $handle->selectedRunId, 500)['events'], 'event_type');
        } while (!in_array('ActivityStarted', $kinds, true) && microtime(true) < $deadline);
        self::assertContains('ActivityStarted', $kinds, implode(',', $kinds));

        $scopeId = $client->updateWorkflow($queue, NativeCancellationScopeScenario::STOP_UPDATE, [], 'completed', 30,
            runId: $handle->selectedRunId);
        self::assertIsString($scopeId);
        self::assertNotSame('root', $scopeId);
        self::assertSame(['cancelled: Workflow cancellation was requested.', 'after ran'],
            array_slice($handle->resultOfSelectedRun(120, 0.5), -2));

        $events = $client->workflowHistory($queue, $handle->selectedRunId, 500)['events'];
        $kinds = array_column($events, 'event_type');
        $order = ['CancellationScopeOpened', 'ActivityScheduled', 'ScopeCancellationRequested', 'UpdateCompleted',
            'ActivityCancelled', 'CancellationScopeDelivered', 'WorkflowCompleted'];
        $positions = array_map(static fn (string $kind): int|false => array_search($kind, $kinds, true), $order);
        self::assertNotContains(false, $positions, implode(',', $kinds));
        $sorted = $positions;
        sort($sorted);
        self::assertSame($sorted, $positions, implode(',', $kinds));
        $request = $events[array_search('ScopeCancellationRequested', $kinds, true)];
        self::assertSame($scopeId, $request['payload']['scope_id']);
        // The export keeps each event's workflow task: the request rides in
        // the update's completion, which is how replay tells it from the body.
        $exported = $client->exportWorkflowHistory($queue, $handle->selectedRunId)['history_events'];
        $tasks = array_column($exported, 'workflow_task_id', 'type');
        self::assertIsString($tasks['ScopeCancellationRequested'] ?? null);
        self::assertSame($tasks['UpdateCompleted'] ?? null, $tasks['ScopeCancellationRequested']);
        $fixture = getenv('DURABLE_WORKFLOW_SCOPE_UPDATE_FIXTURE');
        if (is_string($fixture) && $fixture !== '') {
            file_put_contents($fixture, json_encode(['workflow_id' => $queue, 'run_id' => $handle->selectedRunId,
                'events' => $events], JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES)."\n");
        }
    }

    /** The cancellation comes just before the workflow's next step. The cleanup runs to its end, and the export replays without a Server. */
    #[DataProvider('cancelledRuns')]
    public function testACancelledRunCleansUpAndItsExportReplays(string $workflow): void
    {
        $client = $this->client('DURABLE_WORKFLOW_SCOPES_URL');
        $queue = 'php-scope-cancelled-'.bin2hex(random_bytes(4));
        $handle = $client->startWorkflow($workflow, $queue, $queue);
        $this->spawn($queue, 'cancelled runs');
        $this->waitFor($client, $handle, 'TimerFired');
        $handle->cancelSelectedRun('stop', 30);
        $events = $this->waitFor($client, $handle, 'WorkflowCancelled');
        $finished = array_filter($events, static fn (array $event): bool => $event['event_type'] === 'ActivityCompleted');
        self::assertContains('scope.after', array_column(array_column($finished, 'payload'), 'activity_type'), implode(',', array_column($events, 'event_type')));

        $this->expectException(WorkflowCancelled::class);
        (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(NativeCancellationScopeScenario::cancelledRuns()[$workflow],
            $client->exportPortableWorkflowHistory($queue, $handle->selectedRunId), $queue);
    }

    /** @return iterable<string, array{string}> */
    public static function cancelledRuns(): iterable
    {
        foreach (array_keys(NativeCancellationScopeScenario::cancelledRuns()) as $workflow) {
            yield $workflow => [$workflow];
        }
    }

    /** @return list<array<string, mixed>> */
    private function waitFor(Client $client, WorkflowHandle $handle, string $kind): array
    {
        $deadline = microtime(true) + 45;
        do {
            usleep(50_000);
            $events = $client->workflowHistory($handle->workflowId, $handle->selectedRunId, 500)['events'];
        } while (!in_array($kind, array_column($events, 'event_type'), true) && microtime(true) < $deadline);
        self::assertContains($kind, array_column($events, 'event_type'));

        return $events;
    }

    private function client(string $variable): Client
    {
        $url = getenv($variable);
        if (!is_string($url) || $url === '') {
            self::markTestSkipped("Set {$variable} to run this connected scope check.");
        }
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('The connected scope check forks its workers.');
        }
        $this->url = $url;

        return $this->connect();
    }

    private string $url = '';

    private function connect(): Client
    {
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($this->url, token: is_string($token) && $token !== '' ? $token : 'test-token');
    }

    private function spawn(string $queue, string $role): void
    {
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid !== 0) {
            $this->workers[] = $pid;

            return;
        }
        try {
            $worker = new Worker($this->connect(), $queue,
                workerId: $queue.'-'.$role.'-'.getmypid(), activityProcesses: true);
            if ($role === 'cancelled runs') {
                foreach (NativeCancellationScopeScenario::cancelledRuns() as $name => $run) {
                    $worker->registerWorkflow($name, $run);
                }
                $worker->registerActivity('scope.after', static fn (ActivityContext $context): string => 'after ran');
                $worker->registerActivity('scope.local', static fn (ActivityContext $context): string => 'local ran');
            } elseif ($role === 'workflows') {
                $worker->registerWorkflow(NativeCancellationScopeScenario::PARENT, NativeCancellationScopeScenario::parent(...));
                $worker->registerWorkflow(NativeCancellationScopeScenario::UPDATED, NativeCancellationScopeScenario::updated(...));
                $worker->registerUpdate(NativeCancellationScopeScenario::UPDATED, NativeCancellationScopeScenario::STOP_UPDATE,
                    NativeCancellationScopeScenario::stop(...));
                $worker->registerWorkflow('scope.child', static function (WorkflowContext $context): string {
                    $context->sleep(3600);

                    return 'child finished';
                });
            } else {
                $worker->registerActivity('scope.slow', static function (ActivityContext $context): string {
                    sleep(300);

                    return 'slow finished';
                });
                $worker->registerActivity('scope.after', static fn (ActivityContext $context): string => 'after ran');
            }
            $worker->run(2);
        } finally {
            posix_kill(getmypid(), SIGKILL);
        }
    }
}
