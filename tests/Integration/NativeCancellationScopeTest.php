<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\NativeCancellationScopeScenario;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Workflow-requested cancellation scopes against a real Server (sdk-php#702).
 *
 * DURABLE_WORKFLOW_SCOPES_URL names a Server that advertises cancellation_scopes v1;
 * DURABLE_WORKFLOW_PRE_SCOPES_URL names one that does not (for example 3.57.0).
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
        $descriptor = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']['cancellation_scopes'] ?? null;
        self::assertIsArray($descriptor);
        self::assertTrue($descriptor['supported']);
        self::assertSame(1, $descriptor['version']);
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

    public function testAServerWithoutScopesRefusesBeforeAnythingIsRecorded(): void
    {
        $client = $this->client('DURABLE_WORKFLOW_PRE_SCOPES_URL');
        self::assertNull($client->clusterInfo()->raw['worker_protocol']['server_capabilities']['cancellation_scopes'] ?? null);
        $queue = 'php-scope-'.bin2hex(random_bytes(4));
        $log = tempnam(sys_get_temp_dir(), 'dw-scope-refusal-');
        $this->spawn($queue, 'workflows', $log);

        $handle = $client->startWorkflow(NativeCancellationScopeScenario::PARENT, $queue, $queue, ['try_cancel']);
        $deadline = microtime(true) + 60;
        while (!str_contains((string) file_get_contents($log), 'cancellation_scope_execution_not_supported') && microtime(true) < $deadline) {
            usleep(200_000);
        }
        self::assertStringContainsString('cancellation_scope_execution_not_supported', (string) file_get_contents($log));
        $kinds = array_column($client->workflowHistory($queue, $handle->selectedRunId, 500)['events'], 'event_type');
        self::assertNotContains('CancellationScopeOpened', $kinds);
        self::assertNotContains('ChildWorkflowScheduled', $kinds);
        // Nothing was recorded, so the run is still open: Native reports it pending
        // in the running bucket until a workflow task completes.
        self::assertSame('running', strtolower((string) $handle->describe()->statusBucket));
        $handle->terminateSelectedRun('scope refusal check complete');
        unlink($log);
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

    private function spawn(string $queue, string $role, ?string $log = null): void
    {
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid !== 0) {
            $this->workers[] = $pid;

            return;
        }
        try {
            $worker = new Worker($this->connect(), $queue,
                workerId: $queue.'-'.$role.'-'.getmypid(), enableCooperativeCancellation: true,
                diagnosticListener: static function (string $event, array $context) use ($log): void {
                    if ($log !== null && in_array($event, ['worker.claim_aborted', 'worker.task_failed', 'worker.handler_failed'], true)) {
                        // An opening refused by the worker surfaces as a failed workflow handler
                        // whose exception carries the reason.
                        $exception = $context['exception'] ?? null;
                        $message = $context['message'] ?? ($exception instanceof \Throwable ? $exception->getMessage() : null);
                        file_put_contents($log, json_encode(['event' => $event, 'message' => $message])."\n", FILE_APPEND);
                    }
                });
            if ($role === 'workflows') {
                $worker->registerWorkflow(NativeCancellationScopeScenario::PARENT, NativeCancellationScopeScenario::parent(...));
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
