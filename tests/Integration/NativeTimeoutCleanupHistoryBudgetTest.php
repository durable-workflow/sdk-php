<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TimeoutCleanupNotSupported;
use DurableWorkflow\Exception\WorkflowTimedOut;
use DurableWorkflow\Tests\Support\NativeHistoryBudgetScenario as Scenario;
use DurableWorkflow\Tests\Support\ObservedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\TestCase;

/**
 * Timeout cleanup at start and the replay-safe history budget against a real Server (sdk-php#754).
 *
 * DURABLE_WORKFLOW_TIMEOUT_CLEANUP_URL names a Native Server (3.70.1 or later). The history budget
 * check needs that Server started with low continue-as-new thresholds:
 * `DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=40` and `DW_V2_HISTORY_EVENT_WARNING_THRESHOLD=20`.
 * DURABLE_WORKFLOW_TIMEOUT_CLEANUP_EXPORTS, when set, names a directory that receives each run's
 * history export and the workflow worker's claims, from which the replay fixtures are cut.
 *
 * Workers run in forked processes.
 */
final class NativeTimeoutCleanupHistoryBudgetTest extends TestCase
{
    private const EVENT_THRESHOLD = 40;
    private const WARNING_THRESHOLD = 20;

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

    public function testAStartWithoutACapableWorkerIsRefusedWithTheTypedException(): void
    {
        $client = $this->client();
        $queue = 'php-timeout-cleanup-refused-'.bin2hex(random_bytes(4));
        foreach ([false, true] as $withPlainWorker) {
            if ($withPlainWorker) {
                // A worker without cooperative cancellation does not advertise timeout cleanup.
                $this->spawn($client, $queue, 'plain', cooperative: false);
            }
            try {
                $client->startWorkflow(Scenario::CLEANUP, $queue.'-'.(int) $withPlainWorker, $queue,
                    executionTimeoutSeconds: 30, timeoutCleanupSeconds: 10);
                self::fail('The start was admitted without a capable worker.');
            } catch (TimeoutCleanupNotSupported $refused) {
                self::assertSame(422, $refused->status);
                self::assertSame($queue, $refused->taskQueue);
                self::assertSame('timeout_cleanup_not_supported', $refused->reason);
            }
        }
        // Nothing was started.
        foreach (['0', '1'] as $suffix) {
            try {
                $client->workflowHandle($queue.'-'.$suffix)->describe();
                self::fail('A refused start left a run.');
            } catch (ServerException $missing) {
                self::assertSame(404, $missing->status);
            }
        }
    }

    public function testTheRunCleansUpAtItsWorkDeadlineAndClosesTimedOut(): void
    {
        $client = $this->client();
        $queue = 'php-timeout-cleanup-'.bin2hex(random_bytes(4));
        $this->spawn($client, $queue, 'workflows');
        $this->spawn($client, $queue, 'activities');

        $handle = $client->startWorkflow(Scenario::CLEANUP, $queue, $queue, executionTimeoutSeconds: 30, timeoutCleanupSeconds: 20);
        try {
            $handle->result(timeoutSeconds: 60);
            self::fail('The run did not time out.');
        } catch (WorkflowTimedOut) {
        }

        $history = $this->history($client, $queue);
        $kinds = array_column($history, 'event_type');
        self::assertSame(20, $this->payload($history, 'WorkflowStarted')['timeout_cleanup']['allowance_seconds'] ?? null);
        self::assertContains('WorkflowTimeoutCleanupStarted', $kinds);
        self::assertContains('ActivityCompleted', $kinds, implode(',', $kinds));
        $cleanup = $this->payload($history, 'WorkflowTimedOut')['timeout_cleanup'] ?? null;
        self::assertSame('completed', $cleanup['outcome'] ?? null, json_encode($cleanup) ?: '');
        $this->export($client, $queue, $this->runId($client, $queue), 'cleanup');
    }

    public function testAChildTakesItsOwnAllowanceWrittenAsDurations(): void
    {
        $client = $this->client();
        $queue = 'php-child-timeout-cleanup-'.bin2hex(random_bytes(4));
        $this->spawn($client, $queue, 'workflows');
        $this->spawn($client, $queue, 'activities');

        $handle = $client->startWorkflow(Scenario::PARENT, $queue, $queue, [$queue], executionTimeoutSeconds: 120);
        $outcome = $handle->result(timeoutSeconds: 60);
        self::assertIsString($outcome);
        self::assertStringStartsWith('child ended: ', $outcome);

        $parent = $this->history($client, $queue);
        self::assertArrayNotHasKey('timeout_cleanup', $this->payload($parent, 'WorkflowStarted'), 'The parent did not opt in.');
        $started = $this->payload($parent, 'ChildRunStarted');
        $child = $client->workflowHistory($started['child_workflow_instance_id'], $started['child_workflow_run_id'], 500)['events'];
        self::assertSame(20, $this->payload($child, 'WorkflowStarted')['timeout_cleanup']['allowance_seconds'] ?? null);
        self::assertSame('completed', $this->payload($child, 'WorkflowTimedOut')['timeout_cleanup']['outcome'] ?? null);
        $this->export($client, $queue, $this->runId($client, $queue), 'parent');
    }

    public function testTheBudgetLoopContinuesAsNewWhereNativeRecommendsAndReplaysTheSameWay(): void
    {
        $client = $this->client();
        $queue = 'php-history-budget-'.bin2hex(random_bytes(4));
        $this->spawn($client, $queue, 'workflows');

        $first = $client->startWorkflow(Scenario::BUDGET, $queue, $queue, executionTimeoutSeconds: 300);
        $firstRun = (string) $first->selectedRunId;
        $readings = $client->workflowHandle($queue)->result(timeoutSeconds: 120);
        self::assertIsArray($readings);
        $last = count($readings) - 1;
        self::assertGreaterThan(2, $last);

        // Each reading is the Server's count when its task began, and the loop stopped at the first recommendation.
        $counts = array_column($readings, 'event_count');
        for ($index = 1; $index < $last; ++$index) {
            self::assertGreaterThan($counts[$index - 1], $counts[$index]);
        }
        self::assertSame(['event_count'], $readings[$last - 1]['dimensions']);
        self::assertTrue($readings[$last - 1]['recommended']);
        self::assertGreaterThanOrEqual(self::EVENT_THRESHOLD, $counts[$last - 1]);
        foreach (array_slice($readings, 0, $last - 1) as $reading) {
            self::assertFalse($reading['recommended']);
            self::assertSame($reading['event_count'] >= self::WARNING_THRESHOLD ? 'approaching' : 'ok', $reading['pressure']);
        }
        // The successor starts a fresh history.
        self::assertSame('ok', $readings[$last]['pressure']);
        self::assertLessThan(self::WARNING_THRESHOLD, $counts[$last]);

        // Replaying the closed first run, with a task far past every threshold, continues at the same iteration.
        $history = $client->workflowHistory($queue, $firstRun, 1000)['events'];
        $continued = array_search('WorkflowContinuedAsNew', array_column($history, 'event_type'), true);
        self::assertIsInt($continued);
        $replayed = Scenario::replay(Scenario::BUDGET, array_slice($history, 0, $continued), [],
            ['workflow_id' => $queue, 'run_id' => $firstRun, 'total_history_events' => 50_000,
                'continue_as_new_recommended' => true, 'history_budget_pressure' => 'continue_as_new_recommended']);
        $continue = $replayed[array_key_last($replayed)];
        self::assertSame('continue_as_new', $continue['type']);
        self::assertSame([array_slice($readings, 0, $last)], $continue['arguments']);
        $this->export($client, $queue, $firstRun, 'budget');
        $this->export($client, $queue, (string) $client->workflowHandle($queue)->describe()->runId, 'budget-successor');
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<string, mixed>
     */
    private function payload(array $history, string $kind): array
    {
        foreach ($history as $event) {
            if ($event['event_type'] === $kind) {
                return is_array($event['payload'] ?? null) ? $event['payload'] : [];
            }
        }
        self::fail("No {$kind} in ".implode(',', array_column($history, 'event_type')));
    }

    private function runId(Client $client, string $workflowId): string
    {
        return (string) $client->workflowHandle($workflowId)->describe()->runId;
    }

    /** @return list<array<string, mixed>> */
    private function history(Client $client, string $workflowId): array
    {
        return $client->workflowHistory($workflowId, $this->runId($client, $workflowId), 1000)['events'];
    }

    private function claims(string $queue): string
    {
        return sys_get_temp_dir().'/'.$queue.'.claims.jsonl';
    }

    private function export(Client $client, string $queue, string $run, string $name): void
    {
        $directory = getenv('DURABLE_WORKFLOW_TIMEOUT_CLEANUP_EXPORTS');
        if (!is_string($directory) || $directory === '') {
            return;
        }
        $claims = array_map(static fn (string $line): mixed => json_decode($line, true, flags: JSON_THROW_ON_ERROR),
            file($this->claims($queue), FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: []);
        file_put_contents("{$directory}/{$name}.json", json_encode(['name' => $name, 'workflow_id' => $queue, 'run_id' => $run,
            'export' => $client->exportWorkflowHistory($queue, $run), 'claims' => $claims],
            JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n");
    }

    private function client(): Client
    {
        $url = getenv('DURABLE_WORKFLOW_TIMEOUT_CLEANUP_URL');
        if (!is_string($url) || $url === '') {
            self::markTestSkipped('Set DURABLE_WORKFLOW_TIMEOUT_CLEANUP_URL to run this connected timeout cleanup check.');
        }
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('The connected timeout cleanup checks fork their workers.');
        }
        $this->url = $url;

        return $this->connect();
    }

    private function connect(?ObservedTransport $transport = null): Client
    {
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($this->url, transport: $transport, token: is_string($token) && $token !== '' ? $token : 'test-token');
    }

    /** Fork a worker and wait for its registration. */
    private function spawn(Client $client, string $queue, string $role, bool $cooperative = true): void
    {
        $workerId = $queue.'-'.$role;
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid === 0) {
            try {
                // The workflow worker keeps its claims, which the replay fixtures replay.
                $transport = $role === 'workflows' ? new ObservedTransport(null, ObservedTransport::claimRecorder($this->claims($queue))) : null;
                $worker = new Worker($this->connect($transport), $queue, workerId: $workerId, enableCooperativeCancellation: $cooperative);
                if ($role === 'activities') {
                    $worker->registerActivity(Scenario::RELEASE,
                        static fn (ActivityContext $context, bool $timeout): string => $timeout ? 'released at the deadline' : 'released');
                } else {
                    $worker->registerWorkflow(Scenario::BUDGET, Scenario::budget(...));
                    $worker->registerWorkflow(Scenario::CLEANUP, Scenario::cleanup(...));
                    $worker->registerWorkflow(Scenario::PARENT, Scenario::parent(...));
                }
                $worker->run(2);
            } finally {
                posix_kill(getmypid(), SIGKILL);
            }
        }
        $this->workers[] = $pid;
        $deadline = microtime(true) + 30;
        do {
            usleep(100_000);
            $registered = in_array($workerId, array_column($client->listWorkers($queue)['workers'] ?? [], 'worker_id'), true);
        } while (!$registered && microtime(true) < $deadline);
        self::assertTrue($registered, "The {$role} worker did not register.");
    }
}
