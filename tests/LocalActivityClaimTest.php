<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Tests\Support\Registration;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** Between local activities, the worker asks the Server whether it still has the task, at most once a second (sdk-php#987). */
final class LocalActivityClaimTest extends TestCase
{
    private string $log;
    private int $questions = 0;
    private int $lostAfter = PHP_INT_MAX;
    /** @var ?array<string, mixed> */
    private ?array $completion = null;

    protected function setUp(): void
    {
        $this->log = (string) tempnam(sys_get_temp_dir(), 'claim');
    }

    protected function tearDown(): void
    {
        unlink($this->log);
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testManyShortOnesShareAQuestion(bool $processes): void
    {
        $started = microtime(true);
        $this->work($processes, 100, 0);

        // A process's renewals during its activity come on top.
        self::assertLessThanOrEqual(2 * (1 + (int) (microtime(true) - $started)), $this->questions);
        self::assertCount(101, $this->completion['commands'] ?? []);
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testNoneStartsOnAClaimThatALongOneLost(bool $processes): void
    {
        $this->lostAfter = 1;
        $this->work($processes, 2, 1_100_000);

        self::assertSame(['started', 'ended'], file($this->log, FILE_IGNORE_NEW_LINES));
        self::assertNull($this->completion);
    }

    private function work(bool $processes, int $activities, int $microseconds): void
    {
        if ($processes && !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires pcntl.');
        }
        $log = $this->log;
        $transport = $this->bounded(function (string $method, string $uri, array $headers, ?array $body): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['task' => ['task_id' => 'task', 'workflow_id' => 'workflow', 'run_id' => 'run', 'workflow_task_attempt' => 1,
                    'workflow_type' => 'flow', 'lease_owner' => 'owner', 'payload_codec' => 'avro', 'history_events' => []]];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/complete')) {
                $this->completion = $body;

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/heartbeat')) {
                ++$this->questions;
                if (substr_count((string) file_get_contents($this->log), 'ended') >= $this->lostAfter) {
                    throw new ServerException('Another worker has the task.', 409, 'lease_owner_mismatch', ['task_id' => 'task', 'reason' => 'lease_owner_mismatch']);
                }

                return ['task_id' => 'task', 'workflow_task_attempt' => 1, 'lease_owner' => 'owner', 'renewed' => true];
            }

            return str_ends_with($uri, '/poll') ? ['task' => null] : Registration::accepted();
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'owner', activityProcesses: $processes);
        $worker->registerWorkflow('flow', static function (WorkflowContext $context) use ($activities): string {
            for ($i = 0; $i < $activities; ++$i) {
                $context->localActivity('step');
            }

            return 'done';
        });
        $worker->registerActivity('step', static function (ActivityContext $context) use ($log, $microseconds): void {
            file_put_contents($log, "started\n", FILE_APPEND);
            usleep($microseconds);
            file_put_contents($log, "ended\n", FILE_APPEND);
        });
        $worker->tick(0);
    }

    /** @param \Closure(string, string, array<string, string>, ?array<string, mixed>): array<string, mixed> $handler */
    private function bounded(\Closure $handler): BoundedTransport
    {
        return new class ($handler) implements BoundedTransport {
            public function __construct(private readonly \Closure $handler)
            {
            }

            public function supportsBoundedRequests(): bool
            {
                return true;
            }

            public function send(string $method, string $uri, array $headers, ?array $body = null): array
            {
                return ($this->handler)($method, $uri, $headers, $body);
            }

            public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): array
            {
                return ($this->handler)($method, $uri, $headers, $body);
            }
        };
    }
}
