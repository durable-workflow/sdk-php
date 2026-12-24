<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\ConsoleLogger;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** A worker that loses the connection while it reads a run's history (#863). */
final class WorkerHistoryOutageTest extends TestCase
{
    /** @var list<string> */
    private array $requests = [];
    /** @var list<string> */
    private array $lines = [];

    public function testTheHistoryIsReadAgainAtOnce(): void
    {
        $this->work(new TransportException('reset', transientConnectionFailure: true), 2);

        self::assertCount(3, preg_grep('#/history$#', $this->requests) ?: []);
        self::assertCount(1, preg_grep('#/complete$#', $this->requests) ?: []);
        self::assertSame([], preg_grep('/task_|failed|finish/', $this->lines));
    }

    public function testATaskWhoseHistoryStaysAwayIsNoFailedWorkflow(): void
    {
        $this->work(new TransportException('reset', transientConnectionFailure: true), 100);

        self::assertCount(5, preg_grep('#/history$#', $this->requests) ?: []);
        self::assertSame([], preg_grep('#/(complete|fail)$#', $this->requests));
        self::assertSame([], preg_grep('/Workflow .* failed/', $this->lines), implode("\n", $this->lines));
        self::assertCount(1, preg_grep('/couldn\'t finish a task of workflow "order": reset The Server hands it out again\. \[workflow order-1, run run-1\]/', $this->lines) ?: [],
            implode("\n", $this->lines));
    }

    public function testARefusalIsNotRepeated(): void
    {
        $this->work(new TransportException('gone', 409, ['reason' => 'lease_expired']), 100);

        self::assertCount(1, preg_grep('#/history$#', $this->requests) ?: []);
    }

    private function work(TransportException $failure, int $times): void
    {
        $polled = false;
        $transport = FakeTransport::forWorker(handler: function (string $method, string $uri) use (&$polled, &$times, $failure): array {
            $this->requests[] = $path = (string) parse_url($uri, PHP_URL_PATH);
            if (str_ends_with($path, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 3600];
            }
            if (str_ends_with($path, '/workflow-tasks/poll') && !$polled) {
                $polled = true;

                return ['poll_status' => 'leased', 'task' => ['task_id' => 'task-1', 'workflow_id' => 'order-1', 'run_id' => 'run-1',
                    'workflow_type' => 'order', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'payload_codec' => 'avro',
                    'history_events' => [], 'next_history_page_token' => 'more']];
            }
            if (str_ends_with($path, '/task-1/history')) {
                if ($times-- > 0) {
                    throw $failure;
                }

                return ['history_events' => [], 'next_history_page_token' => null];
            }
            if (str_ends_with($path, '/task-1/heartbeat')) {
                return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
            }
            if (str_ends_with($path, '/task-1/complete')) {
                return ['task_id' => 'task-1', 'outcome' => 'completed', 'recorded' => true];
            }

            return $polled ? ['task' => null, 'poll_status' => 'stopped'] : ['task' => null, 'poll_status' => 'empty'];
        });
        $time = 0.0;
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            sleeper: static function (int $microseconds) use (&$time): void { $time += $microseconds / 1e6; },
            clock: static function () use (&$time): float { return $time; },
            logger: new ConsoleLogger(function (string $line): void { $this->lines[] = $line; }));
        $worker->registerWorkflow('order', static fn (WorkflowContext $context): string => 'done');
        $worker->run(0);
    }
}
