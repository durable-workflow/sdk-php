<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityResultNotSent;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A worker that was asked to stop delivers what it finished, or says that it couldn't (durable-workflow/.github#933). */
final class WorkerStopReportTest extends TestCase
{
    private float $now = 1000.0;
    /** @var list<array{0: string, 1: array<string, mixed>}> */
    private array $events = [];
    /** @var list<array{path: string, at: float, body: ?array<string, mixed>}> */
    private array $reports = [];
    /** @var list<array<string, int>> */
    private array $heartbeats = [];

    /** @param array<string, mixed> $task */
    private function worker(string $kind, array $task, float $awayFor, ?float $timeout, ?\Closure $activity = null, bool $pressure = false): Worker
    {
        $delivered = false;
        $handler = function (string $method, string $uri, array $headers, ?array $body) use ($kind, $task, $awayFor, $pressure, &$delivered): ?array {
            $path = substr($uri, strlen('https://server.example/api'));
            if ($path === '/worker/register') {
                return ['registered' => true, 'heartbeat_interval_seconds' => 10];
            }
            if (str_ends_with($uri, '/deregister')) {
                return [];
            }
            if ($path === '/worker/heartbeat') {
                $this->heartbeats[] = $body['task_slots'] ?? [];
            }
            if (str_ends_with($path, '/heartbeat')) {
                return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
            }
            if (str_ends_with($path, '/poll')) {
                if (!$delivered && str_contains($path, "/{$kind}-tasks/")) {
                    $delivered = true;

                    return ['poll_status' => 'leased', 'task' => $task];
                }

                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_contains($path, '-tasks/task-1/')) {
                $this->reports[] = ['path' => substr($path, strrpos($path, '/') + 1), 'at' => $this->now, 'body' => $body];
                if ($this->now < 1000.0 + $awayFor) {
                    throw $pressure ? TransportException::fromResponse(503, $answer = ['reason' => 'storage_pressure', 'retryable' => true, 'retry_after_seconds' => 2, 'storage_state' => 'draining', 'request_admitted' => false], json_encode($answer, JSON_THROW_ON_ERROR))
                        : new TransportException('Connection refused.', transientConnectionFailure: true);
                }

                return ['completed' => true, 'recorded' => true, 'outcome' => 'completed'];
            }
            self::fail("Unexpected worker request: {$method} {$uri}");
        };
        $worker = new Worker(new Client('https://server.example', transport: FakeTransport::forWorker(handler: $handler)), 'orders', workerId: 'worker-1',
            clock: fn (): float => $this->now,
            sleeper: function (int $microseconds): void { $this->now += $microseconds / 1_000_000; },
            diagnosticListener: function (string $event, array $context): void { $this->events[] = [$event, $context]; },
            shutdownTimeoutSeconds: $timeout);
        $worker->registerActivity('orders.charge', static function (ActivityContext $context) use (&$worker, $activity): string {
            $worker->requestShutdown();

            return $activity === null ? 'charged' : $activity();
        });

        return $worker;
    }

    /** @return array<string, mixed> */
    private static function activityTask(): array
    {
        return ['task_id' => 'task-1', 'activity_attempt_id' => 'attempt-1', 'attempt_number' => 2, 'lease_owner' => 'worker-1',
            'activity_type' => 'orders.charge', 'workflow_id' => 'order-1', 'run_id' => 'run-1', 'payload_codec' => 'avro'];
    }

    /** @return array<string, mixed> */
    private static function workflowTask(): array
    {
        return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'workflow_id' => 'order-1', 'run_id' => 'run-1',
            'workflow_type' => 'orders', 'payload_codec' => 'avro', 'history_events' => []];
    }

    /** @return iterable<string, array{0: bool}> */
    public static function outages(): iterable
    {
        yield 'no connection' => [false];
        yield 'storage pressure' => [true];
    }

    #[DataProvider('outages')]
    public function testAStoppingWorkerDeliversTheResultWhenTheServerComesBack(bool $pressure): void
    {
        $this->worker('activity', self::activityTask(), 3.0, null, pressure: $pressure)->run(0);

        self::assertGreaterThan(1, count($this->reports));
        self::assertSame(['complete'], array_values(array_unique(array_column($this->reports, 'path'))));
        self::assertGreaterThanOrEqual(1003.0, end($this->reports)['at']);
        self::assertNotContains('worker.outcome_unpublished', array_column($this->events, 0));
    }

    /** @return iterable<string, array{0: ?float, 1: float}> */
    public static function limits(): iterable
    {
        yield 'no time limit' => [null, 30.0];
        yield 'a time limit that is over' => [0.0, 5.0];
        yield 'a time limit' => [12.0, 12.0];
    }

    #[DataProvider('limits')]
    public function testAResultThatCannotBeSentEndsTheWorkerWithAnErrorThatNamesTheActivity(?float $timeout, float $seconds): void
    {
        $error = $this->failedRun($this->worker('activity', self::activityTask(), 1000.0, $timeout));

        self::assertSame(['orders.charge', 'order-1', 'run-1', 2, false], [$error->activityType, $error->workflowId, $error->runId, $error->attempt, $error->local]);
        self::assertStringContainsString('activity "orders.charge" of workflow "order-1", attempt 2', $error->getMessage());
        self::assertStringContainsString('Connection refused.', $error->getMessage());
        self::assertSame(['complete'], array_values(array_unique(array_column($this->reports, 'path'))), 'The activity did not fail.');
        self::assertEqualsWithDelta(1000.0 + $seconds, end($this->reports)['at'], 0.2);
        $lost = array_values(array_filter($this->events, static fn (array $event): bool => $event[0] === 'worker.outcome_unpublished'));
        self::assertCount(1, $lost);
        self::assertSame(['orders.charge', 'order-1', 2], [$lost[0][1]['activity_type'], $lost[0][1]['workflow_id'], $lost[0][1]['attempt_number']]);
    }

    public function testStoragePressureThatLastsIsNoFailureOfTheActivityEither(): void
    {
        $error = $this->failedRun($this->worker('activity', self::activityTask(), 1000.0, 0.0, pressure: true));

        self::assertSame('orders.charge', $error->activityType);
        self::assertSame(['complete'], array_values(array_unique(array_column($this->reports, 'path'))));
    }

    public function testTheReportOfAFailedActivityIsRepeatedToo(): void
    {
        $this->worker('activity', self::activityTask(), 3.0, null, static fn () => throw new \DomainException('Card refused.'))->run(0);
        self::assertGreaterThan(2, count($this->reports));
        self::assertSame(['fail'], array_values(array_unique(array_column($this->reports, 'path'))));

        $this->now = 1000.0;
        $error = $this->failedRun($this->worker('activity', self::activityTask(), 1000.0, 0.0, static fn () => throw new \DomainException('Card refused.')));
        self::assertSame('orders.charge', $error->activityType);
    }

    public function testAWorkflowTaskWithALocalActivityIsDeliveredToo(): void
    {
        $workflow = static fn (WorkflowContext $context): string => $context->localActivity('orders.charge', []);
        $worker = $this->worker('workflow', self::workflowTask(), 3.0, null);
        $worker->registerWorkflow('orders', $workflow);
        $worker->run(0);
        self::assertGreaterThan(2, count($this->reports));
        self::assertSame(['complete'], array_values(array_unique(array_column($this->reports, 'path'))));

        $this->now = 1000.0;
        $worker = $this->worker('workflow', self::workflowTask(), 1000.0, 0.0);
        $worker->registerWorkflow('orders', $workflow);
        $error = $this->failedRun($worker);
        self::assertTrue($error->local);
        self::assertStringContainsString('local activity "orders.charge" of workflow "order-1"', $error->getMessage());
    }

    /** The Server gives the tasks of a worker that says nothing to another one after 30 seconds, and the step would run there too. */
    public function testAStoppingWorkerSaysThatItIsThereWhileItWaitsForTheNextAttempt(): void
    {
        $attempts = 0;
        $worker = $this->worker('workflow', self::workflowTask(), 0.0, null, static function () use (&$attempts): string {
            return ++$attempts === 1 ? throw new \DomainException('Card refused.') : 'charged';
        });
        $worker->registerWorkflow('orders', static fn (WorkflowContext $context): string => $context->localActivity('orders.charge', [],
            ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [45]]]));
        $worker->run(0);

        self::assertSame(2, $attempts);
        self::assertSame(['complete'], array_column($this->reports, 'path'));
        self::assertGreaterThanOrEqual(3, count($this->heartbeats));
        foreach ($this->heartbeats as $slots) {
            self::assertSame(['workflow_available' => 0, 'activity_available' => 0, 'session_available' => 0], $slots);
        }
    }

    public function testAWorkerWhoseTimeToStopIsOverSaysNothingMore(): void
    {
        $worker = $this->worker('workflow', self::workflowTask(), 0.0, 0.0, static fn () => throw new \DomainException('Card refused.'));
        $worker->registerWorkflow('orders', static fn (WorkflowContext $context): string => $context->localActivity('orders.charge', [],
            ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [45]]]));
        $worker->run(0);

        self::assertSame([], $this->heartbeats);
        self::assertSame([], $this->reports);
    }

    public function testAnUnsentWorkflowTaskWithoutALocalActivityLosesNothing(): void
    {
        $worker = $this->worker('workflow', self::workflowTask(), 1000.0, 0.0);
        $worker->registerWorkflow('orders', static function (WorkflowContext $context) use (&$worker): string {
            $worker->requestShutdown();

            return 'done';
        });
        $worker->run(0);

        self::assertGreaterThan(2, count($this->reports));
        self::assertContains('worker.outcome_unpublished', array_column($this->events, 0));
    }

    private function failedRun(Worker $worker): ActivityResultNotSent
    {
        try {
            $worker->run(0);
        } catch (ActivityResultNotSent $error) {
            return $error;
        }
        self::fail('The worker ended as after an ordinary stop.');
    }
}
