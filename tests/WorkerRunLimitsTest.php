<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DateTimeImmutable;
use DateTimeZone;
use DurableWorkflow\Bridge\WorkerRunLimits;
use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/** sdk-php#796: run() ends after a number of tasks, after a time or at a memory limit. */
final class WorkerRunLimitsTest extends TestCase
{
    private const CARRY = ['activity_completion_workflow_poll' => true];

    /** @var list<string> */
    private array $calls = [];

    /** @var list<array{string, array<string, mixed>}> */
    private array $events = [];
    private int $polls = 0;

    public function testItStopsAfterTheTaskThatReachedTheLimit(): void
    {
        $worker = $this->worker(busy: true);
        $worker->run(0, maxTasks: 3);

        self::assertSame(['complete w1', 'complete w2', 'complete w3', 'deregister'], $this->calls);
        self::assertSame(['tasks', 3, 3], $this->reached());
    }

    public function testItStopsAfterTheRunningTaskWhenItsTimeIsOver(): void
    {
        $worker = $this->worker(busy: true, handler: static function (WorkflowContext $context): string {
            usleep(1_100_000);

            return 'done';
        });
        $worker->run(0, maxSeconds: 1);

        self::assertSame(['complete w1', 'deregister'], $this->calls);
        self::assertSame('seconds', $this->reached()[0]);
    }

    public function testAnIdleWorkerStopsWhenItsTimeIsOver(): void
    {
        $worker = $this->worker(busy: false);
        $started = microtime(true);
        $worker->run(0, maxTasks: 1, maxSeconds: 1);

        self::assertSame(['deregister'], $this->calls);
        self::assertSame('seconds', $this->reached()[0]);
        self::assertGreaterThanOrEqual(1.0, microtime(true) - $started);
    }

    public function testItStopsAfterTheTaskThatLeftTooMuchMemoryInUse(): void
    {
        $kept = [];
        $limit = (int) ceil(memory_get_usage(true) / 1048576) + 24;
        $worker = $this->worker(busy: true, handler: static function (WorkflowContext $context) use (&$kept): string {
            $kept[] = str_repeat('x', 10 * 1048576);

            return 'done';
        });
        $worker->run(0, maxTasks: 50, maxMemoryMegabytes: $limit);

        self::assertSame('memory_megabytes', $this->reached()[0]);
        self::assertGreaterThan(1, count($kept));
        self::assertLessThan(5, count($kept));
        self::assertSame('deregister', $this->calls[count($this->calls) - 1]);
        self::assertCount(count($kept) + 1, $this->calls);
    }

    /** An activity's completion can bring the next workflow task along. The worker holds its lease then. */
    public function testItFinishesATaskThatTheLastCompletionBroughtAlong(): void
    {
        $worker = $this->worker(busy: false, activity: true);
        $worker->run(0, maxTasks: 1);

        self::assertSame(['complete activity', 'complete w1', 'deregister'], $this->calls);
        self::assertSame(['tasks', 1, 1], $this->reached());
    }

    public function testWithoutALimitItRunsOn(): void
    {
        $worker = $this->worker(busy: true, handler: function (WorkflowContext $context) use (&$worker): string {
            if ($this->polls === 40) {
                $worker->requestShutdown();
            }

            return 'done';
        });
        $worker->run(0);

        self::assertCount(41, $this->calls);
        self::assertNotContains('worker.limit_reached', array_column($this->events, 0));
    }

    #[DataProvider('impossibleLimits')]
    public function testALimitBelowOneIsRefusedBeforeTheWorkerRegisters(array $limits): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(array_key_first($limits).' must be at least 1');
        try {
            $this->worker(busy: false)->run(0, ...$limits);
        } finally {
            self::assertSame([], $this->events);
        }
    }

    public static function impossibleLimits(): iterable
    {
        yield [['maxTasks' => 0]];
        yield [['maxSeconds' => -1]];
        yield [['maxMemoryMegabytes' => 0]];
    }

    public function testTheCommandsReadTheirOptions(): void
    {
        $options = ['max-tasks' => '500', 'max-time' => null, 'memory' => '200'];
        self::assertSame(['maxTasks' => 500, 'maxSeconds' => null, 'maxMemoryMegabytes' => 200],
            WorkerRunLimits::fromOptions(static fn (string $name): mixed => $options[$name]));

        $this->expectExceptionMessage('The --max-tasks option must be an integer of at least 1.');
        WorkerRunLimits::fromOptions(static fn (string $name): string => '1.5');
    }

    /** @return array{string, int, int} The limit, its value and what the worker had reached. */
    private function reached(): array
    {
        $names = array_column($this->events, 0);
        self::assertSame(1, array_count_values($names)['worker.limit_reached'] ?? 0);
        self::assertContains('worker.stopped', $names);
        $context = $this->events[array_search('worker.limit_reached', $names, true)][1];

        return [$context['limit'], $context['value'], $context[$context['limit']]];
    }

    private function worker(bool $busy, ?callable $handler = null, bool $activity = false): Worker
    {
        $task = fn (): array => ['poll_status' => 'leased', 'protocol_version' => '1.20', 'server_capabilities' => self::CARRY,
            'server_time' => self::time('now'), 'task' => ['task_id' => 'w'.++$this->polls, 'workflow_task_attempt' => 1,
                'lease_owner' => 'limited', 'workflow_id' => 'workflow-'.$this->polls, 'run_id' => 'run-'.$this->polls,
                'workflow_type' => 'limited', 'payload_codec' => 'avro', 'history_events' => [],
                'lease_expires_at' => self::time('+30 seconds')]];
        $empty = ['task' => null, 'poll_status' => 'empty', 'server_capabilities' => self::CARRY];
        $activities = 0;
        $transport = FakeTransport::forWorker(handler: function (string $method, string $uri, array $headers, ?array $body) use ($busy, $activity, $task, $empty, &$activities): array {
            $path = (string) parse_url($uri, PHP_URL_PATH);

            return match (true) {
                str_ends_with($path, '/worker/register') => ['registered' => true, 'heartbeat_interval_seconds' => 10],
                $method === 'DELETE' => $this->called('deregister', ['deregistered' => true]),
                str_ends_with($path, '/workflow-tasks/poll') => $busy ? $task() : $empty,
                str_ends_with($path, '/activity-tasks/poll') => $activity && ++$activities === 1 ? ['poll_status' => 'leased',
                    'server_capabilities' => self::CARRY, 'task' => ['task_id' => 'activity', 'activity_attempt_id' => 'attempt',
                        'lease_owner' => 'limited', 'activity_type' => 'limited', 'payload_codec' => 'avro']] : $empty,
                str_ends_with($path, '/query-tasks/poll') => $empty,
                str_ends_with($path, '/heartbeat') => ['task_id' => basename(dirname($path)), 'workflow_task_attempt' => 1,
                    'lease_owner' => 'limited', 'renewed' => true],
                str_ends_with($path, '/complete') => $this->called('complete '.basename(dirname($path)),
                    ['completed' => true] + (isset($body['workflow_poll']) ? ['workflow_poll' => ['leased' => true, 'answer' => $task()]] : [])),
                default => throw new RuntimeException("Unexpected request {$method} {$uri}"),
            };
        });
        $worker = new Worker(new Client('https://limited.invalid', transport: $transport), 'limited', workerId: 'limited',
            diagnosticListener: function (string $event, array $context): void {
                $this->events[] = [$event, $context];
            });
        $worker->registerWorkflow('limited', $handler ?? static fn (WorkflowContext $context): string => 'done');
        if ($activity) {
            $worker->registerActivity('limited', static fn (ActivityContext $context): int => 1);
        }

        return $worker;
    }

    /** @param array<string, mixed> $answer @return array<string, mixed> */
    private function called(string $what, array $answer): array
    {
        $this->calls[] = $what;

        return $answer;
    }

    private static function time(string $offset): string
    {
        return (new DateTimeImmutable($offset, new DateTimeZone('UTC')))->format('Y-m-d\TH:i:s.u\Z');
    }
}
