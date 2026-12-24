<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkerPollFairnessTest extends TestCase
{
    /** @param list<string> $blockedKinds */
    #[DataProvider('blockedKinds')]
    public function testWaitCapacityRefusalsGiveEveryTaskKindATurn(array $blockedKinds): void
    {
        $now = 0.0;
        $worker = null;
        $polls = [];
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use ($blockedKinds, &$polls): array {
            preg_match('#/worker/(workflow|activity|query)-tasks/poll$#', $uri, $match);
            self::assertNotEmpty($match);
            $kind = $match[1];
            $polls[] = ['kind' => $kind, 'id' => $body['poll_request_id']];
            if (in_array($kind, $blockedKinds, true)) {
                throw self::capacityRefusal($kind);
            }

            return ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float {
                return $now;
            },
            sleeper: static function (int $microseconds) use (&$now, &$worker): void {
                $now += $microseconds / 1_000_000;
                if ($now >= 20) {
                    $worker->requestShutdown();
                }
            },
        );

        self::assertFalse($worker->tick(5));
        self::assertFalse($worker->tick(5));

        self::assertSame(['workflow', 'activity', 'query', 'workflow', 'activity', 'query'], array_column($polls, 'kind'));
        self::assertCount(6, array_unique(array_column($polls, 'id')));
        self::assertGreaterThanOrEqual(count($blockedKinds) * 2, $now);
        self::assertEqualsWithDelta(count($blockedKinds) * 2, $now, 0.000_01);
    }

    /** @return iterable<string, array{list<string>}> */
    public static function blockedKinds(): iterable
    {
        yield 'workflow' => [['workflow']];
        yield 'activity' => [['activity']];
        yield 'query' => [['query']];
        yield 'all' => [['workflow', 'activity', 'query']];
    }

    #[DataProvider('pollKinds')]
    public function testCrossKindWakeTriggersOneImmediateSweep(string $wakingKind): void
    {
        $polls = [];
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use ($wakingKind, &$polls): array {
            preg_match('#/worker/(workflow|activity|query)-tasks/poll$#', $uri, $match);
            self::assertNotEmpty($match);
            $polls[] = ['kind' => $match[1], 'timeout' => $body['timeout_seconds']];

            return [
                'task' => null,
                'poll_status' => count($polls) <= 3 && $match[1] === $wakingKind
                    ? 'task_queue_changed'
                    : 'empty',
            ];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders');

        self::assertFalse($worker->tick(5));
        self::assertFalse($worker->tick(5));
        self::assertFalse($worker->tick(5));

        self::assertSame(
            ['workflow', 'activity', 'query', 'workflow', 'activity', 'query', 'workflow', 'activity', 'query'],
            array_column($polls, 'kind'),
        );
        self::assertSame([5, 0, 0, 0, 0, 0, 5, 0, 0], array_column($polls, 'timeout'));
    }

    public function testAnIdleTickWaitsInOnePollOnly(): void
    {
        $polls = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$polls): array {
            preg_match('#/worker/(workflow|activity|query)-tasks/poll$#', $uri, $match);
            $polls[] = [$match[1], $body['timeout_seconds']];

            return ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders');

        self::assertFalse($worker->tick(5));
        self::assertFalse($worker->tick(5));

        $idle = [['workflow', 5], ['activity', 0], ['query', 0]];
        self::assertSame([...$idle, ...$idle], $polls);
    }

    public function testAnIdleManagedWorkerLooksAtOtherKindsAfterEverySecondWait(): void
    {
        $polls = [];
        $waits = 0;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$polls, &$waits): array {
            if (preg_match('#/worker/(workflow|activity|query)-tasks/poll$#', $uri, $match) !== 1) {
                return ['registered' => true, 'acknowledged' => true];
            }
            $polls[] = [$match[1], $body['timeout_seconds']];
            if ($match[1] === 'workflow' && ++$waits === 5) {
                return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }

            return ['task' => null, 'poll_status' => $waits === 4 ? 'task_queue_changed' : 'empty'];
        });

        (new Worker(new Client('https://server.example', transport: $transport), 'orders'))->run(5);

        self::assertSame([
            ['workflow', 5], ['activity', 0], ['query', 0], // the first look is at every kind
            ['workflow', 5],
            ['workflow', 5], ['activity', 0], ['query', 0],
            ['workflow', 5], ['activity', 0], ['query', 0], // the Server reported another kind
            ['workflow', 0],
        ], $polls);
    }

    public function testASecondReadyActivityStartsWithoutAWait(): void
    {
        $polls = [];
        $ready = 2;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$polls, &$ready): array {
            if (preg_match('#/worker/(workflow|activity|query)-tasks/poll$#', $uri, $match) !== 1) {
                return ['outcome' => 'completed', 'recorded' => true];
            }
            $polls[] = [$match[1], $body['timeout_seconds']];
            if ($match[1] !== 'activity' || $ready === 0) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            --$ready;

            return ['poll_status' => 'leased', 'task' => [
                'task_id' => "activity-{$ready}", 'activity_attempt_id' => "attempt-{$ready}", 'attempt_number' => 1,
                'activity_type' => 'orders.pack', 'lease_owner' => $body['worker_id'], 'payload_codec' => 'avro',
            ]];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders');
        $packed = 0;
        $worker->registerActivity('orders.pack', static function (ActivityContext $context) use (&$packed): int {
            return ++$packed;
        });

        self::assertTrue($worker->tick(5));
        self::assertTrue($worker->tick(5));
        self::assertFalse($worker->tick(5));

        self::assertSame(2, $packed);
        self::assertSame([
            ['workflow', 5], ['activity', 0], ['query', 0],
            ['workflow', 0], ['activity', 0], ['query', 0],
            ['workflow', 0], ['activity', 0], ['query', 0],
        ], $polls);
    }

    /** @return iterable<string, array{string}> */
    public static function pollKinds(): iterable
    {
        yield 'workflow' => ['workflow'];
        yield 'activity' => ['activity'];
        yield 'query' => ['query'];
    }

    public function testRegisteredWorkerProcessesActivityAfterCrossKindWake(): void
    {
        $polls = [];
        $completed = false;
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use (&$polls, &$completed): array {
            if (str_ends_with($uri, '/register')) {
                self::assertContains('cross_kind_poll_wake', $body['capabilities']);

                return ['registered' => true];
            }
            if (preg_match('#/worker/(workflow|activity|query)-tasks/poll$#', $uri, $match) === 1) {
                $polls[] = ['kind' => $match[1], 'timeout' => $body['timeout_seconds']];
                if ($match[1] === 'workflow') {
                    return ['task' => null, 'poll_status' => 'task_queue_changed'];
                }
                if ($match[1] === 'activity') {
                    return ['poll_status' => 'leased', 'task' => [
                        'task_id' => 'activity-1', 'activity_attempt_id' => 'attempt-1',
                        'lease_owner' => 'worker-1', 'activity_type' => 'orders.charge', 'payload_codec' => 'avro',
                    ]];
                }

                return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }
            if (str_ends_with($uri, '/activity-tasks/activity-1/complete')) {
                $completed = true;

                return ['completed' => true];
            }
            self::fail("Unexpected request: {$method} {$uri}");
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders', workerId: 'worker-1');
        $worker->registerActivity('orders.charge', static fn (ActivityContext $context): string => 'charged');
        $worker->run(5);

        self::assertTrue($completed);
        self::assertSame(['workflow', 'activity', 'query'], array_column($polls, 'kind'));
        self::assertSame([5, 0, 0], array_column($polls, 'timeout'));
    }

    public function testManagedWorkerCompletesActivityWhileWorkflowWaitsAreFull(): void
    {
        $now = 0.0;
        $worker = null;
        $calls = 0;
        $completions = 0;
        $heartbeats = 0;
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use (&$heartbeats, &$completions): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 1];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                ++$heartbeats;
                return ['acknowledged' => true, 'heartbeat_interval_seconds' => 1];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                throw self::capacityRefusal('workflow');
            }
            if (str_ends_with($uri, '/activity-tasks/poll')) {
                return ['poll_status' => 'leased', 'task' => [
                    'task_id' => 'activity-1', 'activity_attempt_id' => 'attempt-1',
                    'lease_owner' => 'worker-1', 'activity_type' => 'orders.charge', 'payload_codec' => 'avro',
                ]];
            }
            if (str_ends_with($uri, '/activity-tasks/activity-1/complete')) {
                ++$completions;
                self::assertSame('worker-1', $body['lease_owner']);
                self::assertSame('attempt-1', $body['activity_attempt_id']);
                return ['completed' => true];
            }
            if (str_ends_with($uri, '/query-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }
            if ($method === 'DELETE' && str_ends_with($uri, '/registrations/worker-1')) {
                return ['deregistered' => true];
            }
            self::fail("Unexpected request: {$method} {$uri}");
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            workerId: 'worker-1',
            clock: static function () use (&$now): float {
                return $now;
            },
            sleeper: static function (int $microseconds) use (&$now, &$worker): void {
                $now += $microseconds / 1_000_000;
                if ($now >= 20) {
                    $worker->requestShutdown();
                }
            },
        );
        $worker->registerActivity('orders.charge', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;
            return 'charged';
        });
        $worker->run(5);

        self::assertSame(1, $calls);
        self::assertSame(1, $completions);
        self::assertGreaterThanOrEqual(1, $heartbeats);
        self::assertLessThan(2, $now);
    }

    public function testShutdownDuringCapacityBackoffDoesNotPollAnotherKind(): void
    {
        $now = 0.0;
        $worker = null;
        $transport = FakeTransport::forWorker([self::capacityRefusal('workflow')]);
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float {
                return $now;
            },
            sleeper: static function (int $microseconds) use (&$now, &$worker): void {
                $now += $microseconds / 1_000_000;
                $worker->requestShutdown();
            },
        );

        self::assertFalse($worker->tick(5));
        self::assertCount(1, $transport->requests);
        self::assertStringEndsWith('/workflow-tasks/poll', $transport->requests[0]['uri']);
        self::assertGreaterThan(0, $now);
        self::assertLessThan(1, $now);
    }

    private static function capacityRefusal(string $kind): TransportException
    {
        $response = [
            'task' => null, 'poll_status' => 'long_poll_capacity_exhausted',
            'reason' => 'long_poll_capacity_exhausted', 'retryable' => true,
            'retry_after_seconds' => 1, 'task_kind' => $kind.'_task',
        ];

        return TransportException::fromResponse(429, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }
}
