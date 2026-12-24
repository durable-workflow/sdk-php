<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class WorkerConnectionRecoveryTest extends TestCase
{
    #[DataProvider('pollKinds')]
    public function testEveryPollRecoversWithoutRepeatingEarlierPolls(int $position): void
    {
        $empty = ['task' => null, 'poll_status' => 'empty'];
        $responses = [$empty, $empty, $empty];
        array_splice($responses, $position, 0, [self::disconnected(), self::disconnected()]);
        $transport = FakeTransport::forWorker($responses);
        $now = 0.0;
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void { $now += $us / 1_000_000; },
        );

        self::assertFalse($worker->tick(0));
        self::assertCount(5, $transport->requests);
        self::assertSame($transport->requests[$position], $transport->requests[$position + 1]);
        self::assertSame($transport->requests[$position], $transport->requests[$position + 2]);
        self::assertEqualsWithDelta(0.1, $now, 0.00001);
    }

    /** @return iterable<string, array{int}> */
    public static function pollKinds(): iterable
    {
        yield 'workflow' => [0];
        yield 'activity' => [1];
        yield 'query' => [2];
    }

    public function testHeartbeatOutageDuringPollBackoffRecoversWithoutRecursiveWaiting(): void
    {
        $now = 0.0;
        $heartbeats = [];
        $retries = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, &$heartbeats): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 1];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                $heartbeats[] = $now;
                if (count($heartbeats) < 4) {
                    throw self::disconnected();
                }

                return ['acknowledged' => true];
            }
            if (count($heartbeats) < 5) {
                throw self::disconnected();
            }

            return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void {
                $now += $us / 1_000_000;
                self::assertLessThan(15, $now, 'Recovery must not hang.');
            },
            transientPollRetryObserver: static function (string $phase, int $attempt, float $delay) use (&$retries): void {
                if ($phase === 'heartbeat') {
                    $retries[] = [$attempt, $delay];
                }
            },
        );

        $worker->run(0);

        self::assertSame([[1, 0.1], [2, 0.2], [3, 0.4]], $retries);
        foreach ([1.0, 1.1, 1.3, 1.7, 2.7] as $index => $expected) {
            self::assertEqualsWithDelta($expected, $heartbeats[$index], 0.00001);
        }
        self::assertSame(1, count(array_filter($transport->requests, static fn (array $r): bool => str_ends_with($r['uri'], '/register'))));
    }

    public function testPollRecoveryDoesNotOutrunAStaleHeartbeatRetry(): void
    {
        $now = 0.0;
        $lastServerHeartbeat = 0.0;
        $firstPoll = true;
        $recovered = false;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (
            &$now, &$lastServerHeartbeat, &$firstPoll, &$recovered,
        ): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 10];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                if ($now < 40.0) {
                    throw self::disconnected();
                }
                $lastServerHeartbeat = $now;

                return ['acknowledged' => true];
            }
            if ($firstPoll) {
                $firstPoll = false;
                $now = 30.0;
            }
            // Poll and heartbeat requests have independent transport timing.
            $now += 2.0;
            if ($now < 40.0) {
                throw self::disconnected();
            }
            if ($now - $lastServerHeartbeat >= 30.0) {
                return ['task' => null, 'poll_status' => 'stale_worker_registration'];
            }
            $recovered = true;

            return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void {
                $now += $us / 1_000_000;
                self::assertLessThan(60, $now, 'Recovery must remain bounded.');
            },
        );

        $worker->run(0);

        self::assertTrue($recovered, 'Polling must not permanently stop before the pending heartbeat recovers.');
        self::assertSame(1, count(array_filter($transport->requests, static fn (array $r): bool => str_ends_with($r['uri'], '/register'))));
        $polls = array_values(array_filter($transport->requests, static fn (array $r): bool => str_ends_with($r['uri'], '/poll')));
        self::assertGreaterThan(1, count($polls));
        self::assertCount(1, array_unique(array_map(static fn (array $r): mixed => $r['body']['poll_request_id'], $polls)));
    }

    public function testShutdownDuringHeartbeatRecoveryDoesNotAcquireAnotherTask(): void
    {
        $now = 0.0;
        $worker = null;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 10];
            }
            if ($method === 'DELETE') {
                return ['deregistered' => true];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                throw self::disconnected();
            }
            self::assertStringEndsWith('/workflow-tasks/poll', $uri);
            $now = 10.0;

            return ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now, &$worker): void {
                $now += $us / 1_000_000;
                $worker?->requestShutdown();
            },
        );

        $worker->run(0);

        self::assertCount(4, $transport->requests);
        self::assertSame('DELETE', $transport->requests[3]['method']);
    }

    /** The Server gave this worker's task away while it was silent, for example because its machine was asleep. */
    #[TestWith([false, 2])]
    #[TestWith([true, 1])]
    public function testASupersededWorkerRegistersAgain(bool $stops, int $expectedRegistrations): void
    {
        $now = 0.0;
        $registrations = 0;
        $worker = null;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, &$registrations, &$worker): array {
            if (str_ends_with($uri, '/register')) {
                ++$registrations;

                return ['registered' => true, 'heartbeat_interval_seconds' => 10];
            }
            if ($method === 'DELETE') {
                return ['deregistered' => true];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                throw TransportException::fromResponse(409, ['reason' => 'worker_registration_superseded'], '');
            }
            self::assertStringEndsWith('/workflow-tasks/poll', $uri);
            if ($registrations === 2) {
                $worker->requestShutdown();
            }
            $now += 10.0;

            return ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            stopOnStaleRegistration: $stops,
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void { $now += $us / 1_000_000; },
        );

        try {
            $worker->run(0);
            self::assertFalse($stops);
        } catch (ServerException $exception) {
            self::assertTrue($stops);
            self::assertSame('worker_registration_superseded', $exception->reason);
        }
        self::assertSame($expectedRegistrations, $registrations);
    }

    public function testPendingHeartbeatDoesNotDelayAnAlreadyAcquiredActivity(): void
    {
        $now = 0.0;
        $calls = 0;
        $heartbeatCount = 0;
        $completed = false;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (
            &$now, &$heartbeatCount, &$completed,
        ): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 10];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                if (++$heartbeatCount === 1) {
                    throw self::disconnected();
                }

                return ['acknowledged' => true];
            }
            if (str_ends_with($uri, '/activity-tasks/poll')) {
                $now = 10.0;

                return ['task' => [
                    'task_id' => 'activity-1',
                    'activity_attempt_id' => 'attempt-1',
                    'lease_owner' => 'worker-1',
                    'activity_type' => 'greet',
                    'payload_codec' => 'avro',
                ]];
            }
            if (str_ends_with($uri, '/activity-tasks/activity-1/complete')) {
                $completed = true;

                return ['completed' => true];
            }

            return $completed
                ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                : ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now, &$calls, &$completed): void {
                self::assertSame(1, $calls, 'Retry waiting must follow execution of the acquired activity.');
                self::assertTrue($completed);
                $now += $us / 1_000_000;
            },
        );
        $worker->registerActivity('greet', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;

            return 'hello';
        });

        $worker->run(0);

        self::assertSame(1, $calls);
        self::assertTrue($completed);
    }

    public function testShutdownInterruptsAnOutageWithoutAnotherPollOrHeartbeat(): void
    {
        $now = 0.0;
        $worker = null;
        $transport = FakeTransport::forWorker([
            ['registered' => true, 'heartbeat_interval_seconds' => 1],
            self::disconnected(),
            self::disconnected(),
            ['deregistered' => true],
        ]);
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now, &$worker): void {
                $now += $us / 1_000_000;
                $worker?->requestShutdown();
            },
        );

        $worker->run(0);

        self::assertCount(4, $transport->requests);
        self::assertSame('DELETE', $transport->requests[3]['method']);
        self::assertEqualsWithDelta(0.1, $now, 0.00001);
    }

    #[DataProvider('terminalFailures')]
    public function testHeartbeatErrorsOtherThanClassifiedConnectionLossRemainFatal(TransportException $failure): void
    {
        $now = 0.0;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, $failure): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 1];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                throw $failure;
            }
            ++$now;

            return ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (): void { self::fail('A terminal heartbeat must not retry.'); },
            refusedTokenTimeout: 0.0,
        );

        try {
            $worker->run(0);
            self::fail('The worker must surface the terminal error.');
        } catch (ServerException $exception) {
            self::assertSame($failure, $exception->getPrevious());
        }
    }

    /** @return iterable<string, array{TransportException}> */
    public static function terminalFailures(): iterable
    {
        yield 'opaque network error' => [new TransportException('Connection error without classification.')];
        yield 'malformed JSON' => [new TransportException('Invalid JSON.')];
        foreach ([401, 403, 409, 503] as $status) {
            yield "HTTP {$status}" => [TransportException::fromResponse($status, ['reason' => 'refused'], '')];
        }
    }

    /**
     * Registration is idempotent: Server 3.17.0 accepts the same worker ID
     * registering again (both answers `registered: true`), so a registration
     * whose reply was lost is repeated with its original identity (#448).
     */
    public function testRegistrationAfterALostConnectionIsRepeatedWithItsIdentity(): void
    {
        $transport = FakeTransport::forWorker([
            self::disconnected(),
            ['registered' => true],
            ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'],
        ]);
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders',
            sleeper: static function (int $microseconds): void {});

        $worker->run(0);

        self::assertStringEndsWith('/api/worker/register', $transport->requests[0]['uri']);
        self::assertStringEndsWith('/api/worker/register', $transport->requests[1]['uri']);
        self::assertSame($transport->requests[0]['body'], $transport->requests[1]['body']);
    }

    public function testAnActivityCompletionConnectionFailureDoesNotRepeatTheHandler(): void
    {
        $transport = FakeTransport::forWorker([
            ['task' => null, 'poll_status' => 'empty'],
            ['task' => [
                'task_id' => 'activity-1',
                'activity_attempt_id' => 'attempt-1',
                'lease_owner' => 'worker-1',
                'activity_type' => 'greet',
                'payload_codec' => 'avro',
            ]],
            self::disconnected(),
            ['recorded' => true, 'outcome' => 'completed'],
            ['task' => null, 'poll_status' => 'empty'],
        ]);
        $calls = 0;
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders', workerId: 'worker-1');
        $worker->registerActivity('greet', static function (ActivityContext $context) use (&$calls): string {
            ++$calls;

            return 'hello';
        });

        self::assertTrue($worker->tick(0));
        self::assertSame(1, $calls);
        self::assertCount(5, $transport->requests);
        self::assertSame($transport->requests[2], $transport->requests[3]);
        self::assertStringEndsWith('/activity-tasks/activity-1/complete', $transport->requests[2]['uri']);
    }

    public function testHeartbeatBackoffCapsAndResetsAfterRecovery(): void
    {
        $now = 0.0;
        $heartbeats = 0;
        $delays = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, &$heartbeats): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 1];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                ++$heartbeats;
                if ($heartbeats !== 10 && $heartbeats !== 12) {
                    throw self::disconnected();
                }

                return ['acknowledged' => true];
            }
            $now += 1.0;

            return $heartbeats >= 12
                ? ['task' => null, 'poll_status' => 'stopped']
                : ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'orders',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $us) use (&$now): void { $now += $us / 1_000_000; },
            transientPollRetryObserver: static function (string $phase, int $attempt, float $delay) use (&$delays): void {
                self::assertSame('heartbeat', $phase);
                $delays[] = $delay;
            },
        );

        $worker->run(0);

        self::assertSame([0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 5.0, 5.0, 5.0, 0.1], $delays);
    }

    public function testUnclassifiedPollFailureIsNotEvenRetriedByTheClient(): void
    {
        $failure = new TransportException('Invalid JSON.');
        $transport = FakeTransport::forWorker([$failure]);
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'orders');

        try {
            $worker->tick(0);
            self::fail('Unclassified failures must be surfaced immediately.');
        } catch (ServerException $exception) {
            self::assertSame($failure, $exception->getPrevious());
        }
        self::assertCount(1, $transport->requests);
    }

    private static function disconnected(): TransportException
    {
        return new TransportException('Connection refused.', transientConnectionFailure: true);
    }
}
