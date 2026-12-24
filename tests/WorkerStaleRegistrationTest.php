<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Metrics\InMemoryMetricsRecorder;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\TestCase;

/**
 * #357: a worker the Server has fenced (409 stale_worker_registration, for
 * example after a pause longer than the registration-freshness window) drops
 * its claims, registers again as a new incarnation and keeps working.
 */
final class WorkerStaleRegistrationTest extends TestCase
{
    private const STOPPED = ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];

    private const EMPTY = ['task' => null, 'poll_status' => 'empty'];

    public function testAFencedActivityClaimIsNeverRetriedAndNewWorkCompletesAfterReregistering(): void
    {
        $registrations = 0;
        $completions = [];
        $activityPolls = 0;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$registrations, &$completions, &$activityPolls): mixed {
            if (str_ends_with($uri, '/api/worker/register')) {
                ++$registrations;

                return ['worker_id' => 'worker-1', 'registered' => true, 'heartbeat_interval_seconds' => 30];
            }
            if (str_ends_with($uri, '/api/worker/heartbeat')) {
                throw self::superseded();
            }
            if (str_ends_with($uri, '/activity-tasks/poll')) {
                ++$activityPolls;

                return match ($activityPolls) {
                    1 => self::activityTask('fenced-task'),
                    2 => self::activityTask('fresh-task'),
                    default => self::STOPPED,
                };
            }
            if (preg_match('#/api/worker/(workflow|query)-tasks/poll$#', $uri) === 1) {
                return $activityPolls >= 2 && $completions !== [] && end($completions) === 'fresh-task' ? self::STOPPED : self::EMPTY;
            }
            if (preg_match('#/activity-tasks/([^/]+)/complete$#', $uri, $match) === 1) {
                $completions[] = $match[1];
                if ($match[1] === 'fenced-task') {
                    return self::stale();
                }

                return ['completed' => true];
            }

            self::fail("Unexpected worker request: {$method} {$uri}");
        });
        $events = [];
        $metrics = new InMemoryMetricsRecorder();
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static fn (): float => 0.0,
            sleeper: static function (): void {},
            diagnosticListener: static function (string $event, array $context) use (&$events): void {
                $events[] = $event;
            },
            metrics: $metrics,
        );
        $worker->registerActivity('greet', static fn (ActivityContext $context): string => 'hello');

        $worker->run(0);

        self::assertSame(2, $registrations);
        self::assertSame(['fenced-task', 'fresh-task'], $completions, 'The fenced claim is reported once and never retried.');
        self::assertContains('worker.reregistered', $events);
        self::assertNotContains('worker.failed', $events);
        self::assertSame(1.0, $metrics->counter('durable_workflow_worker_reregistrations', ['task_queue' => 'queue']));
    }

    public function testAStalePollReregistersInsteadOfStopping(): void
    {
        $transport = FakeTransport::forWorker([
            ['registered' => true, 'heartbeat_interval_seconds' => 30, 'registration_token' => null],
            ['task' => null, 'poll_status' => 'stale_worker_registration', 'reason' => 'stale_worker_registration'],
            self::superseded(),
            ['registered' => true, 'heartbeat_interval_seconds' => 30],
            self::STOPPED,
        ]);
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static fn (): float => 0.0,
        );

        $worker->run(0);

        self::assertSame(
            ['/api/worker/register', '/api/worker/workflow-tasks/poll', '/api/worker/heartbeat', '/api/worker/register', '/api/worker/workflow-tasks/poll'],
            array_map(static fn (array $request): string => (string) parse_url($request['uri'], PHP_URL_PATH), $transport->requests),
        );
    }

    public function testConsecutiveRecoveriesBackOffWithJitterUpToTheCap(): void
    {
        $now = 0.0;
        $recoveries = 0;
        $registeredAt = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, &$recoveries, &$registeredAt): array {
            if (str_ends_with($uri, '/api/worker/register')) {
                $registeredAt[] = $now;

                return ['registered' => true, 'heartbeat_interval_seconds' => 3600];
            }
            if (count($registeredAt) > 10) {
                return self::STOPPED;
            }
            if (str_ends_with($uri, '/api/worker/heartbeat')) {
                throw self::superseded();
            }
            ++$recoveries;

            return ['task' => null, 'poll_status' => 'stale_worker_registration'];
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $microseconds) use (&$now): void { $now += $microseconds / 1_000_000; },
        );

        $worker->run(0);

        $gaps = [];
        for ($index = 1; $index < count($registeredAt); ++$index) {
            $gaps[] = $registeredAt[$index] - $registeredAt[$index - 1];
        }
        self::assertSame(10, $recoveries);
        self::assertEqualsWithDelta(0.0, $gaps[0], 1e-9, 'The first recovery is immediate.');
        foreach ([1 => 1.0, 2 => 2.0, 3 => 4.0, 4 => 8.0, 5 => 16.0, 6 => 32.0, 7 => 60.0, 8 => 60.0, 9 => 60.0] as $index => $base) {
            self::assertGreaterThanOrEqual(0.8 * $base - 0.11, $gaps[$index], "recovery {$index}");
            self::assertLessThanOrEqual($base + 0.11, $gaps[$index], "recovery {$index}");
        }
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('requestsOfAnUnknownWorker')]
    public function testAWorkerThatTheServerNoLongerKnowsRegistersAgain(string $refused, int $status, bool $stopOnStale): void
    {
        $now = 0.0;
        $registrations = 0;
        $events = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, &$registrations, $refused, $status): array {
            $now += 1.0;
            if (str_ends_with($uri, '/api/worker/register')) {
                ++$registrations;

                return ['registered' => true, 'heartbeat_interval_seconds' => 2];
            }
            if ($registrations === 1 && str_ends_with($uri, $refused)) {
                throw new TransportException('Worker not registered.', $status, ['reason' => 'worker_not_registered', 'error' => 'Worker not registered.']);
            }
            if (str_ends_with($uri, '/api/worker/heartbeat')) {
                return ['acknowledged' => true, 'heartbeat_interval_seconds' => 2];
            }

            return $registrations > 1 ? self::STOPPED : self::EMPTY;
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $microseconds) use (&$now): void { $now += $microseconds / 1_000_000; },
            stopOnStaleRegistration: $stopOnStale,
            diagnosticListener: static function (string $event) use (&$events): void { $events[] = $event; },
        );

        $worker->run(0);

        self::assertSame(2, $registrations);
        self::assertSame(1, count(array_keys($events, 'worker.reregistering', true)));
        self::assertNotContains('worker.failed', $events);
    }

    /** @return iterable<string, array{string, int, bool}> */
    public static function requestsOfAnUnknownWorker(): iterable
    {
        yield 'workflow poll' => ['/workflow-tasks/poll', 409, false];
        yield 'activity poll' => ['/activity-tasks/poll', 409, false];
        yield 'heartbeat' => ['/api/worker/heartbeat', 404, false];
        yield 'nobody else holds the ID, so the stop option does not apply' => ['/workflow-tasks/poll', 409, true];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('registrationRefusals')]
    public function testAWorkflowTaskOfAnUnknownWorkerIsDroppedWithOneLine(string $route, string $reason): void
    {
        $registrations = 0;
        $requests = [];
        $lines = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$registrations, &$requests, $route, $reason): array {
            $requests[] = $path = (string) parse_url($uri, PHP_URL_PATH);
            if (str_ends_with($path, '/register')) {
                ++$registrations;

                return ['registered' => true, 'heartbeat_interval_seconds' => 3600];
            }
            if (str_ends_with($path, '/workflow-tasks/poll') && $registrations === 1 && !in_array("/api/worker/workflow-tasks/task-1/{$route}", $requests, true)) {
                return ['poll_status' => 'leased', 'task' => ['task_id' => 'task-1', 'workflow_id' => 'order-1', 'run_id' => 'run-1',
                    'workflow_type' => 'order', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'payload_codec' => 'avro',
                    'history_events' => [], 'next_history_page_token' => $route === 'history' ? 'more' : null]];
            }
            if (str_ends_with($path, "/workflow-tasks/task-1/{$route}")) {
                throw new TransportException('Worker not registered.', 409, ['reason' => $reason, 'error' => 'Worker not registered.']);
            }
            if ($path === '/api/worker/heartbeat') {
                throw self::superseded();
            }
            if (str_ends_with($path, '/task-1/heartbeat')) {
                return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
            }

            return $registrations > 1 ? self::STOPPED : self::EMPTY;
        });
        $console = new \DurableWorkflow\ConsoleLogger(static function (string $line) use (&$lines): void { $lines[] = $line; });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            clock: static fn (): float => 0.0, logger: $console);
        $worker->registerWorkflow('order', static fn (\DurableWorkflow\Worker\WorkflowContext $context): string => 'done');

        $worker->run(0);

        self::assertSame(2, $registrations);
        $aboutTheTask = array_values(preg_grep('#/task-1/#', $requests) ?: []);
        self::assertSame("/api/worker/workflow-tasks/task-1/{$route}", end($aboutTheTask), 'Nothing more is sent about the task.');
        self::assertCount(1, preg_grep('/WARNING|ERROR/', array_filter($lines, static fn (string $line): bool => !str_contains($line, 'stopped_by_server'))) ?: [],
            implode("\n", $lines));
    }

    /** @return iterable<string, array{string, string}> */
    public static function registrationRefusals(): iterable
    {
        foreach (['heartbeat', 'history', 'complete'] as $route) {
            yield "{$route} without a record of the worker" => [$route, 'worker_not_registered'];
            yield "{$route} of an older registration" => [$route, 'stale_worker_registration'];
        }
    }

    public function testAQueryPollAloneDoesNotDecideThatTheRegistrationIsStale(): void
    {
        foreach ([[self::STOPPED, 1], [['task' => null, 'poll_status' => 'stale_worker_registration'], 2]] as [$next, $expected]) {
            $registrations = 0;
            $queryPolled = false;
            $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$registrations, &$queryPolled, $next): array {
                if (str_ends_with($uri, '/api/worker/register')) {
                    ++$registrations;

                    return ['registered' => true, 'heartbeat_interval_seconds' => 3600];
                }
                if (str_ends_with($uri, '/api/worker/heartbeat')) {
                    throw self::superseded();
                }
                if (str_ends_with($uri, '/query-tasks/poll')) {
                    $queryPolled = true;

                    return ['task' => null, 'poll_status' => 'stale_worker_registration'];
                }

                return $registrations > 1 ? self::STOPPED : ($queryPolled ? $next : self::EMPTY);
            });
            (new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
                clock: static fn (): float => 0.0))->run(0);

            self::assertTrue($queryPolled);
            self::assertSame($expected, $registrations);
        }
    }

    public function testAStaleAnswerToEveryQueryPollCausesNoTightLoop(): void
    {
        $now = 0.0;
        $polls = ['workflow' => 0, 'query' => 0];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers = [], ?array $body = null) use (&$now, &$polls): array {
            if (str_ends_with($uri, '/api/worker/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 3600];
            }
            if (str_ends_with($uri, '/query-tasks/poll')) {
                ++$polls['query'];

                return ['task' => null, 'poll_status' => 'stale_worker_registration'];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                ++$polls['workflow'];
                $now += (int) ($body['timeout_seconds'] ?? 0);

                return $now >= 60 ? self::STOPPED : self::EMPTY;
            }

            return self::EMPTY;
        });
        (new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; }))->run(5);

        self::assertGreaterThan(0, $polls['query']);
        self::assertLessThanOrEqual(12, $polls['query'], 'The worker waits in a workflow poll between two query polls.');
    }

    public function testAHealthyHeartbeatIntervalResetsTheBackoff(): void
    {
        $now = 0.0;
        $registeredAt = [];
        $staleAt = [];
        $polls = 0;
        $stale = false;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$now, &$registeredAt, &$staleAt, &$polls, &$stale): array {
            if (str_ends_with($uri, '/api/worker/register')) {
                $registeredAt[] = $now;
                $stale = false;

                return ['registered' => true, 'heartbeat_interval_seconds' => 10];
            }
            if (str_ends_with($uri, '/api/worker/heartbeat')) {
                if ($stale) {
                    throw self::superseded();
                }

                return ['acknowledged' => true, 'heartbeat_interval_seconds' => 10];
            }
            ++$polls;
            // Two consecutive stale answers, then healthy polling for longer than one heartbeat interval, then stale again.
            if ($polls <= 2 || $polls === 40) {
                $staleAt[] = $now;
                $stale = true;

                return ['task' => null, 'poll_status' => 'stale_worker_registration'];
            }
            if ($polls > 40) {
                return self::STOPPED;
            }
            $now += 1.0;

            return self::EMPTY;
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $microseconds) use (&$now): void { $now += $microseconds / 1_000_000; },
        );

        $worker->run(0);

        self::assertCount(4, $registeredAt);
        self::assertCount(3, $staleAt);
        self::assertEqualsWithDelta(0.0, $registeredAt[1] - $staleAt[0], 1e-9, 'The first recovery is immediate.');
        self::assertGreaterThanOrEqual(0.8, $registeredAt[2] - $staleAt[1], 'A consecutive recovery backs off.');
        self::assertEqualsWithDelta(0.0, $registeredAt[3] - $staleAt[2], 1e-9, 'After a healthy interval the next recovery is immediate again.');
    }

    /** Two processes that register again would take the ID from each other for good. */
    #[\PHPUnit\Framework\Attributes\DataProvider('answersToAReplacedWorker')]
    public function testAWorkerWhoseIdAnotherProcessRegisteredStopsAndSaysSo(string $route, ?string $reason): void
    {
        $requests = [];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$requests, $route, $reason): array {
            $requests[] = $path = (string) parse_url($uri, PHP_URL_PATH);
            if (str_ends_with($path, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 30];
            }
            if ($reason !== null && str_ends_with($path, $route)) {
                throw TransportException::fromResponse(409, ['reason' => $reason], '');
            }
            if ($path === '/api/worker/heartbeat') {
                throw TransportException::fromResponse(409, ['reason' => 'lease_credential_mismatch'], '');
            }
            if (str_ends_with($path, '/activity-tasks/poll')) {
                return self::activityTask('task-1');
            }

            return $reason === null ? ['task' => null, 'poll_status' => 'stale_worker_registration'] : self::EMPTY;
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            clock: static fn (): float => 0.0);
        $worker->registerActivity('greet', static fn (ActivityContext $context): string => 'hello');

        try {
            $worker->run(0);
            self::fail('The worker has to stop.');
        } catch (\RuntimeException $stopped) {
            self::assertStringStartsWith('Another process has registered the worker ID "worker-1", so this worker stops.', $stopped->getMessage());
        }
        self::assertCount(1, preg_grep('#/register$#', $requests) ?: []);
        self::assertSame([], preg_grep('#/registrations/#', $requests), 'The registration belongs to the other process.');
        self::assertStringEndsWith($reason === 'lease_credential_mismatch' ? $route : '/api/worker/heartbeat', (string) end($requests));
    }

    /** @return iterable<string, array{string, string|null}> */
    public static function answersToAReplacedWorker(): iterable
    {
        yield 'a stale poll' => ['', null];
        yield 'a stale report' => ['/task-1/complete', 'stale_worker_registration'];
        yield 'a refused report' => ['/task-1/complete', 'lease_credential_mismatch'];
    }

    public function testAWorkerWhoseRegistrationIsStillCurrentGoesOn(): void
    {
        $transport = FakeTransport::forWorker([
            ['registered' => true, 'heartbeat_interval_seconds' => 30],
            ['task' => null, 'poll_status' => 'stale_worker_registration'],
            TransportException::fromResponse(503, null, ''),
            ['acknowledged' => true],
            self::STOPPED,
        ]);
        (new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            clock: $this->clock(...), sleeper: $this->sleep(...)))->run(0);

        self::assertCount(5, $transport->requests);
    }

    /** With a rolling restart that keeps the ID, the old process is stopped after the new one has registered. */
    public function testStoppingAWorkerWhoseRegistrationIsGoneIsNoFailure(): void
    {
        $worker = null;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$worker): array {
            if (str_ends_with($uri, '/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 30, 'registration_token' => str_repeat('a', 32)];
            }
            if (str_ends_with($uri, '/deregister')) {
                throw TransportException::fromResponse(409, ['reason' => 'worker_registration_lost_authority'], '');
            }
            $worker->requestShutdown();

            return self::EMPTY;
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1');
        $worker->run(0);

        self::assertStringEndsWith('/deregister', $transport->requests[array_key_last($transport->requests)]['uri']);
    }

    public function testProcessesForkedFromOneWorkerHaveTheirOwnIds(): void
    {
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('Forking needs pcntl.');
        }
        $file = tempnam(sys_get_temp_dir(), 'dw-ids-');
        self::assertIsString($file);
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use ($file): array {
            if (str_ends_with($uri, '/register')) {
                file_put_contents($file, $body['worker_id']."\n", FILE_APPEND);

                return ['registered' => true, 'heartbeat_interval_seconds' => 30];
            }

            return self::STOPPED;
        });
        foreach ([null, 'chosen'] as $id) {
            $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: $id);
            $pid = pcntl_fork();
            $worker->run(0);
            if ($pid === 0) {
                posix_kill((int) getmypid(), SIGKILL);
            }
            pcntl_waitpid($pid, $status);
        }
        $ids = file($file, FILE_IGNORE_NEW_LINES) ?: [];
        unlink($file);
        self::assertCount(4, $ids);
        self::assertCount(3, array_unique($ids), 'The SDK makes up an ID for each process, and keeps the one that the application chose.');
    }

    private float $now = 0.0;

    private function clock(): float
    {
        return $this->now;
    }

    private function sleep(int $microseconds): void
    {
        $this->now += $microseconds / 1_000_000;
    }

    public function testStopOnStaleRegistrationKeepsThePreviousStopBehavior(): void
    {
        $transport = FakeTransport::forWorker([
            ['registered' => true, 'heartbeat_interval_seconds' => 30],
            ['task' => null, 'poll_status' => 'stale_worker_registration'],
        ]);
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static fn (): float => 0.0,
            stopOnStaleRegistration: true,
        );

        $worker->run(0);

        self::assertCount(2, $transport->requests);
    }

    public function testStopOnStaleRegistrationStillFailsOnAFencedCompletion(): void
    {
        $transport = FakeTransport::forWorker([
            ['registered' => true, 'heartbeat_interval_seconds' => 30],
            self::EMPTY,
            self::activityTask('fenced-task'),
            self::stale(),
        ]);
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            clock: static fn (): float => 0.0,
            stopOnStaleRegistration: true,
        );
        $worker->registerActivity('greet', static fn (ActivityContext $context): string => 'hello');

        try {
            $worker->run(0);
            self::fail('The fenced completion must still fail the opted-out worker.');
        } catch (ServerException $exception) {
            self::assertSame('stale_worker_registration', $exception->reason);
        }
    }

    public function testPublicTickNeverReregisters(): void
    {
        $transport = FakeTransport::forWorker([
            ['task' => null, 'poll_status' => 'stale_worker_registration'],
        ]);
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1');

        self::assertFalse($worker->tick(0));
        self::assertFalse($worker->tick(0));
        self::assertCount(1, $transport->requests);
    }

    /** @return array<string, mixed> */
    private static function activityTask(string $taskId): array
    {
        return [
            'poll_status' => 'leased',
            'task' => [
                'task_id' => $taskId,
                'activity_attempt_id' => "{$taskId}-attempt",
                'lease_owner' => 'worker-1',
                'activity_type' => 'greet',
                'payload_codec' => 'avro',
            ],
        ];
    }

    private static function superseded(): TransportException
    {
        return TransportException::fromResponse(409, ['reason' => 'worker_registration_superseded'], '');
    }

    private static function stale(): TransportException
    {
        $body = ['reason' => 'stale_worker_registration', 'message' => 'The worker registration is stale.'];

        return TransportException::fromResponse(409, $body, json_encode($body, JSON_THROW_ON_ERROR));
    }
}
