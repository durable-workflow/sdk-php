<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\ConsoleLogger;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\RefusedTokens;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** How long a worker goes on when the Server refuses its token (durable-workflow/.github#911). */
final class WorkerRefusedTokenTest extends TestCase
{
    private const TOKEN = 'secret-worker-token';

    private float $now = 1_000.0;
    /** @var list<array{string, array<string, mixed>}> */
    private array $events = [];
    /** @var array<string, int> answered requests by path */
    private array $answered = [];
    /** @var (\Closure(string): (int|null))|null gives the refusal status for a path */
    private ?\Closure $refuse = null;
    private float $end = INF;

    #[DataProvider('statuses')]
    public function testAStartingWorkerStopsAtOnce(int $status): void
    {
        $this->refuse = static fn (string $path): int => $status;
        try {
            $this->worker()->run(0);
            self::fail('The worker must stop.');
        } catch (ServerException $error) {
            self::assertSame($status, $error->status);
        }
        self::assertSame(1_000.5, $this->now, 'Nothing was repeated: one request takes half a second.');
        self::assertNotContains('worker.token_refused', array_column($this->events, 0));
    }

    /** @return iterable<string, array{int}> */
    public static function statuses(): iterable
    {
        yield '401' => [401];
        yield '403' => [403];
    }

    public function testAShortRefusalDoesNotStopTheWorker(): void
    {
        $this->refuse = fn (string $path): ?int => $path !== '/register' && $this->now >= 1_010 && $this->now < 1_200 ? 401 : null;
        $this->end = 1_600;
        $this->worker()->run(0);

        $refused = $this->refusals();
        self::assertGreaterThan(20, count($refused));
        self::assertSame(401, $refused[0]['status']);
        self::assertLessThanOrEqual(4.0, max(array_column($refused, 'delay_seconds')));
        self::assertStringNotContainsString(self::TOKEN, json_encode($this->events, JSON_THROW_ON_ERROR | JSON_PARTIAL_OUTPUT_ON_ERROR));
        self::assertContains('worker.stopped', array_column($this->events, 0));
    }

    /** @return iterable<string, array{string, string}> */
    public static function kinds(): iterable
    {
        yield 'activity polls' => ['/activity-tasks/poll', 'activity poll'];
        yield 'workflow polls' => ['/workflow-tasks/poll', 'workflow poll'];
        yield 'heartbeats' => ['/heartbeat', 'worker heartbeat'];
    }

    #[DataProvider('kinds')]
    public function testOneKindRefusedForTheWholeTimeStopsTheWorker(string $refusedPath, string $kind): void
    {
        $this->refuse = static fn (string $path): ?int => $path === $refusedPath ? 403 : null;
        $this->end = 3_000;
        try {
            $this->worker()->run(0);
            self::fail('The worker must stop.');
        } catch (ServerException $error) {
            self::assertSame([403, 'token_refused'], [$error->status, $error->reason]);
            self::assertStringContainsString("The Server has refused the {$kind} of this worker for 5 minutes (HTTP 403).", $error->getMessage());
        }
        self::assertGreaterThanOrEqual(1_300.0, $this->now);
        self::assertLessThan(1_400.0, $this->now);
        self::assertContains('worker.fatal_failure', array_column($this->events, 0));
        self::assertSame([$kind], array_values(array_unique(array_column($this->refusals(), 'request'))));
        // Other kinds were answered all the time and didn't start the time again.
        self::assertGreaterThan(5, array_sum($this->answered));
    }

    public function testASuccessOfTheSameKindStartsTheTimeAgain(): void
    {
        $this->refuse = fn (string $path): ?int => $path === '/activity-tasks/poll' && fmod($this->now, 250.0) > 20 ? 401 : null;
        $this->end = 2_400;
        $this->worker()->run(0);
        self::assertGreaterThan(100, count($this->refusals()));
    }

    public function testZeroStopsAtTheFirstRefusal(): void
    {
        $this->refuse = fn (string $path): ?int => $path !== '/register' && $this->now >= 1_010 ? 401 : null;
        $this->end = 3_000;
        try {
            $this->worker(0.0)->run(0);
            self::fail('The worker must stop.');
        } catch (ServerException $error) {
            self::assertSame(401, $error->status);
        }
        self::assertLessThan(1_050.0, $this->now);
        self::assertSame([], $this->refusals());
    }

    public function testANegativeTimeIsRefused(): void
    {
        $this->expectExceptionMessage('refusedTokenTimeout must be zero or more seconds.');
        $this->worker(-1.0);
    }

    public function testOnlyAnAnswerOfTheSameKindEndsARefusal(): void
    {
        $refused = new RefusedTokens(30);
        $refused->answered('POST', '/worker/activity-tasks/poll', 401, 0.0);
        $refused->answered('POST', '/worker/workflow-tasks/poll', 200, 10.0);
        $refused->answered('POST', '/worker/activity-tasks/poll', 503, 20.0);
        $refused->answered('POST', '/worker/activity-tasks/poll', 0, 25.0);
        self::assertNull($refused->expired(29.0));
        self::assertSame('The Server has refused the activity poll of this worker for 30 seconds (HTTP 401). Check the worker\'s token and its role.',
            $refused->expired(30.0)?->getMessage());
        $refused->answered('POST', '/worker/activity-tasks/poll', 409, 31.0);
        self::assertNull($refused->expired(100.0));

        // A completion and a failure report are the same kind, whatever the task.
        $refused->answered('POST', '/worker/activity-tasks/one/fail', 403, 0.0);
        $refused->answered('POST', '/worker/activity-tasks/two/complete', 200, 5.0);
        self::assertNull($refused->expired(100.0));
    }

    public function testTheConsoleSaysItInOneLineAndNotEverySecond(): void
    {
        $lines = [];
        $logger = new ConsoleLogger(static function (string $line) use (&$lines): void { $lines[] = $line; });
        $context = ['message' => 'The Server refused the activity poll of this worker (HTTP 401).'];
        $logger->error('worker.token_refused', $context);
        $logger->error('worker.token_refused', $context);
        self::assertCount(1, $lines);
        self::assertStringEndsWith(' ERROR The Server refused the activity poll of this worker (HTTP 401).', $lines[0]);
    }

    /** @return list<array<string, mixed>> */
    private function refusals(): array
    {
        return array_column(array_filter($this->events, static fn (array $event): bool => $event[0] === 'worker.token_refused'), 1);
    }

    private function worker(float $timeout = 300.0): Worker
    {
        $worker = null;
        $transport = FakeTransport::forWorker(handler: function (string $method, string $uri) use (&$worker): array {
            $path = substr($uri, strlen('https://server.example/api/worker'));
            $this->now += 0.5;
            if ($this->now >= $this->end) {
                $worker?->requestShutdown();
            }
            $status = $this->now >= $this->end ? null : ($this->refuse)($path);
            if ($status !== null) {
                $body = ['message' => 'Refused.', 'reason' => $status === 401 ? 'unauthorized' : 'forbidden'];
                throw TransportException::fromResponse($status, $body, json_encode($body, JSON_THROW_ON_ERROR));
            }
            $this->answered[$path] = ($this->answered[$path] ?? 0) + 1;
            if ($path === '/register') {
                return ['registered' => true, 'worker_id' => 'worker-1', 'namespace' => 'default', 'task_queue' => 'orders',
                    'heartbeat_interval_seconds' => 10];
            }

            return str_ends_with($path, '/poll') ? ['task' => null, 'poll_status' => 'empty'] : ['ok' => true, 'worker_id' => 'worker-1'];
        });
        $worker = new Worker(new Client('https://server.example', token: self::TOKEN, transport: $transport), 'orders', workerId: 'worker-1',
            clock: fn (): float => $this->now,
            sleeper: function (int $microseconds): void { $this->now += $microseconds / 1_000_000; },
            diagnosticListener: function (string $event, array $context): void { $this->events[] = [$event, $context]; },
            refusedTokenTimeout: $timeout);
        $worker->registerWorkflow('greet', static fn (WorkflowContext $context): string => 'hello');
        $worker->registerActivity('charge', static fn (ActivityContext $context): string => 'charged');

        return $worker;
    }
}
