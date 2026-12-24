<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\TestCase;

/** SIGTERM drains running work and starts none (.github#536 worker lifecycle cases). */
final class WorkerShutdownDeliveryTest extends TestCase
{
    protected function setUp(): void
    {
        if (!function_exists('pcntl_signal') || !function_exists('posix_kill') || !function_exists('pcntl_async_signals')) {
            self::markTestSkipped('Requires pcntl and posix.');
        }
    }

    protected function tearDown(): void
    {
        if (function_exists('pcntl_signal')) {
            pcntl_signal(SIGTERM, SIG_DFL);
            pcntl_signal(SIGINT, SIG_DFL);
        }
    }

    public function testAnActivityClaimDeliveredAfterSigtermIsNeverStarted(): void
    {
        // The signal arrives while the activity poll is in flight; its reply then leases attempt 1.
        [$transport, $paths] = $this->transport(signalDuringPoll: true);
        [$worker, $events, $callbacks] = $this->worker($transport);

        $worker->run(0);

        self::assertSame(0, $callbacks->count, 'Drain must not start a callback for a claim delivered after SIGTERM.');
        self::assertNotContains('/api/worker/activity-tasks/activity-1/complete', $paths());
        self::assertNotContains('/api/worker/activity-tasks/activity-1/fail', $paths());
        // The Server settles the unstarted attempt when this deregistration revokes its lease.
        self::assertSame('/api/worker/registrations/worker-1', $paths()[array_key_last($paths())]);
        self::assertSame(1, count(array_filter($paths(), static fn (string $path): bool => str_ends_with($path, '/activity-tasks/poll'))));
        $unstarted = array_values(array_filter($events->list, static fn (array $event): bool => $event[0] === 'worker.shutdown_claim_unstarted'));
        self::assertCount(1, $unstarted);
        self::assertSame(['worker_id' => 'worker-1', 'task_kind' => 'activity', 'task_id' => 'activity-1',
            'activity_attempt_id' => 'attempt-1'], $unstarted[0][1]);
    }

    public function testSigtermDuringARunningCallbackReportsItsResultAndPollsNoMore(): void
    {
        [$transport, $paths] = $this->transport(signalDuringPoll: false);
        [$worker, $events, $callbacks] = $this->worker($transport, signalInCallback: true);

        $worker->run(0);

        self::assertSame(1, $callbacks->count);
        $all = $paths();
        $completed = array_search('/api/worker/activity-tasks/activity-1/complete', $all, true);
        self::assertIsInt($completed, 'The running callback reports its original result.');
        self::assertSame(['/api/worker/registrations/worker-1'], array_slice($all, $completed + 1),
            'Nothing is polled after drain starts.');
        self::assertNotContains('worker.shutdown_claim_unstarted', array_column($events->list, 0));
    }

    /** @return array{FakeTransport, \Closure(): list<string>} */
    private function transport(bool $signalDuringPoll): array
    {
        $activityPolls = 0;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use (&$activityPolls, $signalDuringPoll): ?array {
            $path = (string) parse_url($uri, PHP_URL_PATH);
            if ($path === '/api/worker/register') {
                return ['registered' => true];
            }
            if ($path === '/api/worker/activity-tasks/poll') {
                if (++$activityPolls > 1) {
                    return ['task' => null, 'poll_status' => 'empty'];
                }
                if ($signalDuringPoll) {
                    posix_kill(getmypid(), SIGTERM);
                }

                return ['task' => ['task_id' => 'activity-1', 'activity_attempt_id' => 'attempt-1', 'attempt_number' => 1,
                    'lease_owner' => 'worker-1', 'activity_type' => 'orders.charge', 'payload_codec' => 'avro'],
                    'poll_status' => 'leased'];
            }
            if (str_ends_with($path, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if ($path === '/api/worker/activity-tasks/activity-1/complete') {
                return ['task_id' => 'activity-1', 'activity_attempt_id' => 'attempt-1', 'outcome' => 'completed',
                    'recorded' => true];
            }
            if ($method === 'DELETE' && $path === '/api/worker/registrations/worker-1') {
                return ['worker_id' => 'worker-1', 'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
            }

            throw new \LogicException('Unexpected request '.$method.' '.$path);
        });

        return [$transport, static fn (): array => array_map(static fn (array $request): string =>
            (string) parse_url($request['uri'], PHP_URL_PATH), $transport->requests)];
    }

    /** @return array{Worker, object{list: list<array{string, array<string, mixed>}>}, object{count: int}} */
    private function worker(FakeTransport $transport, bool $signalInCallback = false): array
    {
        $events = new class { public array $list = []; };
        $callbacks = new class { public int $count = 0; };
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            diagnosticListener: static function (string $event, array $context) use ($events): void {
                $events->list[] = [$event, $context];
            });
        $worker->registerActivity('orders.charge', static function (ActivityContext $context) use ($callbacks, $signalInCallback): string {
            ++$callbacks->count;
            if ($signalInCallback) {
                posix_kill(getmypid(), SIGTERM);
            }

            return 'charged';
        });

        return [$worker, $events, $callbacks];
    }
}
