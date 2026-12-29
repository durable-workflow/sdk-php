<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A cancelled run waits for a step with `wait_cancellation_completed` until it has stopped, and cleans up in time also if nobody ever
 * says that it has (durable-workflow/server#2095, sdk-php#804).
 */
final class StoppingStepTest extends TestCase
{
    /** What the activity does when it's asked to stop, and the evidence for its end in history. */
    private const STEPS = [
        'returns' => ['activity_worker', 'activity_result'],
        'throws' => ['activity_worker', 'activity_result'],
        'heartbeats' => ['activity_worker', 'activity_result'],
        'goes on' => ['lease_expired', 'wait_limit'],
        'worker killed' => ['lease_expired', 'wait_limit'],
        'heartbeat missed' => ['heartbeat_timeout'],
        'child goes on' => [],
    ];

    private Client $client;
    private string $queue;
    private int $cleanupSeconds = 0;
    /** @var array<string, int> */
    private array $workers = [];

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->queue = 'stopping-'.bin2hex(random_bytes(6));
    }

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    /**
     * While an activity takes its time to stop, a worker asks for up to 5 seconds and does nothing else. So with a single worker the runs
     * wait for each other: their cleanups come later, and none is lost (sdk-php#935).
     *
     * @return iterable<string, array{int, int}>
     */
    public static function workers(): iterable
    {
        yield 'four workers' => [4, 40];
        yield 'a single worker' => [1, 120];
    }

    #[DataProvider('workers')]
    public function testTheCleanupRunsWhateverTheStepDoes(int $workers, int $cleanupSeconds): void
    {
        $this->cleanupSeconds = $cleanupSeconds;
        for ($worker = 0; $worker < $workers; ++$worker) {
            $this->startWorker($this->queue, "{$this->queue} {$worker}");
        }
        $runs = [];
        foreach (['run', 'scope'] as $place) {
            foreach (array_keys(self::STEPS) as $step) {
                $id = "{$this->queue}-{$place}-".str_replace(' ', '-', $step);
                $runs[$id] = [$place, $step];
                if ($step !== 'child goes on') {
                    $this->startWorker($id);
                }
                $this->client->startWorkflow('stopping', $id, $this->queue, [$place, $step]);
            }
        }
        foreach ($runs as $id => [$place, $step]) {
            $this->until(fn (): bool => array_intersect(['ActivityStarted', 'ChildRunStarted'], array_column($this->history($id), 'event_type')) !== [], $id);
        }
        foreach ($runs as $id => [$place, $step]) {
            if (in_array($step, ['worker killed', 'heartbeat missed'], true)) {
                posix_kill($this->workers[$id], SIGKILL);
            }
            $this->client->cancelWorkflow($id, 'test', cleanupTimeoutSeconds: $this->cleanupSeconds);
        }

        $wrong = [];
        foreach ($runs as $id => [$place, $step]) {
            $this->until(fn (): bool => $this->client->describeWorkflow($id)->status === 'cancelled', $id);
            $events = $this->history($id);
            $types = array_column($events, 'event_type');
            $close = end($events)['payload'];
            $evidence = array_values(array_filter(array_map(static fn (array $event): ?string => $event['payload']['evidence_source'] ?? null, $events)));
            $found = [
                'cleanups' => count(array_filter($events, static fn (array $event): bool => $event['event_type'] === 'ActivityCompleted'
                    && ($event['payload']['activity_type'] ?? $event['payload']['activity']['type'] ?? null) === 'cleanup')),
                'outcome' => $close['cancellation_cleanup']['outcome'] ?? null,
                // Nobody waits for an attempt that was over before a worker delivered: its retry never starts.
                'evidence' => self::STEPS[$step] === [] || in_array('ActivityRetryScheduled', $types, true) ? $evidence === [] : array_diff($evidence, self::STEPS[$step]) === [] && $evidence !== [],
                'child' => in_array('ChildCancellationResolved', $types, true),
                'replay' => $this->replays($id, $place, $step),
            ];
            if ($found !== ['cleanups' => 1, 'outcome' => 'completed', 'evidence' => true, 'child' => false, 'replay' => 'cancelled']) {
                $wrong["{$place}, {$step}"] = $found + ['sources' => $evidence, 'events' => implode(' ', array_map(static fn (array $event): string => substr((string) ($event['recorded_at'] ?? $event['timestamp'] ?? ''), 14, 9).$event['event_type'], $events))];
            }
        }
        self::assertSame([], $wrong);
    }

    private static function workflow(WorkflowContext $context, string $place, string $step): void
    {
        $wait = static fn (): mixed => $step === 'child goes on'
            ? $context->childWorkflow('goes on', [], ['cancellation_policy' => 'wait_cancellation_completed'])
            : $context->activity($step, [], ['queue' => $context->workflowId, 'cancellation_policy' => 'wait_cancellation_completed',
                'start_to_close_timeout' => 300] + ($step === 'heartbeat missed' ? ['heartbeat_timeout' => 10] : []));
        try {
            $place === 'scope' ? $context->cancellationScope($wait) : $wait();
        } catch (WorkflowCancelled $cancelled) {
            $context->activity('cleanup');
            throw $cancelled;
        }
    }

    private function replays(string $id, string $place, string $step): string
    {
        $run = (string) $this->client->describeWorkflow($id)->runId;
        try {
            (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(self::workflow(...), $this->client->exportPortableWorkflowHistory($id, $run), $this->queue);

            return 'not cancelled';
        } catch (WorkflowCancelled) {
            return 'cancelled';
        } catch (\Throwable $error) {
            return $error->getMessage();
        }
    }

    private function startWorker(string $queue, ?string $name = null): void
    {
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[$name ?? $queue] = $worker;

            return;
        }
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
            if ($queue === $this->queue) {
                $worker->registerWorkflow('stopping', self::workflow(...));
                $worker->registerWorkflow('goes on', static function (WorkflowContext $context): void {
                    try {
                        $context->sleep(600);
                    } catch (WorkflowCancelled $cancelled) {
                        $context->sleep(38); // its own cleanup
                        throw $cancelled;
                    }
                });
                $worker->registerActivity('cleanup', static fn (ActivityContext $context): string => 'cleaned up');
            } else {
                $worker->registerActivity('returns', static fn (ActivityContext $context): bool => time_sleep_until(microtime(true) + 12));
                $worker->registerActivity('throws', static function (ActivityContext $context): void {
                    time_sleep_until(microtime(true) + 12);
                    throw new \RuntimeException('The export failed.');
                });
                foreach (['heartbeats', 'heartbeat missed'] as $activity) {
                    $worker->registerActivity($activity, static function (ActivityContext $context): void {
                        while (true) {
                            usleep(300_000);
                            $context->heartbeat([]);
                        }
                    });
                }
                $beats = static function (ActivityContext $context): void {
                    $context->heartbeat([]);
                    time_sleep_until(microtime(true) + 200);
                };
                foreach (['goes on', 'worker killed'] as $activity) {
                    $worker->registerActivity($activity, $beats);
                }
            }
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    /** @return list<array<string, mixed>> */
    private function history(string $id): array
    {
        return iterator_to_array($this->client->iterateWorkflowHistory($id, $this->client->describeWorkflow($id)->runId), false);
    }

    private function until(callable $holds, string $what): void
    {
        $deadline = microtime(true) + $this->cleanupSeconds + 20;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in time: {$what} ".implode(' ', array_column($this->history($what), 'event_type')));
            usleep(300_000);
        }
    }
}
