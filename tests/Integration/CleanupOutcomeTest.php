<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** What a run that was cancelled, or that reached its time limit, says about its cleanup (durable-workflow/.github#985). */
final class CleanupOutcomeTest extends TestCase
{
    private const FINISHED = ['works' => 'completed', 'throws' => 'failed', 'gives-up' => 'failed'];

    private Client $client;
    private string $url;
    private string $queue;
    private float $deadline;
    /** @var list<int> */
    private array $workers = [];

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->url = $url;
        $this->client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->queue = 'cleanup-'.bin2hex(random_bytes(6));
        $this->startWorker();
        $this->startWorker();
        $this->deadline = microtime(true) + 60;
        $this->until(fn (): bool => count($this->client->listWorkers($this->queue)['workers'] ?? []) === 2);
    }

    protected function tearDown(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
    }

    public function testARunSaysHowItsCleanupEnded(): void
    {
        $expected = $found = [];
        foreach (['limit', 'cancel'] as $end) {
            foreach (['run', 'scope'] as $place) {
                foreach ([...self::FINISHED, 'takes-too-long' => $end === 'limit' ? 'expired' : 'deadline_expired'] as $cleanup => $outcome) {
                    $expected["{$end}-{$place}-{$cleanup}"] = $outcome;
                    $this->start('cleanup', "{$end}-{$place}-{$cleanup}", [$place, $cleanup], $end === 'limit');
                }
            }
        }
        foreach (array_keys($expected) as $run) {
            if (str_starts_with($run, 'cancel-')) {
                $this->until(fn (): bool => in_array('TimerScheduled', array_column($this->history($run), 'event_type'), true));
                $this->client->cancelWorkflow("{$this->queue}-{$run}", 'test', cleanupTimeoutSeconds: 6);
            }
        }
        foreach (array_keys($expected) as $run) {
            $closed = $this->closed($run);
            self::assertSame(str_starts_with($run, 'limit-') ? 'WorkflowTimedOut' : 'WorkflowCancelled', $closed['event_type'], $run);
            $found[$run] = $closed['payload']['timeout_cleanup']['outcome'] ?? $closed['payload']['cancellation_cleanup']['outcome'] ?? null;
        }

        self::assertSame($expected, $found);
    }

    /** The example in "Reserve cleanup time before a timeout" in docs/portal/build/failures-retries.md. */
    public function testTheExampleOfTheGuideCleansUpAlsoInAScope(): void
    {
        foreach (['run', 'scope'] as $place) {
            $this->start('guide', "guide-{$place}", [$place, 'order-1'], true);
        }
        foreach (['run', 'scope'] as $place) {
            $closed = $this->closed("guide-{$place}");
            self::assertSame('completed', $closed['payload']['timeout_cleanup']['outcome'] ?? null, $place);
            $completed = array_filter($this->history("guide-{$place}"), static fn (array $event): bool => $event['event_type'] === 'ActivityCompleted');
            self::assertCount(1, $completed, "{$place}: orders.release has run");
        }
    }

    private static function cleanup(WorkflowContext $context, string $place, string $cleanup): void
    {
        try {
            self::at($place, $context, static fn (): mixed => $context->sleep(60))();
        } catch (WorkflowCancelled $interruption) {
            $context->cancellationShield(static fn (): mixed => match ($cleanup) {
                'takes-too-long' => $context->sleep(60),
                'gives-up' => $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
                    $scope->cancel('The refund takes too long.');
                    $context->sleep(60);
                }),
                default => $context->sleep(1),
            });

            throw $cleanup === 'throws' ? new \RuntimeException('The refund failed.') : $interruption;
        }
    }

    private static function guide(WorkflowContext $context, string $place, string $orderId): mixed
    {
        // Nobody works on this queue, so the activity lasts until the time limit.
        $fulfil = self::at($place, $context, static fn (): mixed => $context->activity('orders.fulfil', [$orderId],
            ['queue' => 'nobody', 'schedule_to_close_timeout' => 60]));
        try {
            return $fulfil();
        } catch (WorkflowTimeoutCleanupRequested $timeout) {
            self::assertTrue($timeout->context?->isTimeout());
            $context->cancellationShield(fn () => $context->activity('orders.release', [$orderId]));
            throw $timeout;
        }
    }

    /** @return callable(): mixed the step, in a scope or not */
    private static function at(string $place, WorkflowContext $context, callable $step): callable
    {
        return $place === 'scope' ? static fn (): mixed => $context->cancellationScope($step) : $step;
    }

    /** @param list<string> $input */
    private function start(string $workflow, string $run, array $input, bool $limit): void
    {
        $this->client->startWorkflow($workflow, "{$this->queue}-{$run}", $this->queue, $input,
            runTimeoutSeconds: $limit ? 14 : null, timeoutCleanupSeconds: $limit ? 8 : null);
    }

    /** @return array<string, mixed> the last event */
    private function closed(string $run): array
    {
        $this->until(function () use ($run, &$last): bool {
            $last = array_slice($this->history($run), -1)[0];

            return in_array($last['event_type'], ['WorkflowTimedOut', 'WorkflowCancelled', 'WorkflowCompleted', 'WorkflowFailed'], true);
        });

        return $last;
    }

    /** @return list<array<string, mixed>> */
    private function history(string $run): array
    {
        $id = "{$this->queue}-{$run}";

        return $this->client->workflowHistory($id, (string) $this->client->describeWorkflow($id)->runId, 1000)['events'];
    }

    private function startWorker(): void
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            $this->workers[] = $pid;

            return;
        }
        try {
            $worker = new Worker(new Client($this->url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->queue);
            $worker->registerWorkflow('cleanup', self::cleanup(...));
            $worker->registerWorkflow('guide', self::guide(...));
            $worker->registerActivity('orders.release', static fn (ActivityContext $context, string $orderId): string => "released {$orderId}");
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
    }

    private function until(callable $holds): void
    {
        while (!$holds()) {
            self::assertLessThan($this->deadline, microtime(true), 'The run did not get there in time.');
            usleep(300_000);
        }
    }
}
