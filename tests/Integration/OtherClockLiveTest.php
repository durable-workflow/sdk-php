<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * The worker's clock is 90 seconds ahead of the Server's or behind it, and the times here are shorter than that. Still, each activity runs
 * to its end, also in the cleanup of a cancelled run.
 */
final class OtherClockLiveTest extends TestCase
{
    private ?int $worker = null;

    protected function tearDown(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
    }

    #[TestWith([90, false])]
    #[TestWith([90, true])]
    #[TestWith([-90, false])]
    #[TestWith([-90, true])]
    public function testTheWorkersClockEndsNothing(int $ahead, bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'other-clock-'.bin2hex(random_bytes(6));
        $this->startWorker($url, $queue, $ahead, $processes);

        foreach (['start_to_close_timeout' => 30, 'heartbeat_timeout' => 20] as $field => $limit) {
            $run = $client->startWorkflow('steps', "{$queue}-{$field}", $queue, [[$field => $limit], false]);
            self::assertSame(['done', 'done'], $run->result(60), $field);
            self::assertSame([2, 2], $this->steps($client, $run->workflowId, (string) $run->selectedRunId), $field);
        }

        $run = $client->startWorkflow('steps', "{$queue}-cleanup", $queue, [['start_to_close_timeout' => 30], true]);
        $this->waitFor(fn (): bool => $this->events($client, $run->workflowId, (string) $run->selectedRunId, 'TimerScheduled') === 1);
        $client->cancelWorkflow($run->workflowId, cleanupTimeoutSeconds: 60);
        $this->waitFor(static fn (): bool => $client->describeWorkflow($run->workflowId)->isTerminal);
        self::assertSame('cancelled', $client->describeWorkflow($run->workflowId)->status);
        self::assertSame([2, 2], $this->steps($client, $run->workflowId, (string) $run->selectedRunId), 'cleanup');
    }

    /** @return array{int, int} how many activities have started and completed */
    private function steps(Client $client, string $workflow, string $run): array
    {
        return [$this->events($client, $workflow, $run, 'ActivityStarted'), $this->events($client, $workflow, $run, 'ActivityCompleted')];
    }

    private function events(Client $client, string $workflow, string $run, string $type): int
    {
        return count(array_keys(array_column($client->exportWorkflowHistory($workflow, $run)['history_events'], 'type'), $type, true));
    }

    /** @param \Closure(): bool $done */
    private function waitFor(\Closure $done): void
    {
        for ($end = hrtime(true) + 60_000_000_000; !$done();) {
            self::assertLessThan($end, hrtime(true), 'It took longer than a minute.');
            usleep(100_000);
        }
    }

    private function startWorker(string $url, string $queue, int $ahead, bool $processes): void
    {
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker !== 0) {
            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                clock: static fn (): float => microtime(true) + $ahead, activityProcesses: $processes);
            $worker->registerWorkflow('steps', static function (WorkflowContext $context, array $limits, bool $cancelled): array {
                $options = $limits + ['retry_policy' => ['max_attempts' => 1]];
                $steps = static fn (): array => [$context->activity('effect', [], $options), $context->localActivity('effect', [], $options)];
                if (!$cancelled) {
                    return $steps();
                }
                try {
                    $context->sleep(600);
                } catch (WorkflowCancelled $cancellation) {
                    $context->cancellationShield($steps);
                    throw $cancellation;
                }

                return [];
            });
            $worker->registerActivity('effect', static function (ActivityContext $context): string {
                for ($second = 0; $second < 3; ++$second) { // The worker asks the Server about it once a second.
                    usleep(1_000_000);
                    $context->heartbeat();
                }

                return 'done';
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
