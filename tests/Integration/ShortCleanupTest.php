<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** An activity runs in a cleanup of a few seconds, although the Server reserves it for a second and the poll was open for longer. */
final class ShortCleanupTest extends TestCase
{
    public function testTheActivityOfAShortCleanupRuns(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'short-cleanup-'.bin2hex(random_bytes(6));
        $workers = [$this->startWorker($url, $queue, false), $this->startWorker($url, $queue, true)];
        try {
            $found = [];
            foreach ([5, 4, 3] as $seconds) {
                $id = "{$queue}-{$seconds}";
                $client->startWorkflow('refunds', $id, $queue);
                sleep(7); // The activity worker's poll is open for longer than the cleanup.
                $client->cancelWorkflow($id, 'test', cleanupTimeoutSeconds: $seconds);
                $until = microtime(true) + 20;
                do {
                    usleep(200_000);
                    $run = $client->describeWorkflow($id);
                } while (!in_array($run->status, ['failed', 'cancelled', 'completed'], true) && microtime(true) < $until);
                $events = $client->exportWorkflowHistory($id, (string) $run->runId)['history_events'];
                $found[$seconds] = [$run->status, end($events)['payload']['cancellation_cleanup']['outcome'] ?? null,
                    count(array_keys(array_column($events, 'type'), 'ActivityCompleted', true))];
            }
            self::assertSame(array_fill_keys([5, 4, 3], ['cancelled', 'completed', 1]), $found);
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }
    }

    private function startWorker(string $url, string $queue, bool $activities): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $activities ? $queue.'-refunds' : $queue);
            if ($activities) {
                $worker->registerActivity('refund', static fn (ActivityContext $context): string => 'refunded');
            } else {
                $worker->registerWorkflow('refunds', static function (WorkflowContext $context) use ($queue): void {
                    try {
                        $context->sleep(600);
                    } catch (WorkflowCancelled $cancelled) {
                        $context->activity('refund', [], ['queue' => $queue.'-refunds']);
                        throw $cancelled;
                    }
                });
            }
            $worker->run(20);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
