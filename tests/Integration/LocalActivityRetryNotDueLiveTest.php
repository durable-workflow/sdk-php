<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * The loser of a race ends while a local activity fails. The Server then gives a workflow task at once, and refuses the next attempt
 * because it isn't due. The worker kept that task, so the run waited until its lease was over. Now it says that the workflow waits.
 */
final class LocalActivityRetryNotDueLiveTest extends TestCase
{
    public function testTheRunGoesOnWhenTheRetryIsDue(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'retry-not-due-'.bin2hex(random_bytes(6));
        $failed = (string) tempnam(sys_get_temp_dir(), 'failed-');
        $workers = [];
        try {
            $workers[] = $this->startWorker($url, $queue, $failed);
            $workers[] = $this->startWorker($url, $queue, $failed);
            $run = $client->startWorkflow('retry not due', $queue, $queue);

            // The steps take about six seconds, and a lease 60.
            self::assertSame(2, $run->result(25));
            self::assertSame('', file_get_contents($failed), 'A workflow task failed.');
            $types = array_column($client->exportWorkflowHistory($queue, (string) $run->selectedRunId)['history_events'], 'type');
            self::assertSame(['ActivityCompleted', 'ActivityRetryScheduled', 'ActivityCompleted'],
                array_values(array_intersect($types, ['ActivityCompleted', 'ActivityRetryScheduled'])));
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
            unlink($failed);
        }
    }

    private function startWorker(string $url, string $queue, string $failed): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                diagnosticListener: static function (string $event, array $fields) use ($failed): void {
                    if ($event === 'worker.handler_failed' && $fields['handler_kind'] === 'workflow') {
                        file_put_contents($failed, $fields['exception']->getMessage(), FILE_APPEND);
                    }
                });
            $worker->registerWorkflow('retry not due', static function (WorkflowContext $context): int {
                $context->select([$context->deferTimer(1), $context->deferActivity('loser')]);

                return $context->localActivity('flaky', options: [
                    'cancellation_policy' => 'try_cancel', 'retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [3]],
                ]);
            });
            $worker->registerActivity('loser', static function (ActivityContext $context): void { usleep(2_000_000); });
            $worker->registerActivity('flaky', static function (ActivityContext $context): int {
                if ($context->attemptNumber === 1) {
                    usleep(2_000_000);
                    throw new \RuntimeException('not yet');
                }

                return $context->attemptNumber;
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
