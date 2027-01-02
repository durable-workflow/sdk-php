<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\TestCase;

/** Something else happens in a run while one of its local activities waits for a retry. */
final class LocalActivityRetryLiveTest extends TestCase
{
    /**
     * The loser of a race ends while a local activity fails. The Server then gives a workflow task at once, and refuses the next attempt
     * because it isn't due. The worker kept that task, so the run waited until its lease was over. Now it says that the workflow waits.
     */
    public function testTheRunGoesOnWhenTheRetryIsDue(): void
    {
        $this->inARun('retry not due', static function (Client $client, WorkflowHandle $run): void {
            // The steps take about six seconds, and a lease 60.
            self::assertSame(2, $run->result(25));
            self::assertSame(['ActivityCompleted', 'ActivityRetryScheduled', 'ActivityCompleted'],
                array_values(array_intersect(array_column(self::history($client, $run), 'type'), ['ActivityCompleted', 'ActivityRetryScheduled'])));
        });
    }

    /**
     * The worker gets the update with the retry's own task, and has to complete that one to send the cancellation of the scope. Server 3.84.0
     * then refused the retry for good, so the run stood still.
     */
    public function testTheRetryRunsAfterAnUpdateHasCancelledAScopeInItsTask(): void
    {
        $this->inARun('retry in a cancelled scope', static function (Client $client, WorkflowHandle $run): void {
            for ($until = microtime(true) + 20; !in_array('ActivityRetryScheduled', array_column($history = self::history($client, $run), 'type'), true); usleep(100_000)) {
                self::assertLessThan($until, microtime(true), 'The local activity has not failed.');
            }
            $scope = $history[array_search('CancellationScopeOpened', array_column($history, 'type'), true)]['payload']['scope_id'];
            $client->updateWorkflow($run->workflowId, 'stop', [$scope]);
            self::assertSame('attempt 2, then cancelled', $run->result(20));
        });
    }

    /** @param \Closure(Client, WorkflowHandle): void $check */
    private function inARun(string $workflow, \Closure $check): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'retry-'.bin2hex(random_bytes(6));
        $failed = (string) tempnam(sys_get_temp_dir(), 'failed-');
        $workers = [];
        try {
            $workers[] = $this->startWorker($url, $queue, $failed);
            $workers[] = $this->startWorker($url, $queue, $failed);
            $check($client, $client->startWorkflow($workflow, $queue, $queue));
            self::assertSame('', file_get_contents($failed), 'A workflow task failed.');
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
            unlink($failed);
        }
    }

    /** @return list<array<string, mixed>> */
    private static function history(Client $client, WorkflowHandle $run): array
    {
        return $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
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
            $worker->registerWorkflow('retry in a cancelled scope', static function (WorkflowContext $context): string {
                $seen = '';
                $context->sleep(1);
                try {
                    $context->cancellationScope(static function () use ($context, &$seen): void {
                        $seen = 'attempt '.$context->cancellationShield(static fn (): int => $context->localActivity('flaky', options: [
                            'cancellation_policy' => 'try_cancel', 'retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [3]],
                        ]));
                        $context->sleep(600);
                    });
                } catch (WorkflowCancelled) {
                    $seen .= ', then cancelled';
                }

                return $seen;
            });
            $worker->registerUpdate('retry in a cancelled scope', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'enough', 60));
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
