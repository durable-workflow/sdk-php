<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\AwaitedAtTheCancellationWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * The step at whose await the workflow gets the cancellation of its scope counts as open, even if it had just ended. A step from
 * outside that scope keeps its own result.
 */
final class AwaitedAtTheCancellationLiveTest extends TestCase
{
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testEachLaterAwaitGivesTheCancellationToo(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'awaited-'.bin2hex(random_bytes(6));
        $workers = $runs = $results = $histories = [];
        try {
            for ($worker = 0; $worker < 7; ++$worker) { // Five can be busy with a parent.
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            foreach (array_keys(AwaitedAtTheCancellationWorkflow::SEEN) as $form) {
                $runs[$form] = $client->startWorkflow('awaited', $queue.'-'.count($runs), $queue, [$form]);
            }
            foreach ($runs as $form => $run) {
                $results[$form] = $run->result(60);
                $histories[$form] = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        self::assertSame(AwaitedAtTheCancellationWorkflow::SEEN, $results);
        foreach ($histories as $form => $history) {
            $types = array_column($history, 'type');
            if (!str_contains($form, 'of the scope,')) {
                self::assertNotContains('CancellationScopeDelivered', $types, $form);
                unset($histories[$form]);
                continue;
            }
            self::assertLessThan(array_search('CancellationScopeDelivered', $types, true), array_search('ChildRunCompleted', $types, true),
                "{$form}: The child has to end before the cancellation arrives.");
        }
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/awaited.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    private function startWorker(string $url, string $queue, ?int $maxTasks): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            do {
                $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
                $worker->registerWorkflow('awaited', AwaitedAtTheCancellationWorkflow::run(...));
                $worker->registerWorkflow('brief', static function (WorkflowContext $context, int $seconds): string {
                    $context->sleep($seconds);

                    return 'ended';
                });
                $worker->run(1, maxTasks: $maxTasks);
            } while ($maxTasks !== null);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
