<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\StoodStillWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** Every form ends after its run was cancelled, with one cleanup. */
final class StoodStillTest extends TestCase
{
    public function testTheCancelledRunEnds(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'stood-still-'.bin2hex(random_bytes(6));
        $workers = [];
        $runs = [];
        try {
            foreach (['no process', 'a process'] as $each) {
                for ($i = 0; $i < 3; ++$i) {
                    $workers[] = $this->startWorker($url, "{$queue}-{$each}", $each === 'a process');
                }
                foreach (StoodStillWorkflow::FORMS as $form) {
                    $runs["{$form}, {$each} per activity"] = $id = $queue.'-'.count($runs);
                    $client->startWorkflow('stood still', $id, "{$queue}-{$each}", [$form]);
                }
            }
            sleep(3);
            foreach ($runs as $name => $id) {
                if (str_starts_with($name, 'condition')) {
                    $client->signalWorkflow($id, 'go');
                }
            }
            sleep(4);
            foreach ($runs as $id) {
                try {
                    $client->cancelWorkflow($id, 'test', cleanupTimeoutSeconds: 60);
                } catch (ServerException) {
                    // It has failed already, and is shown below.
                }
            }
            $until = microtime(true) + 45;
            $open = $runs;
            while ($open !== [] && microtime(true) < $until) {
                usleep(500_000);
                $open = array_filter($open, static fn (string $id): bool => !in_array($client->describeWorkflow($id)->status, ['failed', 'cancelled'], true));
            }
            $wrong = [];
            foreach ($runs as $name => $id) {
                $history = $client->exportWorkflowHistory($id, (string) $client->describeWorkflow($id)->runId)['history_events'];
                $cleanups = array_filter($history, static fn (array $event): bool => $event['type'] === 'ActivityCompleted'
                    && ($event['payload']['activity_type'] ?? null) === 'cleanup');
                if (isset($open[$name]) || count($cleanups) !== 1 || !in_array('WorkflowCancelled', array_column($history, 'type'), true)) {
                    $wrong[$name] = implode(' ', array_map(static fn (array $event): string => $event['type'].'#'.($event['payload']['sequence'] ?? ''), $history));
                }
                $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
                if (is_string($records) && $records !== '') {
                    file_put_contents($records.'/'.str_replace([', ', ' '], '-', $name).'.json', json_encode(['form' => explode(', ', $name)[0], 'history' => $history], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES)."\n");
                }
            }
            self::assertSame([], $wrong);
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }
    }

    private function startWorker(string $url, string $queue, bool $processes): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            // Almost every task replays its run from the start.
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                stickyCacheCapacity: 1, activityProcesses: $processes);
            $worker->registerWorkflow('stood still', StoodStillWorkflow::run(...));
            $worker->declareSignal('stood still', 'go', static fn (): mixed => null);
            $worker->registerWorkflow('sleeps', static fn (WorkflowContext $context, int $seconds): mixed => $context->sleep($seconds));
            $worker->registerWorkflow('slow to stop', static function (WorkflowContext $context): void {
                try {
                    $context->sleep(600);
                } catch (WorkflowCancelled $cancelled) {
                    $context->sleep(12);
                    throw $cancelled;
                }
            });
            $worker->registerActivity('quick', static fn (ActivityContext $context): string => 'done');
            $worker->registerActivity('cleanup', static fn (ActivityContext $context): string => 'cleaned up');
            $worker->registerActivity('undo', static fn (ActivityContext $context): string => 'undone');
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
