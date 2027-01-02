<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowStillRunning;
use DurableWorkflow\Tests\Support\NeverStartedMemberWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** Nothing starts in a cancelled scope, also if the workflow awaits it only after the scope (sdk-php#1028). */
final class NeverStartedMemberLiveTest extends TestCase
{
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testItGivesTheCancellationOfItsScope(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'never-started-'.bin2hex(random_bytes(6));
        $workers = $runs = $results = $expected = $started = $histories = [];
        try {
            for ($worker = 0; $worker < 3; ++$worker) {
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            foreach (NeverStartedMemberWorkflow::SEEN as $where => $seen) {
                foreach (NeverStartedMemberWorkflow::MEMBERS as $member) {
                    $runs["{$where}: {$member}"] = $client->startWorkflow('never started', $queue.'-'.count($runs), $queue, [$where, $member]);
                    $expected["{$where}: {$member}"] = $seen;
                }
            }
            $deadline = microtime(true) + 60;
            foreach ($runs as $form => $run) {
                try {
                    $results[$form] = $run->result(max(1, (int) ($deadline - microtime(true))));
                } catch (WorkflowStillRunning) {
                    $results[$form] = 'stands still: '.($client->describeWorkflow($run->workflowId)->raw['task_attention']['message'] ?? '');
                    continue;
                }
                $history = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId);
                $histories[$form] = $history['history_events'];
                $types = array_count_values(array_column($history['history_events'], 'type'));
                $started[$form] = [$types['ActivityScheduled'] ?? 0, $types['ChildRunStarted'] ?? 0];
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        self::assertSame($expected, $results);
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/never-started.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
        foreach ($expected as $form => $seen) {
            if ($seen[0] === 'cancelled') {
                self::assertSame([1, str_contains(explode(': ', $form)[0], ' child') ? 1 : 0], $started[$form], $form.': Only the activity at the end starts, and the child of the scope.');
            }
        }
    }

    /**
     * The run is cancelled just before the workflow awaits the member or at a child of the scope, or the worker dies with the task that brings the cancellation. Another worker gets that task when its lease is over.
     */
    public function testTheRunEndsAlsoIfItIsCancelledMeanwhileOrTheWorkerDies(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'never-started-'.bin2hex(random_bytes(6));
        $seen = sys_get_temp_dir().'/'.$queue;
        NeverStartedMemberWorkflow::$atTheAwait = static function (string $workflowId) use ($seen): void {
            file_put_contents($seen.$workflowId, '.', FILE_APPEND);
            $time = strlen((string) file_get_contents($seen.$workflowId));
            if (str_ends_with($workflowId, 'before') && $time === 1) {
                sleep(3);
            } elseif (str_ends_with($workflowId, 'dies') && $time === 2) {
                posix_kill(posix_getpid(), SIGKILL);
            }
        };
        $events = static fn (WorkflowHandle $run): array => $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
        $until = static function (\Closure $holds, string $otherwise, int $seconds = 20): void {
            $deadline = microtime(true) + $seconds;
            while (!$holds()) {
                self::assertLessThan($deadline, microtime(true), $otherwise);
                usleep(20_000);
            }
        };
        $workers = $runs = [];
        try {
            foreach (['before' => 'in a shield of the scope, in the same task', 'dies' => 'in a shield of the scope, in the same task',
                'child' => 'outside, after the run was cancelled at a child of the scope'] as $case => $where) {
                // Each has its own two workers, which are new for each task. The one that dies is gone.
                $workers[] = $this->startWorker($url, $queue.$case, 1);
                $workers[] = $this->startWorker($url, $queue.$case, 1);
                $runs[$case] = $client->startWorkflow('never started', $queue.$case, $queue.$case, [$where, 'activity']);
            }
            $until(static fn (): bool => is_file($seen.$queue.'before'), 'The workflow has not come to the await.');
            $client->cancelWorkflow($runs['before']->workflowId, 'enough', cleanupTimeoutSeconds: 60);
            $until(static fn (): bool => in_array('ChildRunStarted', array_column($events($runs['child']), 'type'), true), 'The child has not started.');
            $client->cancelWorkflow($runs['child']->workflowId, 'enough', cleanupTimeoutSeconds: 60);
            foreach ($runs as $case => $run) {
                $until(static fn (): bool => in_array(array_column($events($run), 'type')[count($events($run)) - 1] ?? null, ['WorkflowCompleted', 'WorkflowCancelled'], true),
                    "{$case}: The run stands still.", 90);
                self::assertNotContains('late', array_column(array_column($events($run), 'payload'), 'activity_type'), $case);
            }
            self::assertSame(['cancelled', 'cancelled'], $runs['dies']->result(5));
            self::assertGreaterThan(2, strlen((string) file_get_contents($seen.$queue.'dies')), 'No worker died.');
        } finally {
            NeverStartedMemberWorkflow::$atTheAwait = null;
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
            array_map(unlink(...), glob($seen.'*') ?: []);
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
                $worker->registerWorkflow('never started', NeverStartedMemberWorkflow::run(...));
                $worker->registerWorkflow('late', static fn (WorkflowContext $context): string => 'late');
                $worker->registerWorkflow('slow', static function (WorkflowContext $context, int $seconds): void {
                    try {
                        $context->sleep(60);
                    } finally {
                        $context->cancellationShield(static fn (): mixed => $context->sleep($seconds));
                    }
                });
                $worker->registerActivity('late', static fn (ActivityContext $context): string => 'late');
                $worker->registerActivity('note', static fn (ActivityContext $context): string => 'noted');
                $worker->run(1, maxTasks: $maxTasks);
            } while ($maxTasks !== null);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
