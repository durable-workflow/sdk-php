<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowFailed;
use DurableWorkflow\Tests\Support\NotInHistoryWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A call that leaves nothing in history doesn't take the step that follows it. */
final class NotInHistoryLiveTest extends TestCase
{
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testTheWorkflowRunsToItsEnd(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'not-in-history-'.bin2hex(random_bytes(6));
        $workers = $runs = $ended = $histories = [];
        try {
            for ($worker = 0; $worker < 3; ++$worker) {
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            foreach (NotInHistoryWorkflow::FORMS as $form) {
                $runs[$form] = $client->startWorkflow('not in history', $queue.'-'.count($runs), $queue, [$form]);
            }
            foreach ($runs as $form => $run) {
                if (str_ends_with($form, 'run')) {
                    $until = microtime(true) + 30;
                    do {
                        self::assertLessThan($until, microtime(true), "The workflow didn't get to its timer.");
                        usleep(100_000);
                        $events = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
                    } while (!in_array('TimerScheduled', array_column($events, 'type'), true));
                    $client->cancelWorkflow($run->workflowId, 'enough', cleanupTimeoutSeconds: 60);
                }
            }
            foreach ($runs as $form => $run) {
                try {
                    $ended[$form] = $run->result(60);
                } catch (WorkflowCancelled) {
                    $ended[$form] = 'cancelled';
                } catch (WorkflowFailed $failed) {
                    $ended[$form] = $failed->getMessage();
                }
                $histories[$form] = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        self::assertSame(array_map(static fn (string $form): array => [$form, str_ends_with($form, 'run') ? 'cancelled' : 'done', [1, 2]], NotInHistoryWorkflow::FORMS),
            array_map(static fn (string $form): array => [$form, $ended[$form], self::ended($histories[$form])], NotInHistoryWorkflow::FORMS));
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/not-in-history.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testTheSameCallAfterACancelledOneIsACallOfItsOwn(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'again-'.bin2hex(random_bytes(6));
        $workers = $runs = $expected = $seen = $histories = [];
        $events = static fn (WorkflowHandle $run): array => $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
        try {
            foreach (NotInHistoryWorkflow::PLACES as $place) {
                foreach (NotInHistoryWorkflow::CALLS as $call) {
                    $form = "{$call} {$place}";
                    $runs[$form] = $client->startWorkflow('again', $queue.'-'.count($runs), $queue, [$call, $place]);
                    $expected[$form] = NotInHistoryWorkflow::seen($call, $place);
                    $runs[$form]->signal('early');
                }
            }
            for ($worker = 0; $worker < 8; ++$worker) {
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            $left = $runs;
            $until = microtime(true) + 90;
            while ($left !== [] && microtime(true) < $until) {
                usleep(300_000);
                foreach ($left as $form => $run) {
                    $types = array_column($history = $events($run), 'type');
                    $started = array_intersect($types, ['TimerScheduled', 'ActivityStarted', 'ChildRunStarted', 'ConditionWaitOpened']);
                    if (str_ends_with($form, 'before the cancellation') && $started !== [] && !in_array('CooperativeCancellationRequested', $types, true)) {
                        $client->cancelWorkflow($run->workflowId, 'enough', cleanupTimeoutSeconds: 60);
                    }
                    if (str_contains($form, 'comes later') && array_intersect($types, ['CancellationScopeDelivered', 'CooperativeCancellationDelivered']) !== []
                        && end($types) === 'ConditionWaitOpened' && !in_array('late', array_column(array_column($history, 'payload'), 'signal_name'), true)) {
                        $run->signal('late');
                    }
                    if (in_array(end($types), ['WorkflowCompleted', 'WorkflowCancelled', 'WorkflowFailed'], true)) {
                        unset($left[$form]);
                    }
                }
            }
            foreach ($runs as $form => $run) {
                $histories[$form] = $events($run);
                $ended = self::ended($histories[$form]);
                $seen[$form] = isset($left[$form]) ? ['waits', json_encode($client->describeWorkflow($run->workflowId)->raw['task_attention'] ?? null)] : end($ended);
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/again'.$maxTasks.'.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }

        self::assertSame($expected, $seen);
    }

    /**
     * @param list<array<string, mixed>> $history
     *
     * @return list<mixed>
     */
    private static function ended(array $history): array
    {
        return array_values(array_map(static fn (array $event): mixed => (new AvroPayloadCodec())->decodeEnvelope($event['payload']['result']),
            array_filter($history, static fn (array $event): bool => $event['type'] === 'ActivityCompleted')));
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
                $worker->registerWorkflow('not in history', NotInHistoryWorkflow::run(...));
                $worker->registerWorkflow('again', NotInHistoryWorkflow::again(...));
                $worker->declareSignal('again', 'early');
                $worker->declareSignal('again', 'late');
                $worker->registerWorkflow('brief', static function (WorkflowContext $context, int $seconds): string {
                    $context->sleep($seconds);

                    return 'ended';
                });
                $worker->registerActivity('brief', static function (ActivityContext $context, int $seconds, mixed $seen = null): mixed {
                    sleep($seconds);

                    return $seen ?? $seconds;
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
