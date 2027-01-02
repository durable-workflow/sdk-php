<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\AwaitedAtTheCancellationWorkflow;
use DurableWorkflow\Tests\Support\ScopeInACancelledRunWorkflow;
use DurableWorkflow\Tests\Support\StepsOfACancelledRunWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** The step at whose await the workflow gets the cancellation of its scope counts as open, even if it had just ended. */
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
            $cancelled = $runs['child of the run, open, while an update cancels the scope'];
            $deadline = microtime(true) + 20;
            do {
                self::assertLessThan($deadline, microtime(true), 'The workflow does not await the child.');
                usleep(200_000);
                $events = $client->exportWorkflowHistory($cancelled->workflowId, (string) $cancelled->selectedRunId)['history_events'];
            } while (!in_array('TimerFired', array_column($events, 'type'), true));
            sleep(1);
            $scope = array_values(array_filter($events, static fn (array $event): bool => $event['type'] === 'CancellationScopeOpened'))[0]['payload']['scope_id'];
            $client->updateWorkflow($cancelled->workflowId, 'stop', [$scope]);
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
            self::assertSame(str_contains($form, 'ended'), array_search('ChildRunCompleted', $types, true) < array_search('CancellationScopeDelivered', $types, true),
                "{$form}: The child ended at the wrong time.");
        }
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/awaited.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testAStepThatWasOpenWhenTheRunWasCancelledNeverGivesItsOwnResult(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'open-steps-'.bin2hex(random_bytes(6));
        $workers = $runs = $histories = [];
        try {
            for ($worker = 0; $worker < 7; ++$worker) { // Three can be busy with an activity, and one with a parent.
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            foreach (array_keys(StepsOfACancelledRunWorkflow::SEEN) as $form) {
                $runs[$form] = $client->startWorkflow('open steps', $queue.'-'.count($runs), $queue, [$form]);
            }
            foreach ($runs as $run) {
                $this->cancelAtTheTimer($client, $run, 3);
            }
            foreach ($runs as $form => $run) {
                try {
                    $run->result(60);
                    self::fail("{$form}: The run wasn't cancelled.");
                } catch (WorkflowCancelled) {
                    $histories[$form] = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
                }
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        foreach ($histories as $form => $history) {
            $noted = array_values(array_filter($history, static fn (array $event): bool => $event['type'] === 'ActivityCompleted'));
            $seen = (new AvroPayloadCodec())->decodeEnvelope($noted[count($noted) - 1]['payload']['result']);
            self::assertSame([StepsOfACancelledRunWorkflow::SEEN[$form], StepsOfACancelledRunWorkflow::SEEN[$form]], $seen, $form);
        }
        $types = array_column($histories['at a child that has just ended'], 'type');
        self::assertSame(2, count(array_keys(array_slice($types, 0, (int) array_search('CooperativeCancellationDelivered', $types, true)), 'ChildRunCompleted', true)),
            'The child has to end before the cancellation arrives.');
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/open-steps.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    /** The scope gets its cancellation at once, not when the step has ended. */
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testAScopeInACancelledRunGetsItsCancellationAtAStepFromOutside(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'scope-in-a-cancelled-run-'.bin2hex(random_bytes(6));
        $workers = $runs = $histories = [];
        try {
            for ($worker = 0; $worker < 6; ++$worker) {
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            foreach (array_keys(ScopeInACancelledRunWorkflow::SEEN) as $form) {
                $runs[$form] = $client->startWorkflow('scope in a cancelled run', $queue.'-'.count($runs), $queue, [$form]);
            }
            foreach ($runs as $form => $run) {
                $this->cancelAtTheTimer($client, $run, str_contains($form, 'cleanup') ? 600 : 3);
            }
            foreach ($runs as $form => $run) {
                if (str_ends_with($form, 'again')) {
                    $this->cancelAtTheTimer($client, $run, 3);
                }
            }
            foreach ($runs as $form => $run) {
                try {
                    $run->result(60);
                    self::fail("{$form}: The run wasn't cancelled.");
                } catch (WorkflowCancelled) {
                    $histories[$form] = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
                }
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        foreach ($histories as $form => $history) {
            $types = array_column($history, 'type');
            $noted = $history[array_search('ActivityCompleted', $types, true)];
            self::assertSame(ScopeInACancelledRunWorkflow::SEEN[$form], (new AvroPayloadCodec())->decodeEnvelope($noted['payload']['result']), $form);
            if (str_contains($form, 'of the run')) {
                self::assertNotContains('CancellationScopeDelivered', $types, $form);
            } elseif (str_contains($form, 'earlier scope')) {
                $scopes = array_map(static fn (string $type): array => array_column(array_column(array_filter($history, static fn (array $event): bool => $event['type'] === $type), 'payload'), 'scope_id'),
                    ['CancellationScopeOpened', 'CancellationScopeDelivered']);
                self::assertSame($scopes[0], $scopes[1], "{$form}: The cancellations came in the wrong order.");
            } else {
                self::assertLessThan(array_search('ChildRunCompleted', $types, true), array_search('CancellationScopeDelivered', $types, true), "{$form}: The cancellation came too late.");
            }
        }
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/scope-in-a-cancelled-run.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    private function cancelAtTheTimer(Client $client, WorkflowHandle $run, int $seconds): void
    {
        $until = microtime(true) + 30;
        do {
            self::assertLessThan($until, microtime(true), "The workflow didn't get to its timer.");
            usleep(100_000);
            $events = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
        } while (array_filter($events, static fn (array $event): bool => $event['type'] === 'TimerScheduled' && (int) ($event['payload']['delay_seconds'] ?? 0) === $seconds) === []);
        $client->cancelWorkflow($run->workflowId, 'enough', cleanupTimeoutSeconds: 60);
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
                $worker->registerWorkflow('open steps', StepsOfACancelledRunWorkflow::run(...));
                $worker->registerWorkflow('scope in a cancelled run', ScopeInACancelledRunWorkflow::run(...));
                $worker->registerActivity('brief', static function (ActivityContext $context, int $seconds, mixed $seen = null): mixed {
                    sleep($seconds);

                    return $seen;
                });
                $worker->registerUpdate('awaited', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'enough', 60));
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
