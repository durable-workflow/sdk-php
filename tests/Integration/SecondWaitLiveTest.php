<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\CancelledSecondWaitWorkflow;
use DurableWorkflow\Tests\Support\SecondWaitWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** Awaiting a condition that lost its race is always a new wait, whose time limit starts anew (sdk-php#1022). */
final class SecondWaitLiveTest extends TestCase
{
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testTheConditionIsAwaitedAnew(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'second-wait-'.bin2hex(random_bytes(6));
        $workers = $runs = $results = $events = [];
        try {
            foreach (array_keys(SecondWaitWorkflow::RESULTS) as $form) {
                $id = $queue.'-'.count($runs);
                $workers[] = $this->startWorker($url, $id, $maxTasks); // One for each run, because one of them blocks its worker.
                $runs[$form] = $client->startWorkflow('second wait', $id, $id, [$form]);
            }
            $deadline = microtime(true) + 20;
            foreach ([$runs['the winner at once'], $runs['the winner in a cancelled scope']] as $winner) {
                do {
                    self::assertLessThan($deadline, microtime(true), 'The race has not begun.');
                    usleep(100_000);
                    $types = array_column($client->exportWorkflowHistory($winner->workflowId, (string) $winner->selectedRunId)['history_events'], 'type');
                } while (!in_array('ConditionWaitOpened', $types, true));
                $client->signalWorkflow($winner->workflowId, 'go');
            }
            sleep(SecondWaitWorkflow::LIMIT + 3);
            foreach ($runs as $form => $run) {
                if (str_ends_with($form, 'true after the limit')) {
                    $client->signalWorkflow($run->workflowId, 'go');
                }
            }
            foreach ($runs as $form => $run) {
                $results[$form] = $run->result(40);
                $history = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId);
                $events[$form] = array_map(static fn (array $event): array => [$event['type'], $event['payload']['sequence'] ?? null,
                    $event['payload']['delay_seconds'] ?? null, $event['payload']['condition_key'] ?? null], $history['history_events']);
                $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
                if (is_string($records) && $records !== '') {
                    file_put_contents($records.'/'.str_replace([', ', ' '], '-', $form).'.json', json_encode(['form' => $form, 'history' => $history], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
                }
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        self::assertSame(SecondWaitWorkflow::RESULTS, $results);
        foreach ($events as $form => $history) {
            $opened = array_keys(array_filter($history, static fn (array $event): bool => $event[0] === 'ConditionWaitOpened' && $event[3] === 'approved'));
            self::assertCount(str_starts_with($form, 'the winner') ? 1 : count(SecondWaitWorkflow::RESULTS[$form]), $opened, $form);
            if (str_ends_with($form, 'while the limit passes')) {
                $ended = array_keys(array_filter($history, static fn (array $event): bool => $event[0] === 'TimerFired' && $event[1] === $history[$opened[0]][1]));
                self::assertLessThan($opened[1], $ended[0] ?? PHP_INT_MAX, 'The first limit has to pass before the Server records the second wait.');
            }
        }
    }

    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testTheCleanupAwaitsTheConditionAgain(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'cancelled-wait-'.bin2hex(random_bytes(6));
        $workers = [$this->startWorker($url, $queue, $maxTasks), $this->startWorker($url, $queue, $maxTasks)];
        $history = static fn (WorkflowHandle $run): array => $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId);
        $until = static function (WorkflowHandle $run, string $type, int $count) use ($history): array {
            $deadline = microtime(true) + 30;
            do {
                self::assertLessThan($deadline, microtime(true), "{$type} is missing.");
                usleep(200_000);
                $events = array_filter($history($run)['history_events'], static fn (array $event): bool => $event['type'] === $type);
            } while (count($events) < $count);

            return end($events);
        };
        try {
            foreach (CancelledSecondWaitWorkflow::SEEN as $cancelled => $seen) {
                $run = $client->startWorkflow('cancelled second wait', "{$queue}-{$cancelled}", $queue, [$cancelled]);
                $until($run, 'ConditionWaitOpened', 2);
                if ($cancelled === 'scope') {
                    $client->updateWorkflow($run->workflowId, 'stop', [$until($run, 'CancellationScopeOpened', 1)['payload']['scope_id']]);
                } else {
                    $client->cancelWorkflow($run->workflowId, 'enough', cleanupTimeoutSeconds: 60);
                }
                $until($run, $cancelled === 'scope' ? 'WorkflowCompleted' : 'WorkflowCancelled', 1);
                self::assertSame($seen, (new AvroPayloadCodec())->decodeEnvelope($until($run, 'ActivityCompleted', 1)['payload']['result']), $cancelled);
                $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
                if (is_string($records) && $records !== '') {
                    file_put_contents("{$records}/{$cancelled}.json", json_encode(['history' => $history($run)], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
                }
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }
    }

    private function startWorker(string $url, string $queue, ?int $maxTasks): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        $slow = false;
        SecondWaitWorkflow::$slow = static function () use (&$slow): void {
            if (!$slow) {
                $slow = true;
                usleep(SecondWaitWorkflow::LIMIT * 1_000_000 + 500_000);
            }
        };
        try {
            do {
                $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
                $worker->registerWorkflow('second wait', SecondWaitWorkflow::run(...));
                $worker->declareSignal('second wait', 'go', static function (): void {});
                $worker->registerWorkflow('cancelled second wait', CancelledSecondWaitWorkflow::run(...));
                $worker->registerUpdate('cancelled second wait', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'enough', 60));
                $worker->registerActivity('note', static fn (ActivityContext $context, array $seen): array => $seen);
                $worker->run(1, maxTasks: $maxTasks);
            } while ($maxTasks !== null);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
