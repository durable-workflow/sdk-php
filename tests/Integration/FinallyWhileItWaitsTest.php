<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * A `finally` block uses a value that the workflow still waits for. PHP runs the block when the worker frees the waiting
 * workflow. The error must not reach the run, another run on the same worker, or the worker. Its warning must not reach the log.
 */
final class FinallyWhileItWaitsTest extends TestCase
{
    public function testRunsWaitAndComplete(): void
    {
        $this->withWorker(false, function (Client $client, string $queue): void {
            $runs = [];
            foreach (['first', 'second', 'third'] as $name) {
                $run = $runs[$name] = $client->startWorkflow('booking', "{$queue}-{$name}", $queue);
                self::assertSame(1, $this->waitFor($client, $run, 'ActivityStarted'));
                $this->waitFor($client, $run, 'ConditionWaitOpened');
            }
            $activities = 0;
            foreach ($runs as $name => $run) {
                $client->signalWorkflow("{$queue}-{$name}", 'pay', [5]);
                self::assertSame([3, array_fill(0, ++$activities, 'from the activity')], $run->result(30));
                self::assertNull($client->workflowDiagnostics("{$queue}-{$name}", $run->selectedRunId)['latest_workflow_task_failure'] ?? null);
                self::assertSame(1, $this->waitFor($client, $run, 'ActivityStarted'), 'The activity ran again.');
            }
        });
    }

    /** An object that keeps its own generator belongs to a cycle, which PHP frees at any later moment (#1019). */
    #[TestWith([false], 'in the worker')]
    #[TestWith([true], 'in its own process')]
    public function testTheActivityOfAnotherRunIsntTouched(bool $activityProcesses): void
    {
        $this->withWorker($activityProcesses, function (Client $client, string $queue): void {
            $rows = [$client->startWorkflow('rows', "{$queue}-before", $queue)];
            $this->waitFor($client, $rows[0], 'ConditionWaitOpened');
            $other = $client->startWorkflow('other', "{$queue}-other", $queue);
            $this->waitFor($client, $other, 'ActivityStarted');
            $rows[] = $client->startWorkflow('rows', "{$queue}-during", $queue);
            $this->waitFor($client, $rows[1], 'ConditionWaitOpened');

            self::assertSame(['from the activity'], $other->result(30));
            self::assertSame(1, $this->waitFor($client, $other, 'ActivityStarted'), 'The activity ran again.');
            foreach ($rows as $run) {
                $client->signalWorkflow($run->workflowId, 'go', []);
                self::assertSame(3, $run->result(30));
            }
        });
    }

    /** @param \Closure(Client, string): void $test */
    private function withWorker(bool $activityProcesses, \Closure $test): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $queue = 'finally-'.bin2hex(random_bytes(6));
        $worker = pcntl_fork();
        if ($worker === 0) {
            $this->work($url, $queue, $activityProcesses);
            exit(0);
        }
        try {
            $test(new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client'), $queue);
            self::assertSame(0, pcntl_waitpid($worker, $status, WNOHANG), 'The worker has ended.');
        } finally {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    private function work(string $url, string $queue, bool $activityProcesses): void
    {
        $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, activityProcesses: $activityProcesses);
        $warnings = [];
        set_error_handler(static function (int $level, string $message) use (&$warnings): bool {
            $warnings[] = $message;

            return true;
        });
        $worker->registerWorkflow('booking', static function (WorkflowContext $context): array {
            try {
                $seen = $context->activity('book');
                $booking = new \ArrayObject(['room' => 7]);
                $context->waitCondition(static fn (): bool => $context->signals('pay') !== [], 'pay');
                $paid = $context->signals('pay')[0][0];
            } finally {
                $result = $booking->count() + intdiv(10, (int) $paid);
            }

            return [$result, $seen];
        });
        $worker->declareSignal('booking', 'pay', static function (int $amount): void {});
        $worker->registerActivity('book', static function (ActivityContext $context) use (&$warnings): array {
            gc_collect_cycles(); // PHP does that by itself at any place.
            trigger_error('from the activity', E_USER_WARNING);

            return $warnings;
        });
        $worker->registerWorkflow('rows', static fn (WorkflowContext $context): int => (new class($context) {
            private ?\Generator $open = null;

            public function __construct(private WorkflowContext $context)
            {
            }

            public function sum(): int
            {
                $sum = 0;
                $this->open = $this->rows();
                foreach ($this->open as $row) {
                    $this->context->waitCondition(fn (): bool => $this->context->signals('go') !== [], 'go');
                    $sum += $row;
                }

                return $sum;
            }

            /** @return \Generator<int> */
            private function rows(): \Generator
            {
                try {
                    yield 1;
                    $file = new \SplTempFileObject();
                    yield 2;
                } finally {
                    $file->fflush();
                }
            }
        })->sum());
        $worker->declareSignal('rows', 'go', static function (): void {});
        $worker->registerWorkflow('other', static fn (WorkflowContext $context): mixed => $context->activity('work'));
        $worker->registerActivity('work', static function (ActivityContext $context) use (&$warnings): array {
            gc_collect_cycles();
            trigger_error('from the activity', E_USER_WARNING);
            sleep(2);

            return $warnings;
        });
        $worker->run(1);
    }

    /** @return int how many of these events the run has */
    private function waitFor(Client $client, WorkflowHandle $run, string $event): int
    {
        $deadline = hrtime(true) + 20_000_000_000;
        do {
            self::assertLessThan($deadline, hrtime(true), "The run has no {$event}.");
            usleep(50_000);
            $export = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId);
            $found = count(array_filter($export['history_events'] ?? $export['events'],
                static fn (array $one): bool => ($one['event_type'] ?? $one['type']) === $event));
        } while ($found === 0);

        return $found;
    }
}
