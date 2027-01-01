<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\TestCase;

/** If changed code doesn't fit the history, a workflow that catches everything can't go on. The run waits for the corrected code. */
final class ReplayErrorStaysTest extends TestCase
{
    private const HANDLERS = ['catch', 'finally', 'retry'];

    private const CHANGES = ['another activity', 'a timer', 'no step'];

    public function testAWorkflowCannotCatchIt(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'replay-error-'.bin2hex(random_bytes(6));
        $runs = $reasons = $results = [];
        foreach (self::HANDLERS as $handler) {
            foreach (self::CHANGES as $change) {
                $runs["{$handler}: {$change}"] = $client->startWorkflow('replay error', $queue.'-'.count($runs), $queue, [$handler, $change]);
            }
        }
        $events = static fn (WorkflowHandle $run): array => array_column($client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'], 'type');
        $failure = static fn (WorkflowHandle $run): ?array => $client->workflowDiagnostics($run->workflowId, $run->selectedRunId)['latest_workflow_task_failure'] ?? null;

        $this->withWorker($url, $queue, false, static function () use ($runs, $events): void {
            foreach ($runs as $form => $run) {
                self::waitUntil(static fn (): bool => in_array('ConditionWaitOpened', $events($run), true), "{$form} has not done its step.");
            }
        });
        foreach ($runs as $run) {
            $client->signalWorkflow($run->workflowId, 'go');
        }
        $this->withWorker($url, $queue, true, static function () use ($runs, $failure, &$reasons): void {
            foreach ($runs as $form => $run) {
                self::waitUntil(static fn (): bool => $failure($run) !== null, "{$form} went on with code that doesn't fit its history.");
                $reasons[$form] = $failure($run)['reason'] ?? null;
            }
        });
        foreach ($runs as $form => $run) {
            self::assertNotContains('WorkflowCompleted', $events($run), $form);
        }
        $this->withWorker($url, $queue, false, static function () use ($runs, &$results): void {
            foreach ($runs as $form => $run) {
                $results[$form] = $run->result(60);
            }
        });

        self::assertSame(array_fill_keys(array_keys($runs), 'step done'), $results);
        self::assertNotContains('workflow_task_failure', $reasons);
        self::assertNotContains(null, $reasons);
    }

    private static function workflow(WorkflowContext $context, string $handler, string $change, bool $changed): string
    {
        $step = static function () use ($context, $change, $changed): void {
            match ($changed ? $change : 'as recorded') {
                'another activity' => $context->activity('other'),
                'a timer' => $context->sleep(1),
                'no step' => null,
                default => $context->activity('recorded'),
            };
        };
        $seen = 'step done';
        if ($handler === 'catch') {
            try {
                $step();
            } catch (\Throwable) {
                $seen = 'caught';
            }
        } elseif ($handler === 'finally') {
            $seen = (static function () use ($step): string {
                try {
                    $step();
                } finally {
                    return 'step done';
                }
            })();
        } else {
            for ($attempt = 0; $attempt < 5; ++$attempt) {
                try {
                    $step();
                    break;
                } catch (\Throwable) {
                    $seen = 'caught';
                }
            }
        }
        $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');

        return $seen;
    }

    private static function waitUntil(\Closure $holds, string $otherwise): void
    {
        $deadline = microtime(true) + 40;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), $otherwise);
            usleep(200_000);
        }
    }

    private function withWorker(string $url, string $queue, bool $changed, \Closure $meanwhile): void
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            try {
                $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
                $worker->registerWorkflow('replay error', static fn (WorkflowContext $context, string $handler, string $change): string
                    => self::workflow($context, $handler, $change, $changed));
                $worker->declareSignal('replay error', 'go', static function (): void {});
                $worker->registerActivity('recorded', static fn (ActivityContext $context): string => 'done');
                $worker->registerActivity('other', static fn (ActivityContext $context): string => 'done');
                $worker->run(1);
            } catch (\Throwable $failure) {
                fwrite(STDERR, "{$failure}\n");
            }
            posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        }
        try {
            $meanwhile();
        } finally {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
    }
}
