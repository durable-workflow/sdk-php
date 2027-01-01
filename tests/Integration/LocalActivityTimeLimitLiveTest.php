<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * A local activity may run until its time limit, in a group as well as alone. In a group, in a scope and with a cancellation_policy,
 * it was stopped a second before, so a limit of one second left it no time at all.
 */
final class LocalActivityTimeLimitLiveTest extends TestCase
{
    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    /** Each function either ends 0.8 seconds before its limit or runs until long after it. */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testItRunsOnceIfItEndsInTimeAndTheWorkflowGetsATimeoutOtherwise(bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'time-limit-'.bin2hex(random_bytes(6));
        $this->startWorker($url, $queue, $processes);
        $runs = [];
        foreach (['alone', 'policy', 'group', 'scope'] as $form) {
            foreach ([[1, 200], [2, 1200], [1, 2500]] as [$limit, $milliseconds]) {
                $runs["{$form}, {$milliseconds} ms of {$limit} s"] = $client->startWorkflow('limited', "{$queue}-{$form}-{$milliseconds}", $queue, [$form, $limit, $milliseconds]);
            }
        }
        foreach ($runs as $case => $run) {
            $late = str_contains($case, '2500 ms');
            self::assertSame($late ? 'timed out' : 'done', $run->result(60), $case);
            $types = array_count_values(array_column($client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'], 'type'));
            self::assertSame(1, $types['ActivityStarted'] ?? 0, $case);
            self::assertSame($late ? 1 : 0, $types['ActivityTimedOut'] ?? 0, $case);
            self::assertArrayNotHasKey('WorkflowTaskFailed', $types, $case);
        }
    }

    private function startWorker(string $url, string $queue, bool $processes): void
    {
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;

            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, activityProcesses: $processes);
            $worker->registerWorkflow('limited', static function (WorkflowContext $context, string $form, int $limit, int $milliseconds): mixed {
                $call = static fn (array $options = []): mixed => $context->localActivity('effect', [$milliseconds], ['start_to_close_timeout' => $limit] + $options);
                try {
                    return match ($form) {
                        'alone' => $call(),
                        'policy' => $call(['cancellation_policy' => 'try_cancel']),
                        'group' => $context->all([$context->deferTimer(1), static fn (): mixed => $call()])[1],
                        'scope' => $context->cancellationScope(static fn (): mixed => $call()),
                    };
                } catch (ActivityTimedOut) {
                    return 'timed out';
                }
            });
            $worker->registerActivity('effect', static function (ActivityContext $context, int $milliseconds): string {
                usleep($milliseconds * 1000);

                return 'done';
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
