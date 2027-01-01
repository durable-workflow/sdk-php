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

/** An activity may run until its time limit, however short. With a limit of one second, its function never started. */
final class ActivityTimeLimitLiveTest extends TestCase
{
    private ?int $worker = null;

    protected function tearDown(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
    }

    /** One after the other, because a time limit on the whole activity also counts the time that it waits for the worker. */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testItEndsInTimeOrTheWorkflowGetsATimeoutAfterEachAllowedAttempt(bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'activity-limit-'.bin2hex(random_bytes(6));
        $this->startWorker($url, $queue, $processes);
        // The first activity also starts the process that keeps the leases.
        self::assertSame('done', $client->startWorkflow('limited', "{$queue}-first", $queue, ['start_to_close_timeout', 30, 0])->result(60));
        foreach (['start_to_close_timeout' => 2, 'schedule_to_close_timeout' => 1, 'heartbeat_timeout' => 2] as $field => $attempts) {
            foreach ([1, 2] as $limit) {
                foreach ([false, true] as $late) {
                    $case = "{$field} {$limit}, ".($late ? 'too late' : 'in time');
                    $run = $client->startWorkflow('limited', "{$queue}-{$field}-{$limit}-".($late ? 'late' : 'early'), $queue, [$field, $limit, $late ? $limit * 1000 + 700 : $limit * 1000 - 700]);
                    self::assertSame($late ? 'timed out' : 'done', $run->result(60), $case);
                    $history = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
                    $types = array_count_values(array_column($history, 'type'));
                    self::assertSame($late ? $attempts : 1, $types['ActivityStarted'] ?? 0, $case);
                    self::assertSame($late ? 1 : 0, $types['ActivityTimedOut'] ?? 0, $case);
                    self::assertArrayNotHasKey('ActivityFailed', $types, $case);
                }
            }
        }
    }

    private function startWorker(string $url, string $queue, bool $processes): void
    {
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker !== 0) {
            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, activityProcesses: $processes);
            $worker->registerWorkflow('limited', static function (WorkflowContext $context, string $field, int $limit, int $milliseconds): string {
                try {
                    return $context->activity('effect', [$milliseconds], [$field => $limit, 'retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [1]]]);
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
