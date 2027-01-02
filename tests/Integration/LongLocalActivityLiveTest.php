<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A function with a heartbeat every 0.3 seconds runs for longer than the lease of its workflow task, which live-tests.sh sets to 10 seconds. */
final class LongLocalActivityLiveTest extends TestCase
{
    #[TestWith([false])]
    #[TestWith([true])]
    public function testItsHeartbeatsDontStopTheRenewalOfTheLease(bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'long-'.bin2hex(random_bytes(6));
        $calls = (string) tempnam(sys_get_temp_dir(), 'long');
        $runs = $workers = [];
        try {
            foreach (['alone', 'policy', 'group', 'scope', 'group in a scope'] as $form) {
                $workers[] = $this->startWorker($url, $queue, $calls, $processes);
                $runs[$form] = $client->startWorkflow('long', $queue.'-'.count($runs), $queue, [$form]);
            }
            foreach ($runs as $form => $run) {
                self::assertSame('done', $run->result(60), $form);
            }
            $expected = array_keys($runs);
            $ran = file($calls, FILE_IGNORE_NEW_LINES) ?: [];
            sort($expected);
            sort($ran);
            self::assertSame($expected, $ran, 'Each function ran once.');
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
            unlink($calls);
        }
    }

    private function startWorker(string $url, string $queue, string $calls, bool $processes): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, activityProcesses: $processes);
            $worker->registerWorkflow('long', static function (WorkflowContext $context, string $form): mixed {
                $call = static fn (array $options = []): mixed => $context->localActivity('effect', [$form], $options);
                $group = static fn (): mixed => $context->all([static fn (): mixed => $call()])[0];

                return match ($form) {
                    'alone' => $call(),
                    'policy' => $call(['cancellation_policy' => 'try_cancel']),
                    'group' => $group(),
                    'scope' => $context->cancellationScope(static fn (): mixed => $call()),
                    default => $context->cancellationScope($group),
                };
            });
            $worker->registerActivity('effect', static function (ActivityContext $context, string $form) use ($calls): string {
                file_put_contents($calls, $form."\n", FILE_APPEND);
                for ($until = microtime(true) + 14; microtime(true) < $until; usleep(300_000)) {
                    $context->heartbeat(['left' => $until - microtime(true)]);
                }

                return 'done';
            });
            $worker->run(2);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
