<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A worker starts no other local activity of a run that was cancelled or terminated during one (sdk-php#987). */
final class LocalActivityClaimTest extends TestCase
{
    #[TestWith(['cancelled', false])]
    #[TestWith(['cancelled', true])]
    #[TestWith(['terminated', false])]
    #[TestWith(['terminated', true])]
    public function testTheRestOfAClosedRunDoesNotStart(string $end, bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $id = 'claim-'.bin2hex(random_bytes(6));
        $log = (string) tempnam(sys_get_temp_dir(), 'claim');
        $pid = $this->startWorker($url, $id, $log, $processes);
        try {
            $client->startWorkflow('steps', $id, $id);
            $this->until(static fn (): bool => file($log) !== []);
            $end === 'cancelled' ? $client->cancelWorkflow($id, 'enough') : $client->terminateWorkflow($id, 'enough');
            $this->until(static fn (): bool => $client->describeWorkflow($id)->isTerminal);
            sleep(3);

            self::assertSame($end, $client->describeWorkflow($id)->status);
            self::assertSame(["0\n"], file($log));
        } finally {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
            unlink($log);
        }
    }

    private function startWorker(string $url, string $queue, string $log, bool $processes): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, activityProcesses: $processes);
            $worker->registerWorkflow('steps', static function (WorkflowContext $context): void {
                for ($i = 0; $i < 3; ++$i) {
                    $context->localActivity('step', [$i]);
                }
            });
            $worker->registerActivity('step', static function (ActivityContext $context, int $i) use ($log): void {
                file_put_contents($log, "{$i}\n", FILE_APPEND);
                usleep(1_500_000);
            });
            $worker->run(1);
        } finally {
            posix_kill(getmypid(), SIGKILL);
        }
    }

    private function until(\Closure $condition): void
    {
        for ($until = microtime(true) + 30; !$condition(); usleep(50_000)) {
            self::assertLessThan($until, microtime(true), 'This took more than 30 seconds.');
        }
    }
}
