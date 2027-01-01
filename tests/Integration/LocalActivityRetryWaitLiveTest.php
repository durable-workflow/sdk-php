<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * Outside of a group and a scope, the worker itself waits for the next attempt of a local activity. It told the Server nothing
 * meanwhile, so after a while another worker got the task and began again with the first attempt, without end.
 */
final class LocalActivityRetryWaitLiveTest extends TestCase
{
    private string $id;
    private string $attempts = '';
    /** @var list<int> */
    private array $workers = [];

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'retry-wait-'.bin2hex(random_bytes(6));
        $this->attempts = (string) tempnam(sys_get_temp_dir(), 'attempts');
    }

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
        if ($this->attempts !== '') {
            unlink($this->attempts);
        }
    }

    /** In a cancelled run with 45 seconds for its cleanup, a lease lasts 15. */
    public function testTheWorkerKeepsTheTaskDuringALongWait(): void
    {
        $this->startWorker(18);
        $this->startWorker(18);
        $client = $this->client();
        $run = $client->startWorkflow('cleanup', $this->id, $this->id);
        $this->until(fn (): bool => in_array('TimerScheduled', array_column($client->exportWorkflowHistory($this->id, (string) $run->selectedRunId)['history_events'], 'type'), true));
        $client->cancelWorkflow($this->id, cleanupTimeoutSeconds: 45);
        $this->until(fn (): bool => $client->describeWorkflow($this->id)->isTerminal, 60);

        self::assertSame("1\n2\n", file_get_contents($this->attempts));
    }

    public function testACancellationEndsTheWait(): void
    {
        $this->startWorker(50);
        $client = $this->client();
        $client->startWorkflow('once more', $this->id, $this->id);
        $this->until(fn (): bool => file_get_contents($this->attempts) !== '');
        $client->cancelWorkflow($this->id);
        $this->until(fn (): bool => $client->describeWorkflow($this->id)->status === 'cancelled', 20);

        self::assertSame("1\n", file_get_contents($this->attempts));
    }

    private function startWorker(int $wait): void
    {
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->workers[] = $worker;

            return;
        }
        $file = $this->attempts;
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->id);
            $flaky = static fn (WorkflowContext $context): mixed => $context->localActivity('flaky', options: ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [$wait]]]);
            $worker->registerWorkflow('once more', $flaky);
            $worker->registerWorkflow('cleanup', static function (WorkflowContext $context) use ($flaky): void {
                try {
                    $context->sleep(3600);
                } finally {
                    $context->cancellationShield(static fn (): mixed => $flaky($context));
                }
            });
            $worker->registerActivity('flaky', static function (ActivityContext $context) use ($file): void {
                file_put_contents($file, "{$context->attemptNumber}\n", FILE_APPEND);
                if ($context->attemptNumber === 1) {
                    throw new \RuntimeException('not yet');
                }
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    private function until(callable $holds, int $seconds = 30): void
    {
        $deadline = microtime(true) + $seconds;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in {$seconds} seconds. Attempts: ".file_get_contents($this->attempts));
            usleep(200_000);
        }
    }
}
