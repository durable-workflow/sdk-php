<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** A workflow waits for a signal that its worker forgot to declare. The next worker declares it (durable-workflow/.github#986). */
final class UndeclaredSignalTest extends TestCase
{
    private string $id;
    private string $log = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'undeclared-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'undeclared');
    }

    protected function tearDown(): void
    {
        $this->stopWorker();
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    public function testTheTaskSaysWhatIsMissingAndTheRunGoesOnOnceItIsDeclared(): void
    {
        $client = new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->startWorker(false);
        $this->eventually(fn (): bool => $client->listWorkers($this->id) !== []);
        $run = $client->startWorkflow('orders', $this->id, $this->id);

        $said = $this->eventually(fn (): ?array => $client->workflowDiagnostics($this->id, $client->describeWorkflow($this->id)->runId)['latest_workflow_task_failure'] ?? null);
        self::assertStringContainsString('reads the signal "go"', $said['message'] ?? '');
        sleep(4); // The task is tried again meanwhile.
        self::assertSame("charged\n", file_get_contents($this->log));

        $this->stopWorker();
        $this->startWorker(true);
        $this->eventually(function () use ($client): bool {
            return in_array('ConditionWaitOpened', array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false), 'event_type'), true);
        });
        $client->signalWorkflow($this->id, 'go');
        self::assertSame('gone', $run->result(40));
        self::assertSame("charged\n", file_get_contents($this->log));
    }

    private function eventually(callable $look): mixed
    {
        $deadline = microtime(true) + 45;
        while (!($found = $look())) {
            self::assertLessThan($deadline, microtime(true), 'It took too long.');
            usleep(200_000);
        }

        return $found;
    }

    private function stopWorker(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
            $this->worker = null;
        }
    }

    private function startWorker(bool $declares): void
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;

            return;
        }
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->id);
            $worker->registerWorkflow('orders', static function (WorkflowContext $context): string {
                $context->localActivity('charge');
                $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');

                return 'gone';
            });
            if ($declares) {
                $worker->declareSignal('orders', 'go');
            }
            $worker->registerActivity('charge', static fn (ActivityContext $context): int|false => file_put_contents($file, "charged\n", FILE_APPEND));
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
