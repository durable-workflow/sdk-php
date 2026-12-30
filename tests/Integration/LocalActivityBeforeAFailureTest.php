<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowFailed;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** A local activity runs once, however often its workflow task fails after it (durable-workflow/.github#1052). */
final class LocalActivityBeforeAFailureTest extends TestCase
{
    private string $id;
    private string $log = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'before-a-failure-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'failure');
    }

    protected function tearDown(): void
    {
        $this->stopWorker();
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{string}> */
    public static function faults(): iterable
    {
        yield 'a step that never started' => ['forgotten'];
        yield 'a signal of another type' => ['mismatch'];
        yield 'a signal of another type, after a scope was cancelled' => ['cancelled-scope'];
        yield 'the same, after a wait that the corrected code no longer has' => ['waited'];
    }

    #[DataProvider('faults')]
    public function testItRunsOnceAndTheCorrectedCodeGoesOn(string $fault): void
    {
        $client = $this->client();
        $client->startWorkflow($fault, $this->id, $this->id);
        $client->signalWorkflow($this->id, 'go', ['text']);
        $this->startWorker($fault);
        $this->eventually(fn (): bool => substr_count($this->logged(), "failed\n") >= 3);
        self::assertSame(1, substr_count($this->logged(), "charged\n"));

        $this->stopWorker();
        $this->startWorker('corrected');
        self::assertSame('receipt', $client->workflowHandle($this->id)->result(40));
        self::assertSame(1, substr_count($this->logged(), "charged\n"));
    }

    public function testItIsRecordedBeforeAnArgumentThatNoPayloadCanHold(): void
    {
        $client = $this->client();
        $this->startWorker('argument');
        $handle = $client->startWorkflow('argument', $this->id, $this->id);
        try {
            $handle->result(40);
            self::fail('The run had to fail.');
        } catch (WorkflowFailed) {
        }
        self::assertSame(1, substr_count($this->logged(), "charged\n"));
        self::assertContains('ActivityCompleted', array_column(iterator_to_array($client->iterateWorkflowHistory($this->id, $client->describeWorkflow($this->id)->runId), false), 'event_type'));
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    private function logged(): string
    {
        return (string) file_get_contents($this->log);
    }

    private function eventually(callable $look): void
    {
        $deadline = microtime(true) + 45;
        while (!$look()) {
            self::assertLessThan($deadline, microtime(true), 'It took too long. The log has: '.$this->logged());
            usleep(200_000);
        }
    }

    private function stopWorker(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
            $this->worker = null;
        }
    }

    private function startWorker(string $code): void
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;

            return;
        }
        try {
            $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->id,
                diagnosticListener: static fn (string $event): mixed => $event === 'worker.handler_failed' ? file_put_contents($file, "failed\n", FILE_APPEND) : null);
            foreach (['forgotten', 'mismatch', 'cancelled-scope', 'waited', 'argument'] as $type) {
                $worker->registerWorkflow($type, static function (WorkflowContext $context) use ($type, $code): mixed {
                    if ($type === 'cancelled-scope') {
                        $context->cancellationScope(static fn (CancellationScope $scope): mixed => $scope->cancel('enough'));
                    }
                    $receipt = $context->localActivity('charge');
                    match ($code) {
                        'forgotten' => $context->deferActivity('charge'),
                        'mismatch', 'cancelled-scope' => $context->signals('go', ActivityResultKind::Long),
                        'waited' => [$context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go'), $context->signals('go', ActivityResultKind::Long)],
                        'argument' => $context->activity('charge', [NAN, fopen('php://memory', 'r')]),
                        default => null,
                    };

                    return $receipt;
                });
                $worker->declareSignal($type, 'go');
            }
            $worker->registerActivity('charge', static function (ActivityContext $context) use ($file): string {
                file_put_contents($file, "charged\n", FILE_APPEND);

                return 'receipt';
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
