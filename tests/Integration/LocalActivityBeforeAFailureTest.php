<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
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
        yield 'an argument that no payload can hold, and the error is caught' => ['argument'];
        yield 'the same signal, after a wait that the corrected code no longer has' => ['waited'];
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

    /** @return iterable<string, array{string, string}> */
    public static function results(): iterable
    {
        foreach (['alone', 'scope', 'group'] as $form) {
            foreach (['NAN', 'a closure', 'an open file'] as $value) {
                yield "{$value}, {$form}" => [$form, $value];
            }
        }
    }

    /** The activity has run, so its attempt is recorded as failed, and no try of the task runs it again. */
    #[DataProvider('results')]
    public function testAResultThatNoPayloadCanHoldIsAFailedAttempt(string $form, string $value): void
    {
        $client = $this->client();
        $client->startWorkflow('result', $this->id, $this->id, [$form, $value]);
        $this->startWorker('argument');
        $this->eventually(fn (): bool => substr_count($this->logged(), "failed\n") >= 3);
        $this->stopWorker();
        $this->startWorker('corrected');
        self::assertStringStartsWith("The activity's result can't be recorded, because a payload can't hold it: ", $client->workflowHandle($this->id)->result(40));
        self::assertSame(1, substr_count($this->logged(), "returned\n"));
    }

    /** @return iterable<string, array{string}> */
    public static function forms(): iterable
    {
        yield 'alone' => ['alone'];
        yield 'in a scope' => ['scope'];
        yield 'in a group' => ['group'];
        yield 'behind another step in a group' => ['second'];
    }

    /** One local activity runs before a step that the Server refuses, and one behind it (.github#1089). */
    #[DataProvider('forms')]
    public function testNoLocalActivityRunsBehindARefusedStep(string $form): void
    {
        $client = $this->client();
        $client->startWorkflow('refused', $this->id, $this->id, [$form]);
        $this->startWorker('refused');
        $this->eventually(fn (): bool => substr_count($this->logged(), "failed\n") >= 3);
        self::assertSame(1, substr_count($this->logged(), "charged\n"));

        $this->stopWorker();
        $this->startWorker('corrected');
        self::assertSame('done', $client->workflowHandle($this->id)->result(40));
        self::assertSame(2, substr_count($this->logged(), "charged\n"));
    }

    private static function ignoringErrors(callable $step): void
    {
        try {
            $step();
        } catch (\Throwable) {
        }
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
                        'argument' => self::ignoringErrors(static fn (): mixed => $context->activity('charge', [NAN])),
                        default => null,
                    };

                    return $receipt;
                });
                $worker->declareSignal($type, 'go');
            }
            $worker->registerWorkflow('result', static function (WorkflowContext $context, string $form, string $value) use ($code): string {
                $options = ['retry_policy' => ['max_attempts' => 3, 'backoff_seconds' => [0]]];
                try {
                    match ($form) {
                        'scope' => $context->cancellationScope(static fn (): mixed => $context->localActivity('return', [$value], $options)),
                        'group' => $context->all([static fn (): mixed => $context->localActivity('return', [$value], $options), $context->deferTimer(1)]),
                        default => $context->localActivity('return', [$value], $options),
                    };
                    $said = 'nothing failed';
                } catch (ActivityFailed $failure) {
                    $said = $failure->getMessage();
                }
                $code === 'argument' && $context->activity('charge', [NAN]);

                return $said;
            });
            $worker->registerWorkflow('refused', static function (WorkflowContext $context, string $form) use ($code): string {
                $context->localActivity('charge');
                $context->upsertSearchAttributes(['Note' => str_repeat('x', $code === 'refused' ? 2049 : 1)]);
                match ($form) {
                    'scope' => $context->cancellationScope(static fn (): mixed => $context->localActivity('charge')),
                    'group' => $context->all([static fn (): mixed => $context->localActivity('charge'), $context->deferTimer(1)]),
                    'second' => $context->all([$context->deferTimer(1), static fn (): mixed => $context->localActivity('charge')]),
                    default => $context->localActivity('charge'),
                };

                return 'done';
            });
            $worker->registerActivity('return', static function (ActivityContext $context, string $value) use ($file): mixed {
                file_put_contents($file, "returned\n", FILE_APPEND);

                return match ($value) {
                    'NAN' => NAN,
                    'a closure' => static fn (): string => 'a function',
                    default => fopen('php://memory', 'r'),
                };
            });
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
