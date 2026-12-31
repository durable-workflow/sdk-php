<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\AvroDecodeLimitsTest;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** The activity has run, so it isn't tried again, and the workflow gets the error (durable-workflow/.github#1058). */
final class ActivityResultThatNoPayloadHoldsTest extends TestCase
{
    private string $id;
    private string $log = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->id = 'activity-result-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'result');
    }

    protected function tearDown(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
        if ($this->log !== '') {
            unlink($this->log);
        }
    }

    /** @return iterable<string, array{string, bool, bool, string}> */
    public static function results(): iterable
    {
        foreach ([false, true] as $processes) {
            foreach (['a closure' => 'unsupported_value_type', 'nested too deep' => 'nesting_limit_exceeded', 'too many values' => 'avro_value_limit_exceeded'] as $value => $why) {
                yield $value.($processes ? ', in a process of its own' : '') => [$value, $processes, false, "The activity's result can't be recorded, because a payload can't hold it: {$why}"];
            }
            yield 'a closure, encrypted'.($processes ? ', in a process of its own' : '') => ['a closure', $processes, true, 'Protected activity task failed.'];
        }
    }

    #[DataProvider('results')]
    public function testItRunsOnceAndTheWorkflowGoesOn(string $value, bool $processes, bool $encrypted, string $message): void
    {
        $this->startWorker($processes, $encrypted);
        $answer = $this->client($encrypted)->startWorkflow('caller', $this->id, $this->id, ['return', $value])->result(40);
        self::assertSame(['ActivityCodecError', 'went on'], [$answer['type'], $answer['next']]);
        self::assertStringStartsWith($message, $answer['message']);
        self::assertSame("returned\n", file_get_contents($this->log));
    }

    /** @return iterable<string, array{bool}> */
    public static function processes(): iterable
    {
        yield 'in the worker' => [false];
        yield 'in a process of its own' => [true];
    }

    /** What the activity's own code throws is tried again, even if a codec threw it. */
    #[DataProvider('processes')]
    public function testACodecErrorOfItsOwnCodeIsTriedAgain(bool $processes): void
    {
        $this->startWorker($processes, false);
        self::assertSame('second attempt', $this->client(false)->startWorkflow('caller', $this->id, $this->id, ['decode', ''])->result(40)['returned']);
        self::assertSame("decoded\ndecoded\n", file_get_contents($this->log));
    }

    private function client(bool $encrypted): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client',
            workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker',
            payloadProtection: $encrypted ? new PayloadProtection(['key' => str_repeat('k', 32)], 'key') : null);
    }

    private function startWorker(bool $processes, bool $encrypted): void
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;

            return;
        }
        try {
            $worker = new Worker($this->client($encrypted), $this->id, activityProcesses: $processes);
            $worker->registerWorkflow('caller', static function (WorkflowContext $context, string $activity, string $value): array {
                try {
                    return ['returned' => $context->activity($activity, [$value])];
                } catch (ActivityFailed $failure) {
                    return ['type' => $failure->failureType, 'message' => $failure->getMessage(), 'next' => $context->activity('next')];
                }
            });
            $worker->registerActivity('next', static fn (ActivityContext $context): string => 'went on');
            $worker->registerActivity('return', static function (ActivityContext $context, string $value) use ($file): mixed {
                file_put_contents($file, "returned\n", FILE_APPEND);

                return match ($value) {
                    'nested too deep' => AvroDecodeLimitsTest::nested(AvroPayloadCodec::MAX_DEPTH + 1),
                    'too many values' => array_fill(0, AvroPayloadCodec::DEFAULT_MAX_VALUES, null),
                    default => static fn (): string => 'a closure',
                };
            });
            $worker->registerActivity('decode', static function (ActivityContext $context) use ($file): string {
                file_put_contents($file, "decoded\n", FILE_APPEND);
                $context->attemptNumber === 1 && (new AvroPayloadCodec())->decode('not a payload');

                return 'second attempt';
            });
            $worker->run();
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }
}
