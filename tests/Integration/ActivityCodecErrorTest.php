<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityCodecError;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\AvroDecodeLimitsTest;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** An activity's result or heartbeat can't be encoded. The activity has run, so it isn't tried again, and the workflow gets the error (durable-workflow/.github#1058). */
final class ActivityCodecErrorTest extends TestCase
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

    /** @return iterable<string, array{string, bool, bool, string}> */
    public static function heartbeats(): iterable
    {
        foreach (self::places() as $place => [$local, $processes]) {
            foreach (['NAN' => 'non_finite_float', 'nested too deep' => 'nesting_limit_exceeded', 'a closure' => 'unsupported_value_type'] as $value => $why) {
                yield "{$value}, {$place}" => [$value, $local, $processes, "The heartbeat's details can't be sent, because a payload can't hold them: {$why}"];
            }
            yield "17 levels, {$place}" => ['17 levels', $local, $processes, "The heartbeat's details can't be sent, because they nest more than 16 levels deep."];
        }
    }

    #[DataProvider('heartbeats')]
    public function testAHeartbeatEndsAnActivityThatDoesNotCatchTheError(string $value, bool $local, bool $processes, string $message): void
    {
        $this->startWorker($processes, false);
        $answer = $this->client(false)->startWorkflow('caller', $this->id, $this->id, ['heartbeat', $value, $local])->result(40);
        self::assertSame(['ActivityCodecError', 'went on'], [$answer['type'], $answer['next']]);
        self::assertStringStartsWith($message, $answer['message']);
        self::assertSame("sent\n", file_get_contents($this->log));
    }

    #[DataProvider('places')]
    public function testAHeartbeatMayNest16Levels(bool $local, bool $processes): void
    {
        $this->startWorker($processes, false);
        self::assertSame(['returned' => 'finished'], $this->client(false)->startWorkflow('caller', $this->id, $this->id, ['heartbeat', '16 levels', $local])->result(40));
    }

    /** @return iterable<string, array{string, string, bool, string}> */
    public static function refusals(): iterable
    {
        foreach (['heartbeat' => "sent\n", 'catch-refusal' => "caught\n"] as $activity => $log) {
            foreach (['' => 'caller', ', local in a group' => 'group'] as $place => $workflow) {
                yield "{$activity}{$place}" => [$workflow, $activity, false, $log];
                yield "{$activity}{$place}, in a process of its own" => [$workflow, $activity, true, $log];
            }
        }
    }

    /** PHP can encode these details, but the Server refuses them for good. */
    #[DataProvider('refusals')]
    public function testDetailsThatTheServerRefusesAreTheSameError(string $workflow, string $activity, bool $processes, string $log): void
    {
        $this->startWorker($processes, false);
        $answer = $this->client(false)->startWorkflow($workflow, $this->id, $this->id, [$activity, 'too large for the Server'])->result(40);
        if ($activity === 'heartbeat') {
            self::assertSame(['ActivityCodecError', 'went on'], [$answer['type'], $answer['next']]);
            self::assertStringStartsWith("The Server refuses the heartbeat's details: ", $answer['message']);
        } else {
            self::assertSame(['returned' => 'finished'], $answer);
        }
        self::assertSame($log, file_get_contents($this->log));
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function places(): iterable
    {
        yield 'in the worker' => [false, false];
        yield 'in a process of its own' => [false, true];
        yield 'local, in the worker' => [true, false];
        yield 'local, in a process of its own' => [true, true];
    }

    /** A local one goes on for longer than the lease of its workflow task, which live-tests.sh sets to 10 seconds. */
    #[DataProvider('places')]
    public function testAnActivityThatCatchesTheErrorGoesOn(bool $local, bool $processes): void
    {
        $this->startWorker($processes, false);
        $answer = $this->client(false)->startWorkflow('caller', $this->id, $this->id, ['catch', $local ? '12' : '1', $local])->result(60);
        self::assertSame(['returned' => 'finished'], $answer);
        self::assertSame("caught\n", file_get_contents($this->log));
    }

    /** The heartbeat that failed isn't a checkpoint: the next attempt gets the one before it. */
    #[DataProvider('processes')]
    public function testTheNextAttemptGetsTheLastCheckpointThatWasSent(bool $processes): void
    {
        $this->startWorker($processes, false);
        $answer = $this->client(false)->startWorkflow('caller', $this->id, $this->id, ['resume', ''])->result(40);
        self::assertSame(['returned' => ['step' => 1]], $answer);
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

    private static function value(string $name): mixed
    {
        return match ($name) {
            'nested too deep' => AvroDecodeLimitsTest::nested(AvroPayloadCodec::MAX_DEPTH + 1),
            'too many values' => array_fill(0, AvroPayloadCodec::DEFAULT_MAX_VALUES, null),
            'NAN' => NAN,
            // The details themselves are the first level.
            '16 levels' => AvroDecodeLimitsTest::nested(15),
            '17 levels' => AvroDecodeLimitsTest::nested(16),
            'too large for the Server' => str_repeat('x', 3_000_000),
            default => static fn (): string => 'a closure',
        };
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
            $worker->registerWorkflow('caller', static function (WorkflowContext $context, string $activity, string $value, bool $local = false): array {
                try {
                    return ['returned' => $local ? $context->localActivity($activity, [$value]) : $context->activity($activity, [$value])];
                } catch (ActivityFailed $failure) {
                    return ['type' => $failure->failureType, 'message' => $failure->getMessage(), 'next' => $context->activity('next')];
                }
            });
            $worker->registerWorkflow('group', static function (WorkflowContext $context, string $activity, string $value): array {
                try {
                    return ['returned' => $context->all([static fn () => $context->localActivity($activity, [$value])])[0]];
                } catch (ActivityFailed $failure) {
                    return ['type' => $failure->failureType, 'message' => $failure->getMessage(), 'next' => $context->activity('next')];
                }
            });
            $worker->registerActivity('next', static fn (ActivityContext $context): string => 'went on');
            $worker->registerActivity('return', static function (ActivityContext $context, string $value) use ($file): mixed {
                file_put_contents($file, "returned\n", FILE_APPEND);

                return self::value($value);
            });
            $worker->registerActivity('heartbeat', static function (ActivityContext $context, string $value) use ($file): string {
                file_put_contents($file, "sent\n", FILE_APPEND);
                $context->heartbeat(['step' => self::value($value)]);

                return 'finished';
            });
            $worker->registerActivity('catch', static function (ActivityContext $context, string $seconds) use ($file): string {
                try {
                    $context->heartbeat(['step' => NAN]);
                } catch (ActivityCodecError) {
                    file_put_contents($file, "caught\n", FILE_APPEND);
                }
                sleep((int) $seconds);
                $context->heartbeat(['step' => 1]);

                return 'finished';
            });
            $worker->registerActivity('catch-refusal', static function (ActivityContext $context, string $value) use ($file): string {
                try {
                    $context->heartbeat(['step' => self::value($value)]);
                } catch (ActivityCodecError) {
                    file_put_contents($file, "caught\n", FILE_APPEND);
                }
                $context->heartbeat(['step' => 1]);

                return 'finished';
            });
            $worker->registerActivity('resume', static function (ActivityContext $context): mixed {
                if ($context->attemptNumber > 1) {
                    return $context->lastHeartbeatDetails();
                }
                $context->heartbeat(['step' => 1]);
                try {
                    $context->heartbeat(['step' => static fn (): int => 2]);
                } catch (ActivityCodecError) {
                }
                throw new \RuntimeException('try again');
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
