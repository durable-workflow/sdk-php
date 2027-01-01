<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Worker\DeferredWorkflowOperation;
use DurableWorkflow\Worker\DurableOperationHandle;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowCommand;
use DurableWorkflow\Worker\WorkflowContext;
use Fiber;
use FiberError;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use PHPUnit\Framework\TestCase;
use WeakReference;

final class FinallyCleanupTest extends TestCase
{
    /** @return iterable<string, array{string}> */
    public static function cleanupKinds(): iterable
    {
        foreach (['activity', 'timer', 'memo', 'handle-await', 'handle-cancel'] as $kind) {
            yield $kind => [$kind];
        }
    }

    #[DataProvider('cleanupKinds')]
    public function testGarbageCollectionDoesNotEmitCleanupOrRetainFibers(string $kind): void
    {
        $reference = null;
        $afterCleanup = false;
        $result = (new Replayer(new AvroPayloadCodec()))->replay(
            static function (WorkflowContext $context) use ($kind, &$reference, &$afterCleanup): void {
                $reference = WeakReference::create(Fiber::getCurrent());
                try {
                    $context->sleep(1);
                } finally {
                    match ($kind) {
                        'activity' => $context->activity('cleanup'),
                        'timer' => $context->sleep(2),
                        'memo' => $context->upsertMemo(['cleaned' => true]),
                        'handle-await' => self::handle()->await(),
                        'handle-cancel' => self::handle()->cancel(),
                    };
                    $afterCleanup = true;
                }
            },
            [],
            [],
            'cleanup-queue',
        );

        self::assertSame(['start_timer'], array_column($result->commands, 'type'));
        gc_collect_cycles();
        self::assertFalse($afterCleanup);
        self::assertNull($reference->get());
        self::assertNull($result->terminalFailure);
    }

    /** @return iterable<string, array{\Closure(mixed): mixed}> */
    public static function errorsInAFinallyBlock(): iterable
    {
        yield 'exception' => [static fn (mixed $value): mixed => $value ?? throw new \DomainException('mine')];
        yield 'error' => [static fn (mixed $value): mixed => $value->format('Y')];
        yield 'warning as an exception' => [static function (mixed $value): mixed {
            set_error_handler(static fn (int $level, string $message): never => throw new \ErrorException($message, 0, $level));
            try {
                return $value->year;
            } finally {
                restore_error_handler();
            }
        }];
    }

    /** PHP runs the block when the replay ends, and the value isn't there yet. The run only waits, so the error isn't its own. */
    #[DataProvider('errorsInAFinallyBlock')]
    public function testAnErrorInAFinallyBlockDoesNotCountWhileTheWorkflowWaits(\Closure $use): void
    {
        $codec = new AvroPayloadCodec();
        $ran = 0;
        $workflow = static function (WorkflowContext $context) use ($use, &$ran): string {
            $context->activity('first');
            $value = null;
            try {
                $context->sleep(30);
                $value = new class extends \DateTimeImmutable { public int $year = 2027; };
            } finally {
                ++$ran;
                $use($value);
            }

            return 'done';
        };
        $history = [
            ['event_type' => 'ActivityCompleted', 'payload' => ['sequence' => 1, 'activity_type' => 'first', 'result' => $codec->envelope(1)]],
            ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => 2, 'delay_seconds' => 30]],
            ['event_type' => 'TimerFired', 'payload' => ['sequence' => 2, 'delay_seconds' => 30]],
        ];
        $commands = static fn (\Closure $workflow, int $events): array => array_column(
            (new Replayer($codec))->replay($workflow, array_slice($history, 0, $events), [], 'cleanup-queue')->commands, 'type');

        self::assertSame(['start_timer'], $commands(static function (WorkflowContext $context) use ($use): void {
            $value = null;
            try {
                $context->sleep(30);
            } finally {
                $use($value);
            }
        }, 0), 'in the first task');
        self::assertSame(['start_timer'], $commands($workflow, 1), 'in a later task');
        self::assertSame(1, $ran);
        self::assertSame(['complete_workflow'], $commands($workflow, 3));
    }

    #[DataProvider('errorsInAFinallyBlock')]
    public function testAnErrorInAFinallyBlockCountsWhenTheWorkflowGetsThere(\Closure $use): void
    {
        $this->expectException(\Throwable::class);
        $this->expectExceptionMessageMatches('/^mine$|on null$/');
        (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context) use ($use): void {
            try {
                $context->sleep(30);
            } finally {
                $use(null);
            }
        }, [
            ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => 1, 'delay_seconds' => 30]],
            ['event_type' => 'TimerFired', 'payload' => ['sequence' => 1, 'delay_seconds' => 30]],
        ], [], 'cleanup-queue');
    }

    /** @return iterable<string, array{bool}> */
    public static function outcomes(): iterable
    {
        yield 'success' => [false];
        yield 'handled failure' => [true];
    }

    #[DataProvider('outcomes')]
    #[RunInSeparateProcess]
    #[PreserveGlobalState(false)]
    public function testActivityTimerAndMemoCleanupColdReplay(bool $fail): void
    {
        $codec = new AvroPayloadCodec();
        $history = [
            ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 1, 'activity_type' => 'work']],
            ['event_type' => $fail ? 'ActivityFailed' : 'ActivityCompleted', 'payload' => [
                'sequence' => 1,
                'activity_type' => 'work',
                'result' => $codec->envelope('success'),
                'message' => 'work failed',
                'exception_type' => 'WorkFailed',
            ]],
            ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 2, 'activity_type' => 'cleanup']],
            ['event_type' => 'ActivityCompleted', 'payload' => [
                'sequence' => 2, 'result' => $codec->envelope('cleaned'),
            ]],
            ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => 3, 'delay_seconds' => 1]],
            ['event_type' => 'TimerFired', 'payload' => ['sequence' => 3, 'delay_seconds' => 1]],
            ['event_type' => 'MemoUpserted', 'payload' => [
                'sequence' => 4, 'entries' => $codec->envelope(['cleanup' => 'cleaned']),
                'merged' => $codec->envelope(['cleanup' => 'cleaned']),
            ]],
        ];
        $workflow = static function (WorkflowContext $context): string {
            try {
                $result = $context->activity('work');
            } catch (ActivityFailed) {
                $result = 'handled';
            } finally {
                $cleanup = $context->activity('cleanup');
                $context->sleep(1);
                $context->upsertMemo(['cleanup' => $cleanup]);
            }

            return $result;
        };

        $result = (new Replayer($codec))->replay($workflow, $history, [], 'cleanup-queue');
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame($fail ? 'handled' : 'success', $codec->decodeEnvelope($result->commands[0]['result']));

        foreach ([
            0 => ['schedule_activity'],
            2 => ['schedule_activity'],
            4 => ['start_timer'],
            6 => ['upsert_memo', 'complete_workflow'],
        ] as $length => $commands) {
            $pending = (new Replayer($codec))->replay($workflow, array_slice($history, 0, $length), [], 'cleanup-queue');
            self::assertSame($commands, array_column($pending->commands, 'type'));
            gc_collect_cycles();
            self::assertNull($pending->terminalFailure);
        }
    }

    public function testOtherFiberErrorsAreNotSwallowed(): void
    {
        $this->expectException(FiberError::class);
        $this->expectExceptionMessage('Cannot resume a fiber that is not suspended');
        (new Replayer(new AvroPayloadCodec()))->replay(
            static fn () => Fiber::getCurrent()->resume(), [], [], 'cleanup-queue',
        );
    }

    private static function handle(): DurableOperationHandle
    {
        return new DurableOperationHandle(
            'cleanup', 0, 'activity', 'cleanup-id', 1, 1, 'cleanup-group',
            new DeferredWorkflowOperation(WorkflowCommand::activity('cleanup', [])),
            'workflow', 'run',
        );
    }
}
