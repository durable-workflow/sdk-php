<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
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
            set_error_handler(static fn (int $level, string $message): bool => throw new \ErrorException($message, 0, $level));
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

    /** @return iterable<string, array{list<array<string, mixed>>, list<string>}> */
    public static function warningsOfAFinallyBlock(): iterable
    {
        $scheduled = ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => 1, 'delay_seconds' => 30]];
        yield 'first task' => [[], ['from the code']];
        yield 'later task' => [[$scheduled], ['from the code']];
        yield 'replay that fails' => [[['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 1, 'activity_type' => 'other']]], ['from the code']];
        yield 'the workflow gets there' => [[$scheduled, ['event_type' => 'TimerFired', 'payload' => ['sequence' => 1, 'delay_seconds' => 30]]],
            ['from the code', 'Undefined variable $booking']];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param list<string> $expected
     */
    #[DataProvider('warningsOfAFinallyBlock')]
    public function testAFinallyBlockWarnsOnlyWhenTheWorkflowGetsThere(array $history, array $expected): void
    {
        $seen = [];
        set_error_handler(static function (int $level, string $message) use (&$seen): bool {
            $seen[] = $message;

            return true;
        });
        try {
            (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): void {
                trigger_error('from the code', E_USER_WARNING);
                try {
                    $context->sleep(30);
                } finally {
                    $name = $booking;
                }
            }, $history, [], 'cleanup-queue');
        } catch (NonDeterministicWorkflow) {
        } finally {
            trigger_error('after the replay', E_USER_WARNING);
            restore_error_handler();
        }

        self::assertSame([...$expected, 'after the replay'], $seen);
    }

    /** @return iterable<string, array{\Closure(WorkflowContext): mixed}> */
    public static function blocksOfAGenerator(): iterable
    {
        yield 'fails' => [static fn (): int => intdiv(1, 0)];
        yield 'starts an activity' => [static fn (WorkflowContext $context): mixed => $context->activity('extra')];
        yield 'starts a timer' => [static fn (WorkflowContext $context): mixed => $context->sleep(1)];
        yield 'awaits a started step' => [static fn (): mixed => self::handle()->await()];
        yield 'cancels a started step' => [static fn (): mixed => self::handle()->cancel()];
    }

    /**
     * Two objects that keep their own generator end with the replay of their run. So their `finally` blocks can't run while
     * another run is active (#1019).
     *
     * @param \Closure(WorkflowContext): mixed $block
     */
    #[DataProvider('blocksOfAGenerator')]
    public function testObjectsThatKeepTheirGeneratorEndWithTheReplay(\Closure $block): void
    {
        $ran = 0;
        $keeper = static function (WorkflowContext $context) use ($block, &$ran): object { return new class($context, $block, $ran) {
            private ?\Generator $open = null;

            public function __construct(private WorkflowContext $context, private \Closure $block, private int &$ran)
            {
            }

            public function next(): mixed
            {
                $this->open ??= $this->rows();
                $this->open->next();

                return $this->open->current();
            }

            private function rows(): \Generator
            {
                try {
                    yield 1;
                    yield 2;
                } finally {
                    ++$this->ran;
                    ($this->block)($this->context);
                }
            }
        }; };
        $replayer = new Replayer(new AvroPayloadCodec());
        $waiting = $replayer->replay(static function (WorkflowContext $context) use ($keeper): void {
            $first = $keeper($context);
            $second = $keeper($context);
            $first->next();
            $second->next();
            $context->sleep(30);
        }, [], [], 'cleanup-queue');
        self::assertSame(2, $ran, 'The blocks would run while another run is active. Two errors in its Fiber can crash PHP.');
        $other = $replayer->replay(static function (WorkflowContext $context): mixed {
            gc_collect_cycles(); // PHP does that by itself at any place.

            return $context->activity('work');
        }, [], [], 'cleanup-queue');

        self::assertSame(['start_timer'], array_column($waiting->commands, 'type'));
        self::assertSame(['work'], array_column($other->commands, 'activity_type'));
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
