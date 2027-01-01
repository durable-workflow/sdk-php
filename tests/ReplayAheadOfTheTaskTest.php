<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\ReplayRegressionFixture;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use Fiber;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;
use Throwable;

/**
 * After an activity, the worker replays the run ahead of its workflow task and sends the next steps with the result.
 * That replay may send less than the task would, but never anything else, and it never shows the workflow an error
 * that the task doesn't give. A saga compensated because of such an error, although nothing had failed (sdk-php#826).
 */
final class ReplayAheadOfTheTaskTest extends TestCase
{
    /** Public calls of WorkflowContext that ask nothing of the Server or the worker. */
    private const NOT_STEPS = ['__construct', 'replayState', 'isReplaying', 'logger', 'scheduleOrigin', 'saga', 'cancellationShield',
        'isCancellationRequested', 'throwIfCancellationRequested', 'cancellationContext', 'signals', 'updates', 'messageStream',
        'hasPendingMessageStreamMessages', 'messageStreamCursor', 'recordMessageStreamWait', 'consumeMessageStreamMessages',
        'messageStreamCursorAcknowledgements', 'messageStreamPendingWaits', 'awaitChildWorkflow'];

    /** @return array<string, callable(WorkflowContext): mixed> every kind of step, by the call that starts it */
    private static function steps(): array
    {
        return [
            'activity' => static fn (WorkflowContext $c): mixed => $c->activity('next'),
            'localActivity' => static fn (WorkflowContext $c): mixed => $c->localActivity('next'),
            'localActivity in all' => static fn (WorkflowContext $c): mixed => $c->all([static fn (): mixed => $c->localActivity('next')]),
            'serviceOperation' => static fn (WorkflowContext $c): mixed => $c->serviceOperation('endpoint', 'service', 'operation'),
            'cancellationScope' => static fn (WorkflowContext $c): mixed => $c->cancellationScope(static fn (): mixed => $c->activity('next')),
            'cancellationScope that is cancelled' => static fn (WorkflowContext $c): mixed => $c->cancellationScope(
                static function (CancellationScope $scope) use ($c): void {
                    $scope->cancel();
                    $c->sleep(5);
                }),
            'cancellationScope in a shield' => static fn (WorkflowContext $c): mixed => $c->cancellationShield(
                static fn (): mixed => $c->cancellationScope(static fn (): mixed => $c->activity('next'))),
            'appendWorkflowStream' => static fn (WorkflowContext $c): mixed => $c->appendWorkflowStream('stream', [new WorkflowStreamAppendItem('chunk')]),
            'closeWorkflowStream' => static fn (WorkflowContext $c): mixed => $c->closeWorkflowStream('stream'),
            'errorWorkflowStream' => static fn (WorkflowContext $c): mixed => $c->errorWorkflowStream('stream', 'broken'),
            'sleep' => static fn (WorkflowContext $c): mixed => $c->sleep(5),
            'waitCondition' => static fn (WorkflowContext $c): mixed => $c->waitCondition(static fn (): bool => false, 'key', 5),
            'waitCondition that is true' => static fn (WorkflowContext $c): mixed => $c->waitCondition(static fn (): bool => true, 'key'),
            'deferCondition' => static fn (WorkflowContext $c): mixed => $c->all([$c->deferCondition(static fn (): bool => false, 'key')]),
            'childWorkflow' => static fn (WorkflowContext $c): mixed => $c->childWorkflow('child'),
            'startChildWorkflow' => static fn (WorkflowContext $c): mixed => $c->startChildWorkflow('child'),
            'signalExternalWorkflow' => static fn (WorkflowContext $c): mixed => $c->signalExternalWorkflow('other', 'signal'),
            'deferActivity' => static fn (WorkflowContext $c): mixed => $c->all([$c->deferActivity('one'), $c->deferActivity('two')]),
            'deferTimer' => static fn (WorkflowContext $c): mixed => $c->all([$c->deferTimer(5)]),
            'deferChildWorkflow' => static fn (WorkflowContext $c): mixed => $c->all([$c->deferChildWorkflow('child')]),
            'all' => static fn (WorkflowContext $c): mixed => $c->all([static fn (): mixed => $c->activity('one')]),
            'parallel' => static fn (WorkflowContext $c): mixed => $c->parallel([static fn (): mixed => $c->activity('one')]),
            'select' => static fn (WorkflowContext $c): mixed => $c->select([$c->deferActivity('one'), $c->deferTimer(5)]),
            'sideEffect' => static fn (WorkflowContext $c): mixed => $c->sideEffect(static fn (): int => 1),
            'historyBudget' => static fn (WorkflowContext $c): mixed => $c->historyBudget(),
            'getVersion' => static fn (WorkflowContext $c): mixed => $c->getVersion('change', 1, 2),
            'patched' => static fn (WorkflowContext $c): mixed => $c->patched('change'),
            'deprecatePatch' => static fn (WorkflowContext $c): mixed => $c->deprecatePatch('change'),
            'continueAsNew' => static fn (WorkflowContext $c): mixed => $c->continueAsNew(),
            'continueAsNew on another build' => static fn (WorkflowContext $c): mixed => $c->continueAsNew(targetBuild: ContinueAsNewTargetBuild::Promoted),
            'upsertSearchAttributes' => static fn (WorkflowContext $c): mixed => $c->upsertSearchAttributes(['key' => 'value']),
            'upsertMemo' => static fn (WorkflowContext $c): mixed => $c->upsertMemo(['key' => 'value']),
            'replayNow' => static fn (WorkflowContext $c): mixed => $c->activity('next', [$c->replayNow()->format('U')]),
        ];
    }

    public function testEveryPublicCallIsCovered(): void
    {
        $covered = array_map(static fn (string $name): string => explode(' ', $name)[0], array_keys(self::steps()));
        foreach ((new ReflectionClass(WorkflowContext::class))->getMethods(ReflectionMethod::IS_PUBLIC) as $method) {
            if (!str_contains((string) $method->getDocComment(), '@internal') && !in_array($method->getName(), self::NOT_STEPS, true)) {
                self::assertContains($method->getName(), $covered, "Add WorkflowContext::{$method->getName()}() to the steps of this test.");
            }
        }
    }

    /** The result of the cleanup's first activity has no time yet, so only the task can say how much is left. */
    public function testItEndsAtRemainingInACleanup(): void
    {
        $codec = new AvroPayloadCodec();
        $recorded = json_decode((string) file_get_contents(__DIR__.'/fixtures/replay-clock/sdk-3.79.0.json'), true, flags: JSON_THROW_ON_ERROR)['cleanup in a cancelled run'];
        $start = $recorded[0]['payload'];
        $delivered = (int) array_search('CooperativeCancellationDelivered', array_column($recorded, 'type'), true);
        $history = array_slice($recorded, 0, $delivered + 1);
        $step = ['activity_execution_id' => 'first', 'activity_type' => 'first', 'sequence' => $history[$delivered]['payload']['sequence'] + 1];
        $time = $history[$delivered]['recorded_at'];
        $ended = static fn (?string $time): array => [...$history,
            ['id' => 'scheduled', 'sequence' => $delivered + 2, 'type' => 'ActivityScheduled', 'recorded_at' => $history[$delivered]['recorded_at'], 'payload' => $step],
            ['id' => $time === null ? null : 'ended', 'sequence' => $delivered + 3, 'type' => 'ActivityCompleted', 'recorded_at' => $time,
                'payload' => [...$step, 'result' => $codec->envelope('done'), 'payload_codec' => 'avro']]];
        $workflow = static function (WorkflowContext $context): void {
            try {
                $context->sleep(600);
            } catch (WorkflowCancelled $cancelled) {
                $context->cancellationShield(static function () use ($context, $cancelled): void {
                    $context->activity('first');
                    try {
                        $left = $cancelled->context?->remaining();
                    } catch (Throwable) {
                        $context->activity('another way');
                    }
                    $context->activity('next', [$left ?? null]);
                });
            }
        };
        $next = static fn (?string $time, bool $ahead): array => array_column((new Replayer($codec))->replay($workflow, $ended($time), [], 'queue',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'cleanup', 'run_id' => $start['workflow_run_id']], allowNewSideEffects: !$ahead)->commands, 'activity_type');

        self::assertSame([], $next(null, true));
        self::assertSame(['next'], $next($time, false));
    }

    /** @return iterable<string, array{callable(WorkflowContext): mixed, string}> */
    public static function stepsInEveryPlace(): iterable
    {
        foreach (self::steps() as $name => $step) {
            foreach (['saga', 'catch', 'finally', 'plain'] as $place) {
                yield "{$name}, {$place}" => [$step, $place];
            }
        }
    }

    /** @param callable(WorkflowContext): mixed $step */
    #[DataProvider('stepsInEveryPlace')]
    public function testItSendsTheStartOfWhatTheTaskSends(callable $step, string $place): void
    {
        /** @var list<string> $seen what the workflow noticed while its code ran; code that a dropped Fiber unwinds doesn't count */
        $seen = [];
        $workflow = static function (WorkflowContext $c) use ($step, $place, &$seen): mixed {
            $note = static function (string $what) use (&$seen): void {
                if (Fiber::getCurrent() !== null) {
                    $seen[] = $what;
                }
            };
            $forward = static function () use ($c, $step, $note): string {
                try {
                    $step($c);
                } catch (Throwable $error) {
                    $note($error::class.': '.$error->getMessage());
                    throw $error;
                }
                $note('went on');
                $c->activity('last');

                return 'done';
            };
            if ($place === 'saga') {
                return $c->saga()->run(static function (Saga $saga) use ($c, $forward): string {
                    $c->activity('book');
                    $saga->addCompensation('unbook');

                    return $forward();
                });
            }
            $c->activity('book');
            if ($place === 'plain') {
                return $forward();
            }
            try {
                return $forward();
            } catch (Throwable $error) {
                if ($place === 'finally') {
                    throw $error;
                }

                return $c->activity('undo');
            } finally {
                if ($place === 'finally') {
                    $c->activity('cleanup');
                }
            }
        };

        $history = self::afterOneActivity();
        [$ahead, $seenAhead] = self::observe($seen, static fn (): array => self::ahead($workflow, $history, []));
        [$task, $seenByTask] = self::observe($seen, static fn (): array => self::task($workflow, $history, []));

        self::assertSame([], preg_grep('/: /', $seenByTask), 'The task itself has to get through this step.');
        self::assertSame(array_slice($task, 0, count($ahead)), $ahead);
        self::assertSame(array_slice($seenByTask, 0, count($seenAhead)), $seenAhead);
    }

    public function testItStillSendsTheOrdinaryNextStep(): void
    {
        $workflow = static function (WorkflowContext $c): mixed {
            $c->activity('book');

            return $c->activity('next');
        };

        self::assertSame(['schedule_activity'], array_column(self::ahead($workflow, self::afterOneActivity(), []), 'type'));
    }

    /** Every recorded history, cut after each finished activity, as if the worker had just run it. */
    public function testItSendsTheStartOfWhatTheTaskSendsForEveryRecordedHistory(): void
    {
        $workflowOf = new ReflectionMethod(ReplayRegressionFixture::class, 'workflow');
        $compared = $sent = 0;
        foreach (glob(__DIR__.'/fixtures/replay-regressions/*.json') ?: [] as $path) {
            $fixture = json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
            $history = $fixture['history'] ?? null;
            $input = $fixture['workflow']['input'] ?? [];
            if (!is_array($history) || !array_is_list($history) || !is_array($input)) {
                continue;
            }
            foreach ($history as $index => $event) {
                if (!is_array($event) || ($event['event_type'] ?? null) !== 'ActivityCompleted') {
                    continue;
                }
                $prefix = array_slice($history, 0, $index + 1);
                try {
                    $workflowOf->invoke(null, $fixture['workflow']['type']);
                } catch (Throwable) {
                    continue 2; // This workflow lives in a scenario of its own.
                }
                // Each replay needs its own workflow: some of them keep state between two runs.
                $ahead = self::ahead($workflowOf->invoke(null, $fixture['workflow']['type']), $prefix, $input);
                try {
                    $task = self::task($workflowOf->invoke(null, $fixture['workflow']['type']), $prefix, $input);
                } catch (Throwable $error) {
                    self::assertSame([], $ahead, basename($path)." after event {$index}, where the task fails: {$error->getMessage()}");
                    continue;
                }
                self::assertSame(array_slice($task, 0, count($ahead)), $ahead, basename($path)." after event {$index}");
                ++$compared;
                $sent += $ahead === [] ? 0 : 1;
            }
        }

        self::assertGreaterThan(20, $compared);
        self::assertGreaterThan(5, $sent);
    }

    /**
     * @param list<string> $seen
     * @param callable(): list<array<string, mixed>> $replay
     * @return array{list<array<string, mixed>>, list<string>}
     */
    private static function observe(array &$seen, callable $replay): array
    {
        $seen = [];
        $commands = $replay();
        $noticed = $seen;
        $seen = [];

        return [$commands, $noticed];
    }

    /**
     * What Worker::speculateActivityContinuationV2() sends: the last event has no ID and no time, and an error sends nothing.
     *
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @return list<array<string, mixed>>
     */
    private static function ahead(callable $workflow, array $history, array $input): array
    {
        $last = array_key_last($history);
        $history[$last] = ['id' => null, 'recorded_at' => null] + $history[$last];
        $replayer = new Replayer(new AvroPayloadCodec());
        try {
            $replay = $replayer->replay($workflow, $history, $input, 'queue',
                ['workflow_type' => 'workflow', 'workflow_id' => 'workflow', 'run_id' => 'run', 'cancel_requested' => false], allowNewSideEffects: false);
        } catch (Throwable) {
            return [];
        }

        return $replay->terminalFailure !== null || $replay->messageStreamCursors !== []
            || $replay->messageStreamWaits !== [] ? [] : $replay->commands;
    }

    /**
     * What the workflow task sends on a worker with everything enabled.
     *
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @return list<array<string, mixed>>
     */
    private static function task(callable $workflow, array $history, array $input): array
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, $input, 'queue',
            ['workflow_type' => 'workflow', 'workflow_id' => 'workflow', 'run_id' => 'run', 'cancel_requested' => false],
            static fn (string $type): array => ['outcome' => 'completed', 'result' => "local {$type}", 'attempts' => []])->commands;
    }

    /** @return list<array<string, mixed>> */
    private static function afterOneActivity(): array
    {
        $activity = ['sequence' => 1, 'activity_type' => 'book', 'activity_execution_id' => 'execution-1', 'activity_attempt_id' => 'attempt-1'];

        return [
            self::event(1, 'WorkflowStarted', ['workflow_run_id' => 'run']),
            self::event(2, 'ActivityScheduled', $activity),
            self::event(3, 'ActivityStarted', $activity),
            self::event(4, 'ActivityCompleted', $activity + ['result' => (new AvroPayloadCodec())->envelope('booked'), 'payload_codec' => 'avro']),
        ];
    }

    /** @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['id' => "event-{$sequence}", 'sequence' => $sequence, 'event_type' => $type, 'payload' => $payload,
            'recorded_at' => "2026-12-22T10:00:0{$sequence}.000000Z"];
    }
}
