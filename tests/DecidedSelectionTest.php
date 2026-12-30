<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\DurableOperationCancelled;
use DurableWorkflow\Worker\DurableOperationHandle;
use DurableWorkflow\Worker\ParallelWorkflowCommand;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use Fiber;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A condition that's already true when select() begins wins at once. It is recorded as a wait on its own, and select()
 * starts nothing else (durable-workflow/.github#942).
 */
final class DecidedSelectionTest extends TestCase
{
    public function testAConditionThatHoldsWinsAtOnceAndNothingStarts(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $selection = $context->select(['timer' => $context->deferTimer(20), 'child' => $context->deferChildWorkflow('kid', []),
                'signal' => $context->deferCondition(static fn (): bool => true)]);

            return [$selection->key, $selection->index, $selection->kind, $selection->result(), $selection->succeeded(),
                $selection->winner->await(), array_keys($selection->remaining())];
        }, []);

        self::assertSame(['open_condition_wait', 'resolve_condition_wait', 'complete_workflow'], array_column($result->commands, 'type'));
        self::assertArrayNotHasKey('parallel_group_id', $result->commands[0]);
        self::assertSame(1, $result->commands[1]['sequence']);
        self::assertSame(['signal', 2, 'condition', true, true, true, ['timer', 'child']], self::completed($result));
    }

    public function testTheFirstDecidedMemberInTheListWins(): void
    {
        $workflow = static fn (WorkflowContext $context): array => [
            $context->select(['a' => $context->deferCondition(static fn (): bool => false, 'a'), 'b' => $context->deferCondition(static fn (): bool => true, 'b'),
                'c' => $context->deferCondition(static fn (): bool => true, 'c')])->key,
            $context->select(['expired' => $context->deferCondition(static fn (): bool => false, 'expired', 0),
                'd' => $context->deferCondition(static fn (): bool => true, 'd')])->value,
        ];
        $commands = $this->replay($workflow, [])->commands;
        self::assertSame(['open_condition_wait', 'resolve_condition_wait', 'open_condition_wait'], array_column($commands, 'type'));
        self::assertSame(['b', 'expired'], array_column($commands, 'condition_key'));

        $expired = ['sequence' => 2, 'timer_id' => 't', 'timer_kind' => 'condition_timeout', 'condition_wait_id' => 'wait-2', 'delay_seconds' => 0];
        self::assertSame(['b', false], self::completed($this->replay($workflow, [
            ...self::satisfied(1, $commands[0]), self::opened(2, $commands[2]),
            ['event_type' => 'TimerScheduled', 'payload' => $expired], ['event_type' => 'TimerFired', 'payload' => $expired],
        ])));
    }

    public function testNothingChangesWhenNoConditionHolds(): void
    {
        $commands = $this->replay(static fn (WorkflowContext $context): mixed => $context->select([
            'timer' => $context->deferTimer(20), 'signal' => $context->deferCondition(static fn (): bool => false),
        ])->key, [])->commands;

        self::assertSame(['start_timer', 'open_condition_wait'], array_column($commands, 'type'));
        self::assertSame(['select-calls:1:2', 'select-calls:1:2'], array_column($commands, 'parallel_group_id'));
    }

    public function testAwaitingAMemberThatWasNotStartedStartsItOnce(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $selection = $context->select(['timer' => $context->deferTimer(20), 'signal' => $context->deferCondition(static fn (): bool => true)]);

            return [$selection->key, $selection->handles['timer']->await(), $selection->handles['timer']->await()];
        };
        $started = $this->replay($workflow, [])->commands;
        self::assertSame(['open_condition_wait', 'resolve_condition_wait', 'start_timer'], array_column($started, 'type'));
        self::assertArrayNotHasKey('parallel_group_id', $started[2]);

        $timer = ['sequence' => 2, 'timer_id' => 't', 'delay_seconds' => 20];
        self::assertSame(['signal', null, null], self::completed($this->replay($workflow, [...self::satisfied(1, $started[0]),
            ['event_type' => 'TimerScheduled', 'payload' => $timer], ['event_type' => 'TimerFired', 'payload' => $timer],
        ])));
    }

    /** The end of the condition's wait is recorded, so the race is over. The cancellation belongs to a later step, wherever it stands in history. */
    #[DataProvider('requestPlaces')]
    public function testACancellationDoesNotGoBackToARaceThatIsDecided(int $before): void
    {
        $workflow = static function (WorkflowContext $context): void {
            $context->select(['signal' => $context->deferCondition(static fn (): bool => true), 'timer' => $context->deferTimer(20)])->handles['timer']->await();
            $context->sleep(60);
        };
        $timer = ['sequence' => 2, 'timer_id' => 't', 'delay_seconds' => 20];
        $history = [...self::satisfied(1, $this->replay($workflow, [])->commands[0]),
            ['event_type' => 'TimerScheduled', 'payload' => $timer], ['event_type' => 'TimerFired', 'payload' => $timer]];
        $history[1]['payload']['history_sequence'] = 1; // a worker ended the wait
        array_splice($history, $before, 0, [['event_type' => 'CooperativeCancellationRequested', 'timestamp' => '2099-01-01T00:00:00Z', 'payload' => ['workflow_run_id' => 'run-1',
            'workflow_command_id' => 'request-1', 'reason' => 'stop', 'cleanup_timeout_seconds' => 120, 'cleanup_deadline_at' => '2099-01-01T00:02:00Z']]]);

        $result = $this->replay($workflow, $history);
        self::assertSame([], $result->commands);
        self::assertSame($before < 4 ? 2 : 3, $result->cancellationDelivery?->sequence);
    }

    /** @return iterable<string, array{int}> how many events stand before the request */
    public static function requestPlaces(): iterable
    {
        yield 'before the race' => [0];
        yield 'after the race' => [2];
        yield 'after the timer' => [4];
    }

    public function testCancellingAMemberThatWasNotStartedSendsNothing(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): string {
            $timer = $context->select([$context->deferTimer(20), $context->deferCondition(static fn (): bool => true)])->handles[0];
            $timer->cancel();
            try {
                $timer->await();
            } catch (DurableOperationCancelled) {
                return 'cancelled';
            }

            return 'not cancelled';
        }, []);

        self::assertSame('cancelled', self::completed($result));
    }

    /** The workflow goes on in the task that finds the condition true, and sees the same later. */
    /** The Server records nothing for it, so the command would come with every task, and in a cancelled run each one brings another task. */
    public function testCancellingALoserThatHasEndedSendsNothing(): void
    {
        $run = json_decode((string) file_get_contents(__DIR__.'/fixtures/ended-loser.json'), true, flags: JSON_THROW_ON_ERROR);
        $history = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history']);
        $workflow = static function (WorkflowContext $context): string {
            $selection = $context->select(['a' => $context->deferActivity('quick'), 'b' => $context->deferTimer(2)]);
            $context->sleep(3);
            $selection->handles['b']->cancel();

            return $context->cancellationShield(static fn (): string => $context->activity('die', [],
                ['retry_policy' => ['max_attempts' => 3, 'backoff_seconds' => [1, 2]]]));
        };
        $commands = [];
        foreach (['ActivityHeartbeatRecorded', 'CooperativeCancellationRequested', 'ActivityRetryScheduled', 'WorkflowCompleted'] as $event) {
            $place = array_search($event, array_column($history, 'event_type'), true);
            self::assertIsInt($place);
            $commands[$event] = array_column($this->replay($workflow, array_slice($history, 0, $place),
                ['workflow_type' => 'y', 'workflow_id' => $run['workflow_id'], 'run_id' => $run['run_id']])->commands, 'type');
        }

        self::assertSame(['ActivityHeartbeatRecorded' => [], 'CooperativeCancellationRequested' => [], 'ActivityRetryScheduled' => [],
            'WorkflowCompleted' => ['complete_workflow']], $commands);
    }

    /** The Server takes only an activity or a timer, and would refuse the same task again and again. */
    #[DataProvider('kinds')]
    public function testOnlyAnActivityOrATimerIsCancelled(string $kind, bool $sent, bool $refused): void
    {
        $handle = new DurableOperationHandle('late', 0, $kind, 'id', 1, 1, 'select-calls:1:2', new ParallelWorkflowCommand([]), 'workflow', 'run');
        $fiber = new Fiber($handle->cancel(...));
        if ($refused) {
            $this->expectException(LogicException::class);
            $this->expectExceptionMessage("To stop 'late', call select() in a cancellationScope()");
        }

        $fiber->start();
        self::assertSame($sent, $fiber->isSuspended());
    }

    /** @return iterable<string, array{string, bool, bool}> */
    public static function kinds(): iterable
    {
        yield 'an activity' => ['activity', true, false];
        yield 'a timer' => ['timer', true, false];
        yield 'a condition, which is over' => ['condition', false, false];
        yield 'a child workflow' => ['child', false, true];
        yield 'a group' => ['group', false, true];
    }

    public function testARaceThatAConditionWinsGoesOnInTheSameTask(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $selection = $context->select(['timer' => $context->deferTimer(20),
                'signal' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go')]);
            $at = $context->replayNow()->format('i:s');
            $selection->handles['timer']->cancel();

            return [$selection->key, $selection->value, $selection->winner->identity, $at, $context->activity('charge')];
        };
        $task = ['started_at' => '2026-12-01T00:10:20.000000Z'];
        [$timer, $condition] = $this->replay($workflow, [])->commands;
        $history = [
            ['id' => 'e1', 'event_type' => 'TimerScheduled', 'payload' => [...array_diff_key($timer, ['type' => true]), 'sequence' => 1, 'timer_id' => 't']],
            self::opened(2, $condition), self::received('go', 's1'),
            ['id' => 'a', 'event_type' => 'SignalApplied', 'payload' => ['signal_id' => 's1', 'signal_name' => 'go']],
        ];
        $commands = $this->replay($workflow, $history, $task)->commands;
        self::assertSame(['resolve_condition_wait', 'cancel_selection_operation', 'schedule_activity'], array_column($commands, 'type'));
        self::assertSame(2, $commands[0]['sequence']);

        $history = [
            ...$history,
            ['id' => 'e5', 'event_type' => 'ConditionWaitSatisfied', 'timestamp' => '2026-12-01T00:10:21.000000Z',
                'payload' => [...self::opened(2, $condition)['payload'], 'resolved_at' => $task['started_at']]],
            ['id' => 'e6', 'event_type' => 'SelectionResolved', 'timestamp' => '2026-12-01T00:10:22.000000Z', 'payload' => [
                'selection_group_id' => 'select-calls:1:2', 'selection_group_base_sequence' => 1, 'selection_group_size' => 2,
                'member_key' => 'signal', 'member_index' => 1, 'member_base_sequence' => 2, 'member_size' => 1, 'operation_kind' => 'condition',
                'operation_identity' => 'wait-2', 'resolution_event_id' => 'e5', 'resolution_event_type' => 'ConditionWaitSatisfied', 'outcome' => 'completed']],
            ['id' => 'e7', 'event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 3, 'activity_type' => 'charge', 'activity_execution_id' => 'x']],
            ['id' => 'e8', 'event_type' => 'ActivityCompleted', 'payload' => ['sequence' => 3, 'activity_type' => 'charge', 'activity_execution_id' => 'x',
                'result' => (new AvroPayloadCodec())->envelope('charged')]],
        ];
        self::assertSame(['signal', true, 'wait-2', '10:20', 'charged'], self::completed($this->replay($workflow, $history)));
    }

    /** A signal counts from the task that applies it. */
    /** The Server refuses that end if another member ended meanwhile. The local activity would run again then. */
    #[DataProvider('waitsThatCanEndOtherwise')]
    public function testTheEndOfAnOpenConditionIsRecordedBeforeTheNextStepRuns(string $wait, string $step, bool $first): void
    {
        $ran = 0;
        $on = false;
        $workflow = static function (WorkflowContext $context) use ($wait, $step, &$ran, &$on): void {
            $condition = static function () use (&$on): bool { return $on; };
            match ($wait) {
                'race' => $context->select(['go' => $context->deferCondition($condition, 'go'), 'timer' => $context->deferTimer(20)]),
                'group' => $context->all([$context->deferCondition($condition, 'go')]),
                'time limit' => $context->waitCondition($condition, 'go', 20),
                default => $context->waitCondition($condition, 'go'),
            };
            $step === 'side effect' ? $context->sideEffect(static function () use (&$ran): int { return ++$ran; }) : $context->localActivity('charge');
        };
        $charge = static function () use (&$ran): array { ++$ran; return ['result' => null, 'attempts' => []]; };
        $replay = static fn (array $history): ReplayResult => (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue',
            ['workflow_id' => 'race', 'workflow_type' => 'race', 'run_id' => 'run-1'], $charge, recordConditionEnds: true);
        $history = [];
        foreach ($replay([])->commands as $at => $command) {
            $history[] = $command['type'] === 'open_condition_wait' ? self::opened($at + 1, $command)
                : ['event_type' => 'TimerScheduled', 'payload' => [...array_diff_key($command, ['type' => true]), 'sequence' => $at + 1, 'timer_id' => 'timer']];
        }
        $on = true;
        $result = $replay($history);

        self::assertSame([$first, $first ? 0 : 1], [$result->recordFirst, $ran]);
        self::assertSame('resolve_condition_wait', $result->commands[0]['type']);
        if ($first) {
            self::assertSame([1, count($history) + 1], [count($result->commands), $result->nextSequence]);
        }
    }

    /** @return iterable<string, array{string, string, bool}> */
    public static function waitsThatCanEndOtherwise(): iterable
    {
        foreach (['race' => true, 'group' => true, 'time limit' => true, 'condition alone' => false] as $wait => $first) {
            foreach (['side effect', 'local activity'] as $step) {
                yield "{$wait}, {$step}" => [$wait, $step, $first];
            }
        }
    }

    public function testASignalThatIsNotAppliedYetDecidesNoSelection(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $key = $context->select(['timer' => $context->deferTimer(20),
                'signal' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [])])->key;

            return [$key, count($context->signals('go'))];
        };
        $received = self::received('go', 's1');
        self::assertSame(['start_timer', 'open_condition_wait'], array_column($this->replay($workflow, [$received])->commands, 'type'));

        $history = [$received, ['id' => 'a', 'event_type' => 'SignalApplied', 'payload' => ['signal_id' => 's1', 'signal_name' => 'go']]];
        self::assertSame(['signal', 1], self::completed($this->replay($workflow, $history)));
    }

    /** @param list<array<string, mixed>> $history
     *  @param array<string, mixed> $task
     */
    private function replay(Closure $workflow, array $history, array $task = []): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue', [
            'workflow_id' => 'race', 'workflow_type' => 'race', 'run_id' => 'run-1',
            ...$task,
        ]);
    }

    /** @param array<string, mixed> $command
     *  @return array<string, mixed>
     */
    private static function opened(int $sequence, array $command): array
    {
        return ['event_type' => 'ConditionWaitOpened', 'payload' => [...array_diff_key($command, ['type' => true]),
            'sequence' => $sequence, 'condition_wait_id' => 'wait-'.$sequence]];
    }

    /** @param array<string, mixed> $command
     *  @return list<array<string, mixed>>
     */
    private static function satisfied(int $sequence, array $command): array
    {
        $opened = self::opened($sequence, $command);

        return [$opened, ['event_type' => 'ConditionWaitSatisfied', 'payload' => $opened['payload']]];
    }

    /** @return array<string, mixed> a signal that the Server accepted and hasn't applied */
    private static function received(string $name, string $id): array
    {
        return ['id' => $id, 'event_type' => 'SignalReceived', 'payload' => ['signal_id' => $id, 'signal_name' => $name,
            'value' => (new AvroPayloadCodec())->envelope(['x'])]];
    }

    private static function completed(ReplayResult $result): mixed
    {
        $last = $result->commands[array_key_last($result->commands)] ?? null;
        self::assertSame('complete_workflow', $last['type'] ?? null);

        return (new AvroPayloadCodec())->decodeEnvelope($last['result']);
    }
}
