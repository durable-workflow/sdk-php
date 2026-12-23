<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\DurableOperationCancelled;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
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

    /** Up to 3.69, a select() that was already decided left nothing, so the second one has the group ID the first one would have had. */
    public function testARecordedSelectionIsNotTakenForAnEarlierOneThatRecordedNothing(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $winners = [];
            foreach ([true, false] as $holds) {
                $winners[] = $context->select(['timer' => $context->deferTimer(20), 'more' => $context->deferCondition(static fn (): bool => $holds, 'more')])->key;
            }

            return $winners;
        };
        $second = static fn (WorkflowContext $context): mixed => $context->select(['timer' => $context->deferTimer(20),
            'more' => $context->deferCondition(static fn (): bool => false, 'more')]);
        $commands = $this->replay($second, [])->commands;
        $entry = static fn (int $index): array => array_diff_key($commands[$index], ['type' => true, 'condition_definition_fingerprint' => true]);
        $timer = ['sequence' => 1, 'timer_id' => 't', ...$entry(0)];
        $history = [
            ['id' => 'e1', 'event_type' => 'TimerScheduled', 'payload' => $timer],
            ['id' => 'e2', 'event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 2, 'condition_wait_id' => 'w',
                'condition_wait_occurrence_id' => 'php:condition-wait:1', ...$entry(1)]],
        ];
        self::assertSame([], $this->replay($workflow, $history)->commands);
        $history[] = ['id' => 'e3', 'event_type' => 'TimerFired', 'payload' => $timer];
        $history[] = ['id' => 'e4', 'event_type' => 'SelectionResolved', 'payload' => ['sequence' => 1, 'selection_group_id' => 'select-calls:1:2',
            'selection_group_base_sequence' => 1, 'selection_group_size' => 2, 'member_key' => 'timer', 'member_index' => 0, 'member_base_sequence' => 1,
            'member_size' => 1, 'operation_kind' => 'timer', 'operation_identity' => 't', 'resolution_event_id' => 'e3',
            'resolution_event_type' => 'TimerFired', 'outcome' => 'completed']];
        self::assertSame(['more', 'timer'], self::completed($this->replay($workflow, $history)));
    }

    /** The Server delivers the signal in the next workflow task, so the race waits for that one. */
    public function testASelectionStartsNothingWhenASignalThatIsNotAppliedYetDecidesIt(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $key = $context->select(['timer' => $context->deferTimer(20),
                'signal' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [])])->key;

            return [$key, count($context->signals('go'))];
        };
        $received = self::received('go', 's1');
        self::assertSame([], $this->replay($workflow, [$received])->commands);

        $history = [$received, ['id' => 'a', 'event_type' => 'SignalApplied', 'payload' => ['signal_id' => 's1', 'signal_name' => 'go']]];
        self::assertSame(['signal', 1], self::completed($this->replay($workflow, $history)));
    }

    public function testAReceivedSignalThatDoesNotDecideTheSelectionDoesNotDelayIt(): void
    {
        $workflow = static fn (WorkflowContext $context): string => $context->select(['timer' => $context->deferTimer(20),
            'signals' => $context->deferCondition(static fn (): bool => count($context->signals('go')) > 1)])->key;

        self::assertSame(['start_timer', 'open_condition_wait'],
            array_column($this->replay($workflow, [self::received('other', 's1')])->commands, 'type'));
        self::assertSame(['start_timer', 'open_condition_wait'],
            array_column($this->replay($workflow, [self::received('go', 's1')])->commands, 'type'));
        self::assertSame([], $this->replay($workflow, [self::received('go', 's1'), self::received('go', 's2')])->commands);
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
