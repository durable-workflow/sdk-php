<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\DurableOperationCancelled;
use DurableWorkflow\Worker\AppliedSignals;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A condition that's already true when select() begins wins at once, and select() starts nothing (durable-workflow/.github#942).
 * Up to 3.66.0, select() opened every member. Those histories replay as they were recorded.
 */
final class DecidedSelectionTest extends TestCase
{
    private const FIXTURES = __DIR__.'/fixtures/decided-selection/';

    public function testAConditionThatHoldsWinsAtOnceAndNothingStarts(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $selection = $context->select(['timer' => $context->deferTimer(20), 'child' => $context->deferChildWorkflow('kid', []),
                'signal' => $context->deferCondition(static fn (): bool => true)]);

            return [$selection->key, $selection->index, $selection->kind, $selection->result(), $selection->succeeded(),
                $selection->winner->await(), array_keys($selection->remaining())];
        }, []);

        self::assertSame(['signal', 2, 'condition', true, true, true, ['timer', 'child']], self::completed($result));
    }

    public function testTheFirstDecidedMemberInTheListWins(): void
    {
        $result = $this->replay(static fn (WorkflowContext $context): array => [
            $context->select(['a' => $context->deferCondition(static fn (): bool => false), 'b' => $context->deferCondition(static fn (): bool => true),
                'c' => $context->deferCondition(static fn (): bool => true)])->key,
            $context->select(['expired' => $context->deferCondition(static fn (): bool => false, timeout: 0),
                'd' => $context->deferCondition(static fn (): bool => true)])->value,
        ], []);

        self::assertSame(['b', false], self::completed($result));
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
        self::assertSame(['start_timer'], array_column($started, 'type'));
        self::assertArrayNotHasKey('parallel_group_id', $started[0]);

        $timer = ['sequence' => 1, 'timer_id' => 't', 'delay_seconds' => 20];
        self::assertSame(['signal', null, null], self::completed($this->replay($workflow, [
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

    /** The first select() records nothing, so the second one has the group ID the first one would have had. */
    public function testARecordedSelectionIsNotTakenForAnEarlierOneThatRecordedNothing(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $winners = [];
            foreach ([true, false] as $holds) {
                $winners[] = $context->select(['timer' => $context->deferTimer(20), 'more' => $context->deferCondition(static fn (): bool => $holds, 'more')])->key;
            }

            return $winners;
        };
        $commands = $this->replay($workflow, [])->commands;
        self::assertSame(['start_timer', 'open_condition_wait'], array_column($commands, 'type'));
        self::assertSame('php:condition-wait:1', $commands[1]['condition_wait_occurrence_id']);

        $entry = static fn (int $index): array => array_intersect_key($commands[$index], array_flip(['parallel_group_path', 'parallel_group_id',
            'parallel_group_kind', 'parallel_group_mode', 'parallel_group_base_sequence', 'parallel_group_size', 'parallel_group_index',
            'selection_member_key', 'selection_member_index', 'selection_member_base_sequence', 'selection_member_size', 'selection_member_kind']));
        $timer = ['sequence' => 1, 'timer_id' => 't', 'delay_seconds' => 20, ...$entry(0)];
        $history = [
            ['id' => 'e1', 'event_type' => 'TimerScheduled', 'payload' => $timer],
            ['id' => 'e2', 'event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 2, 'condition_wait_id' => 'w', 'condition_key' => 'more',
                'condition_wait_occurrence_id' => 'php:condition-wait:1', ...$entry(1)]],
        ];
        // A wait that's still false opens again under its own ID.
        self::assertSame(['php:condition-wait:1'], array_column($this->replay($workflow, $history)->commands, 'condition_wait_occurrence_id'));
        $history[] = ['id' => 'e3', 'event_type' => 'TimerFired', 'payload' => $timer];
        $history[] = ['id' => 'e4', 'event_type' => 'SelectionResolved', 'payload' => ['sequence' => 1, 'selection_group_id' => 'select-calls:1:2',
            'selection_group_base_sequence' => 1, 'selection_group_size' => 2, 'member_key' => 'timer', 'member_index' => 0, 'member_base_sequence' => 1,
            'member_size' => 1, 'operation_kind' => 'timer', 'operation_identity' => 't', 'resolution_event_id' => 'e3',
            'resolution_event_type' => 'TimerFired', 'outcome' => 'completed']];
        self::assertSame(['more', 'timer'], self::completed($this->replay($workflow, $history)));
    }

    /** A signal closes only the newest open condition, so a condition that lost its race opens again only when it is that one. */
    public function testALostConditionOpensAgainOnlyWhenTheSignalClosesIt(): void
    {
        $workflow = static function (WorkflowContext $context): string {
            $context->select(['timer' => $context->deferTimer(1), 'never' => $context->deferCondition(static fn (): bool => false, 'never')]);
            $context->activity('work');
            $context->select(['later' => $context->deferTimer(60), 'child' => $context->deferChildWorkflow('kid', [])]);

            return 'done';
        };
        $race = self::recordedRace($this->replay($workflow, [])->commands);
        $activity = ['sequence' => 3, 'activity_execution_id' => 'a', 'activity_type' => 'work'];
        $running = [...$race, ['id' => 'e5', 'event_type' => 'ActivityScheduled', 'payload' => $activity]];
        $signal = ['resume_source_kind' => 'workflow_signal', 'workflow_signal_id' => 's1'];
        $done = [...$running, ['id' => 'e6', 'event_type' => 'ActivityCompleted', 'payload' => [...$activity, 'result' => null]]];

        self::assertSame([], $this->replay($workflow, $running)->commands);
        self::assertSame(['never'], array_column($this->replay($workflow, $running, task: $signal)->commands, 'condition_key'));

        // The condition's new opening takes sequence 4, so the race after it starts at 5.
        $commands = $this->replay($workflow, $done, task: $signal)->commands;
        self::assertSame(['open_condition_wait', 'start_timer', 'start_child_workflow'], array_column($commands, 'type'));
        self::assertSame('select-calls:5:2', $commands[1]['parallel_group_id']);
        self::assertSame('select-calls:4:2', $this->replay($workflow, $done)->commands[0]['parallel_group_id']);
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    private static function recordedRace(array $commands): array
    {
        $entry = static fn (int $index): array => array_diff_key($commands[$index], array_flip(['type']));
        $timer = ['sequence' => 1, 'timer_id' => 't', ...$entry(0)];

        return [
            ['id' => 'e1', 'event_type' => 'TimerScheduled', 'payload' => $timer],
            ['id' => 'e2', 'event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 2, 'condition_wait_id' => 'w', ...$entry(1)]],
            ['id' => 'e3', 'event_type' => 'TimerFired', 'payload' => $timer],
            ['id' => 'e4', 'event_type' => 'SelectionResolved', 'payload' => ['sequence' => 1, 'selection_group_id' => 'select-calls:1:2',
                'selection_group_base_sequence' => 1, 'selection_group_size' => 2, 'member_key' => 'timer', 'member_index' => 0, 'member_base_sequence' => 1,
                'member_size' => 1, 'operation_kind' => 'timer', 'operation_identity' => 't', 'resolution_event_id' => 'e3',
                'resolution_event_type' => 'TimerFired', 'outcome' => 'completed']],
        ];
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
        self::assertSame(['record_version_marker'], array_column($this->replay($workflow, [$received])->commands, 'type'));

        $history = [$received, ['id' => 'm', 'event_type' => 'VersionMarkerRecorded', 'payload' => ['sequence' => 1,
            'change_id' => AppliedSignals::CHANGE_ID, 'version' => 1, 'min_supported' => -1, 'max_supported' => 1]]];
        self::assertSame([], $this->replay($workflow, $history)->commands);

        $history[] = ['id' => 'a', 'event_type' => 'SignalApplied', 'payload' => ['signal_id' => 's1', 'signal_name' => 'go']];
        self::assertSame(['signal', 1], self::completed($this->replay($workflow, $history)));
    }

    public function testAReceivedSignalThatDoesNotDecideTheSelectionDoesNotDelayIt(): void
    {
        $workflow = static fn (WorkflowContext $context): string => $context->select(['timer' => $context->deferTimer(20),
            'signals' => $context->deferCondition(static fn (): bool => count($context->signals('go')) > 1)])->key;

        self::assertSame(['start_timer', 'open_condition_wait'],
            array_column($this->replay($workflow, [self::received('other', 's1')])->commands, 'type'));
        self::assertSame(['record_version_marker', 'start_timer', 'open_condition_wait'],
            array_column($this->replay($workflow, [self::received('go', 's1')])->commands, 'type'));
        self::assertSame(['record_version_marker'],
            array_column($this->replay($workflow, [self::received('go', 's1'), self::received('go', 's2')])->commands, 'type'));
    }

    /** @return iterable<string, array{string, string, list<string>}> Each history stops at every point after the race opened. */
    public static function recordedRaces(): iterable
    {
        yield 'the timer ended' => ['timer-ends', 'signal', ['other', null]];
        yield 'the child ended' => ['child-ends', 'signal', ['other', 'kid']];
        yield 'the signal came again' => ['signal-again', 'signal', ['signal', true]];
        yield 'a signal woke a condition over updates' => ['update-then-signal', 'update', ['signal', true]];
    }

    /**
     * Exports of runs that 3.66.0 began on Server 3.75.0: the signal or update came before the race, and the race opened anyway.
     *
     * @param list<mixed> $winner
     */
    #[DataProvider('recordedRaces')]
    public function testARaceThatStartedItsMembersReplaysAsRecorded(string $name, string $by, array $winner): void
    {
        $fixture = json_decode((string) file_get_contents(self::FIXTURES.$name.'.json'), true, flags: JSON_THROW_ON_ERROR);
        $history = $fixture['events'];
        $types = array_column($history, 'event_type');
        $workflow = static function (WorkflowContext $context, int $ms, string $by, string $other, int $seconds): mixed {
            $context->activity('nap', [$ms]);
            $selection = $context->select([
                'other' => $other === 'timer' ? $context->deferTimer($seconds) : $context->deferChildWorkflow('kid', [$seconds]),
                $by => $context->deferCondition(static fn (): bool => ($by === 'signal' ? $context->signals('go') : $context->updates('go')) !== []),
            ]);
            $context->activity('nap', [1]);
            $context->activity('nap', [1]);

            return [$selection->key === $by ? 'signal' : $selection->key, $selection->value];
        };
        $other = $name === 'timer-ends' ? 'timer' : 'child';
        $input = [400, $by, $other, ['timer-ends' => 25, 'child-ends' => 25][$name] ?? 0];
        $opened = (int) array_search('ConditionWaitOpened', $types, true);
        $resolved = (int) array_search('SelectionResolved', $types, true);
        self::assertGreaterThan($opened, $resolved);
        foreach (range($opened + 1, $resolved) as $length) {
            $commands = $this->replay($workflow, array_slice($history, 0, $length), $input)->commands;
            self::assertSame([], $commands, "open, {$length} events");
        }
        $next = $this->replay($workflow, array_slice($history, 0, $resolved + 1), $input)->commands;
        self::assertSame(['schedule_activity'], array_column($next, 'type'));
        self::assertSame($winner, self::completed($this->replay($workflow, array_slice($history, 0, -1), $input)));
    }

    /** @param list<array<string, mixed>> $history
     *  @param array<string, mixed> $task
     *  @param list<mixed> $input
     */
    private function replay(Closure $workflow, array $history, array $input = [], array $task = []): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, $input, 'queue', [
            'workflow_id' => 'race', 'workflow_type' => 'race', 'run_id' => 'run-1',
            'condition_wait_resolution_clock_authoring' => true, 'condition_wait_occurrence_deadline' => true, ...$task,
        ]);
    }

    /** @return array<string, mixed> a signal that the Server accepted and hasn't applied */
    private static function received(string $name, string $id): array
    {
        return ['id' => $id, 'event_type' => 'SignalReceived', 'payload' => ['signal_id' => $id, 'signal_name' => $name,
            'value' => (new AvroPayloadCodec())->envelope(['x'])]];
    }

    private static function completed(ReplayResult $result): mixed
    {
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));

        return (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']);
    }
}
