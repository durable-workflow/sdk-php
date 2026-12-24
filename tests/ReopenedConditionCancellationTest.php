<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationDelivery;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A cancellation that arrives after a signal left the conditions of a group false (sdk-php#865). Up to 3.76, the Server
 * ended each wait and opened it again at a later sequence. The group itself is still open.
 */
final class ReopenedConditionCancellationTest extends TestCase
{
    /** @return iterable<string, array{string, string, int, int}> */
    public static function waits(): iterable
    {
        yield 'all() of two conditions' => ['all', 'parallel', 1, 2];
        yield 'select() with a timer' => ['select', 'parallel', 1, 2];
        yield 'await() on the condition that lost' => ['lost', 'condition', 5, 1];
    }

    #[DataProvider('waits')]
    public function testTheCancellationArrives(string $wait, string $kind, int $sequence, int $span): void
    {
        $workflow = self::workflow($wait);
        $history = $this->signalled($this->started($wait, $workflow), 2);
        $history[] = self::requested();

        $delivery = $this->replay($workflow, $history)->cancellationDelivery;
        self::assertSame($kind, $delivery?->callKind);
        self::assertSame($sequence, $delivery->operationSequence ?? $delivery->sequence);
        self::assertSame($span, $delivery->operationSequence === null ? $delivery->sequenceSpan : $delivery->operationSequenceSpan);

        $history[] = self::delivered($delivery);
        $cleanup = $this->replay($workflow, $history);
        self::assertSame(['schedule_activity'], array_column($cleanup->commands, 'type'));
        self::assertSame('cleanup', $cleanup->commands[0]['activity_type']);
        self::assertNull($cleanup->cancellationDelivery);
    }

    /** Up to 3.69, awaiting the condition that lost was a wait for its handle. */
    public function testACancellationThatWasDeliveredAtTheHandleStaysThere(): void
    {
        $workflow = self::workflow('lost');
        $history = [...$this->signalled($this->started('lost', $workflow), 2), self::requested()];
        $history[] = self::event('CooperativeCancellationDelivered', ['workflow_run_id' => 'run-1', 'workflow_command_id' => 'request-1',
            'sequence' => 5, 'call_kind' => 'selection_handle', 'sequence_span' => 1, 'operation_sequence' => 2, 'operation_sequence_span' => 1]);

        self::assertSame(['schedule_activity'], array_column($this->replay($workflow, $history)->commands, 'type'));
    }

    /** The cancellation takes the place of a condition that never opened. The next recorded condition is the cleanup's, not one after a condition that was true. */
    public function testAConditionInTheCleanupIsNotTakenForTheCancelledOne(): void
    {
        $workflow = static function (WorkflowContext $context): string {
            try {
                $context->waitCondition(static fn (): bool => true, 'first');
            } catch (WorkflowCancelled) {
                $context->cancellationShield(static fn (): bool => $context->waitCondition(static fn (): bool => true, 'second'));

                return 'cleaned up';
            }

            return 'went on';
        };
        $history = [self::requested()];
        $delivery = $this->replay($workflow, $history)->cancellationDelivery;
        self::assertSame([1, 'condition'], [$delivery?->sequence, $delivery?->callKind]);
        $history[] = self::delivered($delivery);
        $commands = $this->replay($workflow, $history)->commands;
        self::assertSame(['open_condition_wait', 'resolve_condition_wait', 'complete_workflow'], array_column($commands, 'type'));

        array_push($history, ...$this->opened([$commands[0]], 2));
        $history[] = self::event('ConditionWaitSatisfied', $history[2]['payload'] + ['history_sequence' => 2]);
        $commands = $this->replay($workflow, $history)->commands;
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame('cleaned up', (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }

    /**
     * The task that ended the wait was handed out before the request, so the end stands behind it. The workflow has gone on.
     */
    public function testACancellationDoesNotGoBackToAWaitThatTheWorkflowHasPassed(): void
    {
        $workflow = static function (WorkflowContext $context): string {
            try {
                $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');
            } catch (WorkflowCancelled) {
                return 'at the wait';
            }
            try {
                $context->sleep(60);
            } catch (WorkflowCancelled) {
                return 'at the timer';
            }

            return 'never';
        };
        $history = $this->opened($this->replay($workflow, [])->commands, 1);
        $wait = $history[0]['payload'];
        array_push($history, self::event('SignalReceived', ['signal_id' => 'signal-1', 'signal_name' => 'go']), self::requested(),
            self::event('SignalApplied', ['signal_id' => 'signal-1', 'signal_name' => 'go']), self::event('ConditionWaitSatisfied', $wait));

        // The workflow hasn't gone on yet, so it gets the cancellation at the wait.
        self::assertSame(1, $this->replay($workflow, $history)->cancellationDelivery?->sequence);

        $history[] = self::event('TimerScheduled', ['sequence' => 2, 'timer_id' => 'timer-1', 'delay_seconds' => 60]);
        $delivery = $this->replay($workflow, $history)->cancellationDelivery;
        self::assertSame([2, 'timer'], [$delivery?->sequence, $delivery?->callKind]);
        $commands = $this->replay($workflow, [...$history, self::delivered($delivery)])->commands;
        self::assertSame('at the timer', (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }

    /** Up to 3.69, a race that was decided when it began left nothing in history. Its cancellation belongs to what follows. */
    #[DataProvider('followers')]
    public function testACancellationIsNotForARaceThatLeftNothing(string $kind): void
    {
        $workflow = static function (WorkflowContext $context) use ($kind): mixed {
            $context->select(['go' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'), 'late' => $context->deferTimer(60)]);

            return $kind === 'condition' ? $context->waitCondition(static fn (): bool => false, 'next') : $context->sleep(60);
        };
        $signal = ['signal_id' => 'signal-1', 'signal_name' => 'go'];
        // Only 3.76.0 recorded the value with the application.
        $history = [self::event('SignalReceived', $signal), self::event('SignalApplied', $signal + ['value' => null])];
        $commands = $this->replay($workflow, $history)->commands;
        $next = $commands[array_key_last($commands)];
        self::assertSame($kind === 'condition' ? 'open_condition_wait' : 'start_timer', $next['type']);
        array_push($history, ...$this->opened([$next], 1), ...[self::requested()]);

        $delivery = $this->replay($workflow, $history)->cancellationDelivery;
        self::assertSame([1, $kind], [$delivery?->sequence, $delivery?->callKind]);

        $this->expectException(WorkflowCancelled::class);
        $this->replay($workflow, [...$history, self::delivered($delivery)]);
    }

    /** A race that isn't recorded in this release's part of a run means that the workflow's code was changed. */
    #[DataProvider('newRows')]
    public function testARaceThatWasAddedToARunningWorkflowIsRefused(bool $startedEarlier): void
    {
        $workflow = static function (WorkflowContext $context) use ($startedEarlier): void {
            if ($startedEarlier) {
                $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'first');
            }
            $context->select(['go' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'), 'late' => $context->deferTimer(60)]);
            $context->sleep(60);
        };
        $signal = ['signal_id' => 'signal-1', 'signal_name' => 'go'];
        $history = [self::event('SignalReceived', $signal), self::event('SignalApplied', $signal)];
        if ($startedEarlier) {
            // The wait began on 3.76.0 and ended on this release.
            $wait = ['sequence' => 1, 'condition_wait_id' => 'wait-1', 'condition_key' => 'first'];
            $history = [self::event('ConditionWaitOpened', $wait + ['condition_wait_occurrence_id' => 'php:condition-wait:0']), ...$history,
                self::event('ConditionWaitSatisfied', $wait + ['history_sequence' => 3])];
        }
        array_push($history, self::event('TimerScheduled', ['sequence' => $startedEarlier ? 2 : 1, 'timer_id' => 'timer-1', 'delay_seconds' => 60]), self::requested());

        $this->expectException(NonDeterministicWorkflow::class);
        $this->replay($workflow, $history);
    }

    /** @return iterable<string, array{bool}> */
    public static function newRows(): iterable
    {
        yield 'a run of this release' => [false];
        yield 'a run that the release before started' => [true];
    }

    /** @return iterable<string, array{string}> */
    public static function followers(): iterable
    {
        yield 'a condition' => ['condition'];
        yield 'a timer' => ['timer'];
    }

    /** PHP SDK 3.69 could count its conditions anew when a signal ended a wait and left it false (sdk-php#875). */
    public function testAWaitThatOpenedAgainUnderANewNumberIsStillTheSameWait(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $context->waitCondition(static fn (): bool => count($context->signals('go')) > 1, 'two');

            return array_merge(...$context->signals('go'));
        };
        $signal = static fn (string $type, string $name, int $number): array => self::event($type, ['signal_id' => "{$name}-{$number}", 'signal_name' => $name,
            'arguments' => (new AvroPayloadCodec())->envelope([$number])]);
        $opened = $this->opened($this->replay($workflow, [])->commands, 1)[0];
        $again = $opened;
        $again['payload'] = [...$again['payload'], 'sequence' => 2, 'condition_wait_id' => 'step-2', 'condition_wait_occurrence_id' => 'php:condition-wait:1'];
        $history = [$signal('SignalReceived', 'go', 1), $signal('SignalApplied', 'go', 1), $opened, $signal('SignalReceived', 'other', 1),
            $signal('SignalApplied', 'other', 1), self::event('ConditionWaitSatisfied', $opened['payload']), $again];

        self::assertSame([], $this->replay($workflow, $history)->commands);

        array_push($history, $signal('SignalReceived', 'go', 2), $signal('SignalApplied', 'go', 2));
        $commands = $this->replay($workflow, $history)->commands;
        self::assertSame(['resolve_condition_wait', 'complete_workflow'], array_column($commands, 'type'));
        self::assertSame(2, $commands[0]['sequence']);
        self::assertSame([1, 2], (new AvroPayloadCodec())->decodeEnvelope($commands[1]['result']));
    }

    /** PHP SDK 3.69 could end a wait and go on, although its condition is false in a replay. The workflow must not work with what isn't there. */
    public function testAWaitThatEndedWithoutItsConditionStopsTheRun(): void
    {
        $gone = false;
        $workflow = static function (WorkflowContext $context) use (&$gone): void {
            $context->waitCondition(static fn (): bool => count($context->signals('go')) > 1, 'two');
            $gone = true;
            $context->sleep(60);
        };
        $signal = ['signal_id' => 'signal-1', 'signal_name' => 'go'];
        $opened = $this->opened($this->replay($workflow, [])->commands, 1)[0];
        $ended = self::event('ConditionWaitSatisfied', $opened['payload']);
        $timer = self::event('TimerScheduled', ['sequence' => 2, 'timer_id' => 'timer-1', 'delay_seconds' => 60]);
        $history = [$opened, self::event('SignalReceived', $signal), self::event('SignalApplied', $signal + ['value' => null]), $ended, $timer];

        try {
            $this->replay($workflow, $history);
            self::fail('The workflow went on.');
        } catch (NonDeterministicWorkflow $stopped) {
            self::assertSame('earlier_condition_not_met', $stopped->reason);
            self::assertStringContainsString('"two"', $stopped->getMessage());
            self::assertStringContainsString('Terminate this run and start it again.', $stopped->getMessage());
            self::assertFalse($gone);
        }

        // This release ends a wait only if its condition is true, so its waits need no such check.
        foreach ([0, 3] as $row) {
            unset($history[$row]['payload']['condition_wait_occurrence_id']);
        }
        self::assertSame([], $this->replay($workflow, $history)->commands);
        self::assertTrue($gone);
    }

    public function testAConditionThatEndedForGoodKeepsItsResult(): void
    {
        $workflow = self::workflow('lost');
        $history = $this->signalled($this->started('lost', $workflow), 1);
        $last = $history[array_key_last($history)]['payload'];
        $history[] = self::event('ConditionWaitTimedOut', $last);
        $history[] = self::requested();

        $result = $this->replay($workflow, $history);
        self::assertNull($result->cancellationDelivery);
        self::assertSame('complete_workflow', $result->commands[0]['type']);
        self::assertFalse((new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
    }

    private static function workflow(string $wait): \Closure
    {
        return static function (WorkflowContext $context) use ($wait): mixed {
            $one = $context->deferCondition(static fn (): bool => false, 'one', 300);
            try {
                return match ($wait) {
                    'all' => $context->all([$one, $context->deferCondition(static fn (): bool => false, 'two')]),
                    'select' => $context->select(['one' => $one, 'timer' => $context->deferTimer(300)])->key,
                    default => $context->select(['timer' => $context->deferTimer(1), 'one' => $one])->handles['one']->await(),
                };
            } catch (WorkflowCancelled) {
                return $context->activity('cleanup');
            }
        };
    }

    /** @return list<array<string, mixed>> the history once the workflow waits */
    private function started(string $wait, \Closure $workflow): array
    {
        $history = $this->opened($this->replay($workflow, [])->commands, 1);
        if ($wait === 'lost') {
            $timer = $history[0]['payload'];
            $history[] = [...self::event('TimerFired', $timer), 'id' => 'fired'];
            $history[] = self::event('SelectionResolved', [
                'selection_group_id' => $timer['parallel_group_path'][0]['parallel_group_id'],
                'selection_group_base_sequence' => 1, 'selection_group_size' => 2,
                'member_key' => 'timer', 'member_index' => 0, 'member_base_sequence' => 1, 'member_size' => 1,
                'operation_kind' => 'timer', 'operation_identity' => $timer['timer_id'], 'outcome' => 'completed',
                'resolution_event_id' => 'fired', 'resolution_event_type' => 'TimerFired',
            ]);
        }

        return $history;
    }

    /**
     * What each signal's workflow task recorded: every open condition ends, then opens again.
     *
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private function signalled(array $history, int $signals): array
    {
        for ($signal = 0; $signal < $signals; ++$signal) {
            $open = [];
            foreach ($history as $event) {
                if ($event['event_type'] === 'ConditionWaitOpened') {
                    $open[$event['payload']['condition_wait_occurrence_id']] = $event['payload'];
                }
            }
            $sequence = max(array_column(array_column($history, 'payload'), 'sequence'));
            foreach ($open as $payload) {
                $history[] = self::event('ConditionWaitSatisfied', $payload);
            }
            foreach ($open as $payload) {
                ++$sequence;
                $history[] = self::event('ConditionWaitOpened', [...$payload, 'sequence' => $sequence, 'condition_wait_id' => 'step-'.$sequence]);
            }
        }

        return $history;
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    private function opened(array $commands, int $sequence): array
    {
        $events = [];
        $conditions = 0;
        foreach ($commands as $offset => $command) {
            $condition = $command['type'] === 'open_condition_wait';
            if ($condition) {
                $command['condition_wait_occurrence_id'] = 'php:condition-wait:'.$conditions++;
            }
            $payload = [...$command, 'sequence' => $sequence + $offset,
                $condition ? 'condition_wait_id' : 'timer_id' => 'step-'.($sequence + $offset)];
            unset($payload['type']);
            $events[] = self::event($condition ? 'ConditionWaitOpened' : 'TimerScheduled', $payload);
        }

        return $events;
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(\Closure $workflow, array $history): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'php-workers', ['run_id' => 'run-1']);
    }

    /** @return array<string, mixed> */
    private static function requested(): array
    {
        return self::event('CooperativeCancellationRequested', [
            'workflow_run_id' => 'run-1', 'workflow_command_id' => 'request-1', 'reason' => 'customer request',
            'cleanup_timeout_seconds' => 120, 'cleanup_deadline_at' => '2099-01-01T00:02:00Z',
        ]);
    }

    /** @return array<string, mixed> */
    private static function delivered(CancellationDelivery $delivery): array
    {
        return self::event('CooperativeCancellationDelivered', [
            'workflow_run_id' => 'run-1', 'workflow_command_id' => $delivery->requestId, 'sequence' => $delivery->sequence,
            'call_kind' => $delivery->callKind, 'sequence_span' => $delivery->sequenceSpan,
            'operation_sequence' => $delivery->operationSequence, 'operation_sequence_span' => $delivery->operationSequenceSpan,
        ]);
    }

    /** @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(string $type, array $payload): array
    {
        return ['event_type' => $type, 'recorded_at' => '2099-01-01T00:00:00Z', 'payload' => $payload];
    }
}
