<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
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
