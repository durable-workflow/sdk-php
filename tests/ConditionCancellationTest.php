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
 * A cancellation that arrives after a signal left the conditions of a group false (sdk-php#865). The group is still open.
 */
final class ConditionCancellationTest extends TestCase
{
    /** @return iterable<string, array{string, string, int, int}> */
    public static function waits(): iterable
    {
        yield 'all() of two conditions' => ['all', 'parallel', 1, 2];
        yield 'select() with a timer' => ['select', 'parallel', 1, 2];
        yield 'await() on the condition that lost' => ['lost', 'condition', 3, 1];
    }

    #[DataProvider('waits')]
    public function testTheCancellationArrives(string $wait, string $kind, int $sequence, int $span): void
    {
        $workflow = self::workflow($wait);
        $history = [...$this->started($wait, $workflow), ...self::signal(1), ...self::signal(2), self::requested()];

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

    /** Every race is recorded, also one that is decided when it begins. So one without a record means that the code was changed. */
    public function testARaceThatWasAddedToARunningWorkflowIsRefused(): void
    {
        $workflow = static function (WorkflowContext $context): void {
            $context->select(['go' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'), 'late' => $context->deferTimer(60)]);
            $context->sleep(60);
        };
        $history = [...self::signal(1), self::event('TimerScheduled', ['sequence' => 1, 'timer_id' => 'timer-1', 'delay_seconds' => 60]), self::requested()];

        $this->expectException(NonDeterministicWorkflow::class);
        $this->replay($workflow, $history);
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

    /** @return list<array<string, mixed>> */
    private static function signal(int $number): array
    {
        $signal = ['signal_id' => "signal-{$number}", 'signal_name' => 'go'];

        return [self::event('SignalReceived', $signal), self::event('SignalApplied', $signal)];
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    private function opened(array $commands, int $sequence): array
    {
        $events = [];
        foreach ($commands as $offset => $command) {
            $condition = $command['type'] === 'open_condition_wait';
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
