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
 * A cancellation that arrives after a signal left the conditions of a group false (sdk-php#865). The Server
 * then ended each wait and opened it again at a later sequence, so the group itself is still open.
 */
final class ReopenedConditionCancellationTest extends TestCase
{
    /** @return iterable<string, array{string, string, int, int}> */
    public static function waits(): iterable
    {
        yield 'all() of two conditions' => ['all', 'parallel', 1, 2];
        yield 'select() with a timer' => ['select', 'parallel', 1, 2];
        yield 'await() on the condition that lost' => ['lost', 'selection_handle', 2, 1];
    }

    #[DataProvider('waits')]
    public function testTheCancellationArrives(string $wait, string $kind, int $sequence, int $span): void
    {
        $workflow = self::workflow($wait);
        $history = $this->signalled($workflow, $this->started($wait, $workflow), 2);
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

    public function testAConditionThatEndedForGoodKeepsItsResult(): void
    {
        $workflow = self::workflow('lost');
        $history = $this->signalled($workflow, $this->started('lost', $workflow), 1);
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
     * What each signal's workflow task records: every open condition ends, then opens again.
     *
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private function signalled(\Closure $workflow, array $history, int $signals): array
    {
        for ($signal = 0; $signal < $signals; ++$signal) {
            $commands = $this->replay($workflow, $history, ['resume_source_kind' => 'workflow_signal'])->commands;
            self::assertNotSame([], $commands);
            self::assertSame(['open_condition_wait'], array_values(array_unique(array_column($commands, 'type'))));
            $open = [];
            foreach ($history as $event) {
                if ($event['event_type'] === 'ConditionWaitOpened') {
                    $open[$event['payload']['condition_wait_occurrence_id']] = $event['payload'];
                }
            }
            foreach ($open as $payload) {
                $history[] = self::event('ConditionWaitSatisfied', $payload);
            }
            $history = [...$history, ...$this->opened($commands, max(array_column(array_column($history, 'payload'), 'sequence')) + 1)];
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
        foreach ($commands as $offset => $command) {
            $condition = $command['type'] === 'open_condition_wait';
            $payload = [...$command, 'sequence' => $sequence + $offset,
                $condition ? 'condition_wait_id' : 'timer_id' => 'step-'.($sequence + $offset)];
            unset($payload['type']);
            $events[] = self::event($condition ? 'ConditionWaitOpened' : 'TimerScheduled', $payload);
        }

        return $events;
    }

    /** @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function replay(\Closure $workflow, array $history, array $task = []): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'php-workers', ['run_id' => 'run-1', ...$task]);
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
