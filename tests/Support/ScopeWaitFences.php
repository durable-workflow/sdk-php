<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

/**
 * Native's scope delivery fences every frozen signal and condition wait before it records
 * `CancellationScopeDelivered` (durable-workflow/server#1808). Synthetic preparation fixtures
 * written before Native fenced waits record no wait outcome; this adds the
 * `SignalWaitCancelled` or `ConditionWaitCancelled` Native writes for each frozen wait, and
 * the `wait_cancellations` its `deliver` answers.
 */
final class ScopeWaitFences
{
    /**
     * @param list<array<string, mixed>> $history Ending with the preparation and its delivery.
     * @return array{list<array<string, mixed>>, list<array<string, mixed>>} The fenced history and its receipts.
     */
    public static function fence(array $history): array
    {
        try {
            return self::fenced($history);
        } catch (\LogicException|\TypeError) {
            // A fixture edited to break its preparation keeps its own history; the SDK refuses it.
            return [$history, []];
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array{list<array<string, mixed>>, list<array<string, mixed>>}
     */
    private static function fenced(array $history): array
    {
        $at = null;
        foreach ($history as $index => $event) {
            if (($event['event_type'] ?? null) === 'CancellationScopeDelivered') {
                $at = $index;
            }
        }
        if ($at === null) {
            throw new \LogicException('The fixture records no delivery.');
        }
        $later = array_slice($history, $at + 1);
        $history = array_slice($history, 0, $at + 1);
        $delivered = array_pop($history);
        $prepared = $history[count($history) - 1];
        $payload = $prepared['payload'];
        $references = [[...$payload, 'request_history_event_id' => self::requestEvent($history, $payload['scope_id'])]];
        foreach ($payload['descendant_members'] ?? [] as $descendant) {
            $references[] = $descendant;
        }
        $receipts = [];
        $sequence = $prepared['sequence'];
        foreach ($references as $reference) {
            foreach ($reference['wait_members'] as $member) {
                $signal = $member['kind'] === 'signal';
                $key = $signal ? 'signal_wait_id' : 'condition_wait_id';
                $opening = self::opening($history, $signal ? 'SignalWaitOpened' : 'ConditionWaitOpened', $key, $member['wait_id']);
                $event = ['id' => 'fence-'.$member['wait_id'], 'sequence' => ++$sequence,
                    'event_type' => $signal ? 'SignalWaitCancelled' : 'ConditionWaitCancelled',
                    'payload' => [...array_intersect_key($opening, array_flip(['signal_name', $key, 'condition_wait_occurrence_id',
                        'condition_key', 'condition_definition_fingerprint', 'sequence', 'timeout_seconds'])),
                        ...array_filter($opening, static fn (string $field): bool => str_starts_with($field, 'parallel_group')
                            || str_starts_with($field, 'selection_member'), ARRAY_FILTER_USE_KEY),
                        'timer_id' => $member['timer_id'],
                        'cancelled_at' => $prepared['timestamp'] ?? $prepared['recorded_at'],
                        'cancellation_scope' => ['schema' => 'durable-workflow.scoped-wait-cancellation/v1',
                            'workflow_run_id' => $payload['workflow_run_id'], 'scope_id' => $reference['scope_id'],
                            'request_id' => $reference['request_id'], 'request_history_event_id' => $reference['request_history_event_id'],
                            'preparation_history_event_id' => $prepared['id'], 'cancellation' => $reference['cancellation'],
                            'authority_deadline_at' => $reference['authority_deadline_at']]]];
                foreach (['namespace', 'timestamp', 'recorded_at'] as $field) {
                    if (array_key_exists($field, $prepared)) {
                        $event[$field] = $prepared[$field];
                    }
                }
                $history[] = $event;
                $receipts[] = ['kind' => $member['kind'], 'wait_id' => $member['wait_id'], 'sequence' => $member['sequence'],
                    'cancelled' => true, 'history_event_id' => $event['id']];
            }
        }
        $delivered['sequence'] = max($delivered['sequence'], $sequence + 1);
        $history[] = $delivered;
        $next = $delivered['sequence'];
        foreach ($later as $event) {
            $event['sequence'] = $next = max($event['sequence'], $next + 1);
            $history[] = $event;
        }

        return [$history, $receipts];
    }

    /** @param list<array<string, mixed>> $history */
    private static function requestEvent(array $history, string $scopeId): string
    {
        foreach ($history as $event) {
            if (($event['event_type'] ?? null) === 'CancellationScopeRequested' && $event['payload']['scope_id'] === $scopeId) {
                return $event['id'];
            }
        }
        throw new \LogicException('The fixture has no request for its prepared scope.');
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<string, mixed>
     */
    private static function opening(array $history, string $type, string $key, string $waitId): array
    {
        foreach ($history as $event) {
            if (($event['event_type'] ?? null) === $type && ($event['payload'][$key] ?? null) === $waitId) {
                return $event['payload'];
            }
        }
        throw new \LogicException('The fixture has no opening for its frozen wait.');
    }
}
