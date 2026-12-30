<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use InvalidArgumentException;

/**
 * @internal A scope's fence of its signal and condition waits (durable-workflow/server#1808),
 * as the engine's `ScopedWaitCancellation` records it. These facts never grant authority
 * to prepare, deliver or reopen anything.
 */
final class CancellationScopeWaitFence
{
    public const SCHEMA = 'durable-workflow.scoped-wait-cancellation/v1';

    /** The opening fields a wait cancellation copies. */
    private const IDENTITY = ['signal_name', 'condition_key', 'condition_definition_fingerprint', 'timeout_seconds'];

    /** @param array<string, mixed> $event */
    public static function isScopedCancellation(array $event): bool
    {
        return in_array($event['event_type'] ?? $event['type'] ?? null, ['SignalWaitCancelled', 'ConditionWaitCancelled'], true)
            && is_array($event['payload'] ?? null) && array_key_exists('cancellation_scope', $event['payload']);
    }

    /**
     * The wait's first outcome in history, as Native's `ScopedWaitCancellation::terminal` finds it.
     *
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $member A frozen `wait_members` entry.
     * @return array<string, mixed>|null
     */
    public static function terminal(array $history, array $member): ?array
    {
        $signal = ($member['kind'] ?? null) === 'signal';
        $key = $signal ? 'signal_wait_id' : 'condition_wait_id';
        $names = static fn (array $payload): bool => ($payload[$key] ?? null) === $member['wait_id'];
        $times = static fn (array $payload): bool => $member['timer_id'] !== null && ($payload['timer_id'] ?? null) === $member['timer_id'];
        $outcomes = $signal ? ['SignalReceived', 'SignalApplied', 'SignalWaitCancelled']
            : ['ConditionWaitSatisfied', 'ConditionWaitTimedOut', 'ConditionWaitCancelled'];
        $cancellations = 0;
        $natural = false;
        $first = null;
        foreach ($history as $event) {
            $kind = $event['event_type'] ?? $event['type'] ?? null;
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            if (self::isScopedCancellation($event) && $names($payload)) {
                ++$cancellations;
            } elseif (($names($payload) && in_array($kind, ['SignalReceived', 'SignalApplied', 'ConditionWaitSatisfied', 'ConditionWaitTimedOut'], true))
                || ($times($payload) && $kind === 'TimerFired')) {
                $natural = true;
            }
            if ($first === null && (($names($payload) && in_array($kind, $outcomes, true))
                || ($times($payload) && ($kind === 'TimerFired' || ($signal && $kind === 'TimerCancelled')))
                || ($kind === 'SelectionOperationCancelled' && self::covers($payload, $member['sequence'])))) {
                $first = $event;
            }
        }
        if ($cancellations > 1 || ($cancellations === 1 && $natural)) {
            throw new InvalidArgumentException('A scoped wait cancellation joins another outcome of the same wait.');
        }

        return $first;
    }

    /**
     * Check a scope's wait cancellation against the preparation it names: its schema, run,
     * scope, request and frozen wait, and the opening's identity and group path.
     *
     * @param list<array<string, mixed>> $prefix Events strictly before the cancellation.
     * @param array<string, array<string, mixed>> $preparations Recorded preparation events by event id.
     * @param array<string, string> $requestEvents Each scope's accepted request event id.
     * @param array<string, mixed> $event
     * @return array<string, mixed> The frozen wait it cancels.
     */
    public static function assertCancellation(array $prefix, array $preparations, array $requestEvents, array $event, string $runId): array
    {
        $payload = $event['payload'];
        $snapshot = $payload['cancellation_scope'];
        $signal = ($event['event_type'] ?? $event['type']) === 'SignalWaitCancelled';
        $key = $signal ? 'signal_wait_id' : 'condition_wait_id';
        if (!is_array($snapshot) || ($snapshot['schema'] ?? null) !== self::SCHEMA || ($snapshot['workflow_run_id'] ?? null) !== $runId
            || !is_string($snapshot['preparation_history_event_id'] ?? null) || !isset($preparations[$snapshot['preparation_history_event_id']])) {
            throw new InvalidArgumentException('A scoped wait cancellation names no earlier preparation of this run.');
        }
        $preparation = $preparations[$snapshot['preparation_history_event_id']]['payload'];
        $reference = ($preparation['scope_id'] ?? null) === ($snapshot['scope_id'] ?? null) ? $preparation : null;
        foreach ($reference === null ? $preparation['descendant_members'] : [] as $descendant) {
            if (is_array($descendant) && ($descendant['scope_id'] ?? null) === $snapshot['scope_id']) {
                $reference = $descendant;
            }
        }
        $members = array_values(array_filter(is_array($reference['wait_members'] ?? null) ? $reference['wait_members'] : [],
            static fn (mixed $member): bool => is_array($member) && ($member['wait_id'] ?? null) === ($payload[$key] ?? null)
                && ($member['kind'] ?? null) === ($signal ? 'signal' : 'condition')));
        $member = $members[0] ?? null;
        if ($reference === null || $member === null || ($snapshot['request_id'] ?? null) !== ($reference['request_id'] ?? null)
            || ($snapshot['request_history_event_id'] ?? null) !== ($requestEvents[$snapshot['scope_id']] ?? null)
            || ($snapshot['cancellation'] ?? null) !== ($reference['cancellation'] ?? null)
            || ($snapshot['authority_deadline_at'] ?? null) !== ($reference['authority_deadline_at'] ?? null)
            || ($payload['sequence'] ?? null) !== $member['sequence'] || ($payload['timer_id'] ?? null) !== $member['timer_id']) {
            throw new InvalidArgumentException('A scoped wait cancellation changes its frozen wait, scope or request.');
        }
        $opening = null;
        foreach ($prefix as $candidate) {
            if (($candidate['event_type'] ?? $candidate['type'] ?? null) === ($signal ? 'SignalWaitOpened' : 'ConditionWaitOpened')
                && ($candidate['payload'][$key] ?? null) === $member['wait_id']) {
                $opening = $candidate['payload'];
            }
        }
        if ($opening === null || CancellationScopeOperationProjection::groupPath($payload) !== CancellationScopeOperationProjection::groupPath($opening)) {
            throw new InvalidArgumentException('A scoped wait cancellation changes its opening.');
        }
        foreach (self::IDENTITY as $field) {
            if (($payload[$field] ?? null) !== ($opening[$field] ?? null)) {
                throw new InvalidArgumentException('A scoped wait cancellation changes its opening.');
            }
        }
        CancellationScopeOperationProjection::timestamp($payload['cancelled_at'] ?? null);

        return $member;
    }

    /**
     * Check a `deliver` response's `wait_cancellations` against the refreshed history: one
     * receipt per frozen wait, the scope's and then each descendant's, naming the wait's
     * first outcome; `cancelled` only for this preparation's own wait cancellation. A descendant
     * that got its cancellation before keeps the receipts of that delivery.
     *
     * @param list<array<string, mixed>> $waitMembers The scope's frozen waits.
     * @param list<array<string, mixed>> $descendants The frozen descendants, each with its `wait_members`.
     * @param list<array<string, mixed>> $history
     * @param array<string, string> $reachedBy The preparation event id of the delivery that reached each scope first.
     */
    public static function assertReceipts(mixed $receipts, array $waitMembers, array $descendants, array $history, string $preparationId, array $reachedBy = []): void
    {
        $members = $waitMembers;
        $preparations = array_fill(0, count($members), $preparationId);
        foreach ($descendants as $descendant) {
            foreach ($descendant['wait_members'] as $member) {
                $members[] = $member;
                $preparations[] = $reachedBy[$descendant['scope_id']] ?? $preparationId;
            }
        }
        if ($receipts === null && $members === []) {
            return;
        }
        if (!is_array($receipts) || !array_is_list($receipts) || count($receipts) !== count($members)) {
            throw new InvalidArgumentException('Scope delivery does not answer one wait receipt per frozen wait.');
        }
        foreach ($members as $index => $member) {
            $terminal = self::terminal($history, $member);
            $receipt = $receipts[$index];
            if ($terminal === null || !is_array($receipt)) {
                throw new InvalidArgumentException('Scope delivery answers a frozen wait without its outcome.');
            }
            $cancelled = self::isScopedCancellation($terminal);
            $expected = ['kind' => $member['kind'], 'wait_id' => $member['wait_id'], 'sequence' => $member['sequence'],
                'cancelled' => $cancelled, 'history_event_id' => $terminal['id'] ?? null];
            ksort($expected);
            ksort($receipt);
            if ($receipt !== $expected
                || ($cancelled && ($terminal['payload']['cancellation_scope']['preparation_history_event_id'] ?? null) !== $preparations[$index])) {
                throw new InvalidArgumentException('Scope delivery answers a wait receipt that history does not record.');
            }
        }
    }

    /** @param array<string, mixed> $payload */
    private static function covers(array $payload, mixed $sequence): bool
    {
        $base = $payload['member_base_sequence'] ?? null;
        $size = $payload['member_size'] ?? null;

        return is_int($base) && is_int($size) && is_int($sequence) && $sequence >= $base && $size > $sequence - $base;
    }
}
