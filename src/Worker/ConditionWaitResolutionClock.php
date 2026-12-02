<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;

/**
 * @internal The condition-wait resolution clock, v1 (server#1424, .github#525).
 *
 * A capable lease may author the task_start_v1 policy on a root condition
 * wait. The task that first runs past that wait confirms it, whatever
 * resumed it. When the task offers a candidate instant bound to that physical
 * wait, the instant becomes the portable replay clock after it; otherwise the
 * clock keeps its value. Its ConditionWaitSatisfied event records the same
 * object for replay.
 */
final class ConditionWaitResolutionClock
{
    public const CAPABILITY = 'condition_wait_resolution_clock';

    public const POLICY_FIELD = 'condition_wait_resolution_clock_policy';

    public const POLICY = 'task_start_v1';

    public const AUTHORING = 'condition_wait_resolution_clock_authoring';

    public const CLOCK_FIELD = 'condition_wait_resolution_clock';

    /** On a task, the wait the candidate is bound to; on a completion, the confirmed wait. */
    public const WAIT_FIELD = 'condition_wait_resolution_clock_wait_id';

    public const SCHEMA = 'durable-workflow.condition-wait-resolution-clock/v1';

    private const FORMAT = 'Y-m-d\TH:i:s.u\Z';

    /** The instant of a valid v1 object whose resolved_at is the canonical UTC microsecond form. */
    public static function read(mixed $value): ?DateTimeImmutable
    {
        if (!is_array($value) || ($value['schema'] ?? null) !== self::SCHEMA) {
            return null;
        }
        $encoded = $value['resolved_at'] ?? null;
        $instant = ReplayClockHistory::parseTime($encoded);

        return $instant !== null && $instant->format(self::FORMAT) === $encoded ? $instant : null;
    }

    /** @param array<string, mixed> $payload An opening or an open_condition_wait command. */
    public static function marked(array $payload): bool
    {
        return ($payload[self::POLICY_FIELD] ?? null) === self::POLICY;
    }

    /** @param array<string, mixed> $task */
    public static function authoring(array $task): bool
    {
        return ($task[self::AUTHORING] ?? null) === true;
    }

    /**
     * A new chain carries the policy only on a capable lease, at the root,
     * with a nonempty occurrence ID, and outside selections and groups.
     *
     * @param array<string, mixed> $task
     */
    public static function author(WorkflowCommand $command, array $task): WorkflowCommand
    {
        $attributes = $command->attributes;
        $occurrence = $attributes['condition_wait_occurrence_id'] ?? null;
        if ($command->type !== 'open_condition_wait' || !self::authoring($task)
            || !is_string($occurrence) || trim($occurrence) === ''
            || !in_array($attributes['cancellation_scope_id'] ?? null, [null, 'root'], true)) {
            return $command;
        }
        foreach (array_keys($attributes) as $field) {
            if (str_starts_with((string) $field, 'parallel_group') || str_starts_with((string) $field, 'selection_')) {
                return $command;
            }
        }

        return $command->withAttributes([self::POLICY_FIELD => self::POLICY]);
    }

    /**
     * The candidate the task offers for this physical wait. A candidate bound
     * to another wait, or one that is not valid v1, is not offered: the Server
     * records no clock for it either, so the prior value is kept.
     *
     * @param array<string, mixed> $task
     * @return array<string, mixed>|null
     */
    public static function candidate(array $task, string $waitId): ?array
    {
        $clock = $task[self::CLOCK_FIELD] ?? null;
        if (($task[self::WAIT_FIELD] ?? null) !== $waitId || self::read($clock) === null) {
            return null;
        }

        /** @var array<string, mixed> $clock */
        return $clock;
    }

    /**
     * The portable time after the satisfied wait recorded at $index, mirroring
     * Core's WorkflowFiberRunner. Returns false when the event records no clock
     * (legacy history keeps the prior value), and null when the recorded
     * evidence is invalid: not a v1 object, a different wait, a duplicated
     * opening or settlement, an opening after the settlement, reused
     * evidence, an ordered-input wait without the policy, or an instant
     * before the opening. Invalid evidence makes portable time unavailable.
     *
     * @param list<array<string, mixed>> $history
     */
    public static function evidence(array $history, int $index): DateTimeImmutable|false|null
    {
        $settled = $history[$index] ?? null;
        $resolution = is_array($settled) && is_array($settled['payload'] ?? null) ? $settled['payload'] : null;
        if ($resolution === null || ReplayClockHistory::kind($settled) !== 'ConditionWaitSatisfied'
            || !array_key_exists(self::CLOCK_FIELD, $resolution)) {
            return false;
        }
        $sequence = ReplayClockHistory::legacySequenceClaim($resolution);
        if ($sequence === null) {
            return null;
        }
        $openings = [];
        $settlements = 0;
        foreach ($history as $event) {
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : null;
            if ($payload === null || ReplayClockHistory::legacySequenceClaim($payload) !== $sequence) {
                continue;
            }
            $kind = ReplayClockHistory::kind($event);
            if ($kind === 'ConditionWaitOpened') {
                $openings[] = $event;
            } elseif (in_array($kind, ['ConditionWaitSatisfied', 'ConditionWaitTimedOut'], true)) {
                ++$settlements;
            }
        }
        if (count($openings) !== 1 || $settlements !== 1) {
            return null;
        }
        $opened = $openings[0];
        $opening = $opened['payload'];
        $waitId = $opening['condition_wait_id'] ?? null;
        $openingSequence = $opened['sequence'] ?? null;
        $resolutionSequence = $settled['sequence'] ?? null;
        if (!ReplayClockHistory::identity($waitId) || ($resolution['condition_wait_id'] ?? null) !== $waitId
            || !is_int($openingSequence) || !is_int($resolutionSequence) || $openingSequence >= $resolutionSequence
            || self::reused($opening) || self::reused($resolution)
            || (ConditionInputOrder::marked($opening) && !self::marked($opening))) {
            return null;
        }
        $openTime = ReplayClockHistory::recordedTime($opened);
        $clock = self::read($resolution[self::CLOCK_FIELD]);

        return $openTime !== null && $clock !== null && $clock >= $openTime ? $clock : null;
    }

    /**
     * The evidence a live confirmation will record, judged exactly as replay
     * will judge the ConditionWaitSatisfied the Server writes for it.
     *
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $terminal The open physical wait being confirmed.
     * @param array<string, mixed> $candidate
     */
    public static function liveEvidence(array $history, array $terminal, array $candidate): DateTimeImmutable|false|null
    {
        $last = 0;
        foreach ($history as $event) {
            if (is_int($event['sequence'] ?? null)) {
                $last = max($last, $event['sequence']);
            }
        }
        $history[] = [
            'sequence' => $last + 1,
            'event_type' => 'ConditionWaitSatisfied',
            'payload' => [
                'sequence' => $terminal['condition_open_sequence'] ?? $terminal['sequence'] ?? null,
                'condition_wait_id' => $terminal['condition_wait_id'] ?? null,
                self::CLOCK_FIELD => $candidate,
            ],
        ];

        return self::evidence($history, array_key_last($history));
    }

    /** @param array<string, mixed> $payload */
    private static function reused(array $payload): bool
    {
        return array_key_exists('reused_recorded_at', $payload) || array_key_exists('reused_from_run_id', $payload);
    }
}
