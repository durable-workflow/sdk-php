<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DurableWorkflow\Exception\NonDeterministicWorkflow;

/**
 * @internal Reads the condition waits that PHP SDK 3.69 and Server 3.76.0 recorded. This class goes away with
 * Server 3.78.0, and so does `condition_wait_occurrence_id`, which nothing else reads.
 *
 * They differ from today's in two ways:
 *
 * - A signal that left a condition false closed its wait, and the workflow opened it again with the same
 *   occurrence ID. Such a wait never ended: its first opening keeps its place, and its last one is open.
 * - A condition that was already true when the workflow reached it left nothing in history. The next recorded
 *   step belongs to a later call then. Such a history always has a next step, or it is complete: from here on
 *   every condition records its wait.
 */
final class EarlierConditionWaits
{
    /** @param array<string, mixed> $payload */
    public static function occurrence(array $payload): ?string
    {
        $occurrence = $payload['condition_wait_occurrence_id'] ?? null;

        return is_string($occurrence) && $occurrence !== '' ? $occurrence : null;
    }

    /**
     * Whether a race's condition opened again, at a sequence behind the race.
     *
     * @param array<string, mixed> $opened
     */
    public static function reopened(array $opened): bool
    {
        return ($opened['parallel_group_mode'] ?? null) === 'select' && isset($opened['selection_member_base_sequence'])
            && ($opened['sequence'] ?? 0) > $opened['selection_member_base_sequence'];
    }

    /**
     * Whether a wait that ended as fulfilled has a false condition at the workflow's next step. Either the wait opened
     * again there, or PHP SDK 3.69 had shown the workflow a later signal in a replay and it had chosen another way (sdk-php#875).
     *
     * @param array<string, mixed> $ended the step of the wait
     * @param array<string, mixed>|null $next the next recorded step
     */
    public static function isFalseNow(WorkflowCommand $condition, array $ended, ?array $next): bool
    {
        return isset($ended['occurrence_id'], $next) && $ended['value'] === true && $ended['parallel_path'] === [] && !$condition->conditionSatisfied();
    }

    /**
     * Whether the next recorded step is this wait, opened again under a new occurrence ID: PHP SDK 3.69 counted the
     * conditions anew when a signal ended a wait and left it false.
     *
     * @param array<string, mixed> $ended the step of the wait
     * @param array<string, mixed> $next the next recorded step
     */
    public static function openedAgain(array $ended, array $next): bool
    {
        return isset($next['occurrence_id']) && $next['detail'] === $ended['detail'] && $next['parallel_path'] === [];
    }

    /**
     * The workflow must not go on: what it waited for isn't there, and it could work with a wrong value.
     *
     * @param array<string, mixed> $ended the step of the wait
     */
    public static function unfounded(array $ended): NonDeterministicWorkflow
    {
        return new NonDeterministicWorkflow(sprintf('The wait for the condition %s ended with PHP SDK 3.69, but the condition is false in this replay. '
            .'That SDK could show the workflow a later signal and change its way. Terminate this run and start it again.',
            $ended['condition_key'] === null ? 'without a key' : '"'.$ended['condition_key'].'"'), $ended['sequence'], reason: 'earlier_condition_not_met');
    }

    /**
     * Whether the next recorded step isn't a member of this race: the race was decided at once and left nothing.
     *
     * @param array<string, mixed> $next the next recorded step
     */
    public static function leftOut(ParallelWorkflowCommand $race, array $next, int $sequence): bool
    {
        foreach ($race->leafDescriptors($sequence) as $leaf) {
            $command = $leaf['operation']->command;
            // A member of the race has its path, or it's the condition that decided it and stands alone.
            if (self::recordsLeaf($next, $command) && ($next['parallel_path'] === $leaf['group_path']
                || ($next['parallel_path'] === [] && $command->type === 'open_condition_wait'))) {
                return false;
            }
        }

        return true;
    }

    /**
     * Whether the workflow has passed a call with a condition: it has ended, and a later step is recorded. A cancellation
     * then goes to the call where the workflow stands. The end can stand behind the request, because the task that
     * recorded it began before. Server 3.77.0 records which history that task had, so it needs no later step.
     *
     * @param array<array<string, mixed>> $call the recorded steps of this call
     * @param list<array<string, mixed>> $steps all recorded steps
     * @param int $followingSequence the first sequence behind the call
     */
    public static function passed(array $call, array $steps, int $followingSequence): bool
    {
        return array_filter(array_column($call, 'occurrence_id')) !== [] && $steps[array_key_last($steps)]['sequence'] >= $followingSequence;
    }

    /**
     * Whether the workflow took its next step while the wait of a condition that had lost its race was still open. The
     * wait ended later, for example with its cancellation scope. The next step is then the await() of the condition, or
     * what follows it: until 3.70.0, an await() left nothing if the condition was true.
     *
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed>|null $lost the condition's step in the race
     * @param array<string, mixed>|null $next the next recorded step
     */
    public static function awaitedWhileOpen(array $history, ?array $lost, ?array $next): bool
    {
        if (!isset($lost['resolution_order'], $next['sequence'])) {
            return false;
        }
        foreach (array_slice($history, 0, $lost['resolution_order']) as $event) {
            if (($event['payload']['sequence'] ?? null) === $next['sequence']) {
                return true;
            }
        }

        return false;
    }

    /**
     * The time at which a satisfied wait resumed the workflow, or null if the run kept its earlier time.
     *
     * @param array<string, mixed> $satisfied
     */
    public static function resolvedAt(array $satisfied): ?DateTimeImmutable
    {
        $clock = $satisfied['condition_wait_resolution_clock'] ?? null;

        return ReplayClockHistory::parseTime(is_array($clock) ? ($clock['resolved_at'] ?? null) : null);
    }

    /**
     * What a condition returned that left nothing in history, or null if the condition has its own wait.
     *
     * @param array<string, mixed>|null $next the next recorded step
     */
    public static function result(WorkflowCommand $condition, ?array $next): ?bool
    {
        if ($next !== null && self::records($next, $condition)) {
            return null;
        }
        if ($condition->conditionSatisfied()) {
            return true;
        }

        return ($condition->attributes['timeout_seconds'] ?? null) === 0 ? false : null;
    }

    /**
     * Whether the next recorded steps are the waits of these conditions.
     *
     * @param list<array<string, mixed>> $leaves
     * @param list<array<string, mixed>> $steps
     */
    public static function recordsConditions(array $leaves, array $steps): bool
    {
        foreach ($leaves as $offset => $leaf) {
            $step = $steps[$offset] ?? null;
            $command = $leaf['operation']->command;
            if ($step === null || $command->type !== 'open_condition_wait' || $step['parallel_path'] !== $leaf['group_path'] || !self::records($step, $command)) {
                return false;
            }
        }

        return true;
    }

    /**
     * The group as it was recorded: without its conditions that were already true when it began.
     *
     * @param list<array<string, mixed>> $steps the recorded steps from here on
     */
    public static function recordedGroup(ParallelWorkflowCommand $group, array $steps, int $sequence): ParallelWorkflowCommand
    {
        $leaves = $group->leafDescriptors($sequence);
        $conditions = array_filter($leaves, static fn (array $leaf): bool => $leaf['operation']->command->type === 'open_condition_wait');
        if ($conditions === [] || ($steps !== [] && self::recordsGroup($leaves, $steps))) {
            return $group;
        }
        $missing = $steps === [] ? null : self::missing($leaves, $steps);
        if ($missing === null && count($conditions) !== count($leaves)) {
            return $group;
        }
        $missing ??= $conditions;
        foreach ($missing as $leaf) {
            if (!$leaf['operation']->command->conditionSatisfied()) {
                return $group;
            }
        }

        return $group->withoutHeldConditions(array_fill_keys(array_keys($missing), true));
    }

    /**
     * The conditions that a smaller recorded group leaves out, or null if the next steps aren't this group's.
     *
     * @param list<array<string, mixed>> $leaves
     * @param list<array<string, mixed>> $steps
     * @return array<int, array<string, mixed>>|null
     */
    private static function missing(array $leaves, array $steps): ?array
    {
        $size = $steps[0]['parallel_path'][0]['parallel_group_size'] ?? null;
        if (!is_int($size) || $size >= count($leaves)) {
            return null;
        }
        $missing = [];
        $matched = 0;
        foreach ($leaves as $offset => $leaf) {
            $command = $leaf['operation']->command;
            $step = $matched < $size ? ($steps[$matched] ?? null) : null;
            if ($step !== null && self::recordsLeaf($step, $command)) {
                ++$matched;
            } elseif ($command->type === 'open_condition_wait') {
                $missing[$offset] = $leaf;
            } else {
                return null;
            }
        }

        return $matched === $size && $missing !== [] ? $missing : null;
    }

    /**
     * Whether the next recorded steps are this group's members.
     *
     * @param list<array<string, mixed>> $leaves
     * @param list<array<string, mixed>> $steps
     */
    public static function recordsGroup(array $leaves, array $steps): bool
    {
        foreach ($leaves as $offset => $leaf) {
            $step = $steps[$offset] ?? null;
            if ($step === null) {
                break;
            }
            if ($step['parallel_path'] !== $leaf['group_path'] || !self::recordsLeaf($step, $leaf['operation']->command)) {
                return false;
            }
        }

        return true;
    }

    /** @param array<string, mixed> $step */
    private static function recordsLeaf(array $step, WorkflowCommand $command): bool
    {
        return $step['shape'] === $command->historyShape
            && ($command->type !== 'open_condition_wait' || self::records($step, $command));
    }

    /**
     * Whether a recorded step is this condition's own wait. Two conditions can share a key, or have none. The
     * number in the occurrence ID counts the workflow's conditions, so a higher one belongs to a later call.
     *
     * @param array<string, mixed> $step
     */
    private static function records(array $step, WorkflowCommand $condition): bool
    {
        if ($step['shape'] !== 'condition_wait' || $step['condition_key'] !== ($condition->attributes['condition_key'] ?? null)) {
            return false;
        }

        return ($step['occurrence_id'] ?? null) === null
            || sscanf($step['occurrence_id'], 'php:condition-wait:%d', $recorded) !== 1
            || $recorded <= $condition->conditionNumber;
    }
}
