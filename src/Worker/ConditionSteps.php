<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/** @internal Compares the members of a group or a race with the next steps in history. */
final class ConditionSteps
{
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
            if ($step['parallel_path'] !== $leaf['group_path'] || !self::records($step, $leaf['operation']->command)) {
                return false;
            }
        }

        return true;
    }

    /** @param array<string, mixed> $step */
    private static function records(array $step, WorkflowCommand $command): bool
    {
        return $step['shape'] === $command->historyShape
            && ($command->type !== 'open_condition_wait' || $step['condition_key'] === ($command->attributes['condition_key'] ?? null));
    }
}
