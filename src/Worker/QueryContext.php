<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use UnexpectedValueException;

/** Immutable committed state supplied to query and update handlers. */
final class QueryContext
{
    /** Committed applications in a tracked snapshot, when supplied by the Server. */
    public readonly ?WorkflowTaskTurnProjection $workflowTaskTurns;

    /** Query and update clocks require a separately validated consumed prefix. */
    public function replayNow(): DateTimeImmutable
    {
        throw new ReplayClockUnavailable('This callback has no validated consumed replay-time prefix.');
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    public function __construct(
        public readonly string $workflowId,
        public readonly string $runId,
        public readonly array $history,
        public readonly array $task,
    ) {
        if (!array_key_exists('workflow_task_turns', $task) && !array_key_exists('workflow_task_turn_inputs', $task)) {
            $this->workflowTaskTurns = null;

            return;
        }
        if (($task['last_history_sequence'] ?? null) !== count($history)) {
            throw new UnexpectedValueException('Tracked query or update history does not reach its snapshot boundary.');
        }
        $this->workflowTaskTurns = WorkflowTaskTurnProjection::read(
            $history, $task['workflow_task_turns'] ?? null, $task['workflow_task_turn_inputs'] ?? null,
        );
    }

    /** @return list<array<string, mixed>> */
    public function events(string $eventType): array
    {
        return array_values(array_filter(
            $this->history,
            static fn (array $event): bool => ($event['event_type'] ?? $event['type'] ?? null) === $eventType,
        ));
    }
}
