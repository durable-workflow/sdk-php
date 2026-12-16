<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use LogicException;
use UnexpectedValueException;

/**
 * Immutable committed state supplied to query and update handlers.
 *
 * An update handler may also request the cancellation of a scope the run
 * opened (sdk-php#704). The request rides in the same completion as the
 * update's outcome; queries stay read-only.
 */
final class QueryContext
{
    private const OPEN_MEMBER_EVENTS = ['ActivityScheduled', 'TimerScheduled', 'ChildWorkflowScheduled', 'ConditionWaitOpened', 'SignalWaitOpened'];

    private const CLOSED_MEMBER_EVENTS = [
        'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled',
        'TimerFired', 'TimerCancelled',
        'ChildRunCompleted', 'ChildRunFailed', 'ChildRunCancelled', 'ChildRunTerminated',
        'ConditionWaitSatisfied', 'ConditionWaitTimedOut', 'ConditionWaitCancelled',
        'SignalWaitReceived', 'SignalWaitTimedOut', 'SignalWaitCancelled',
    ];

    /** @var list<WorkflowCommand>|null Null for a query, which is read-only. */
    private ?array $scopeRequests = null;

    private bool $scopesAdvertised = false;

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

    /**
     * @internal The Worker lets an update handler request scope cancellation.
     * $advertised is whether the Server advertises cancellation_scopes v1 to
     * this cooperative registration.
     */
    public function allowScopeRequests(bool $advertised): void
    {
        $this->scopeRequests = [];
        $this->scopesAdvertised = $advertised;
    }

    /**
     * The scope of the operation the run is waiting on: the innermost scope
     * of its latest open activity, timer, child or wait. Null when that
     * operation runs outside every scope, or nothing is open.
     */
    public function cancellationScopeId(): ?string
    {
        $memberships = (new CancellationScopeHistory($this->history, $this->runId))->memberships;
        $open = [];
        foreach ($this->history as $event) {
            $kind = $event['event_type'] ?? $event['type'] ?? null;
            $sequence = is_array($event['payload'] ?? null) ? ($event['payload']['sequence'] ?? null) : null;
            if (!is_int($sequence)) {
                continue;
            }
            if (in_array($kind, self::OPEN_MEMBER_EVENTS, true)) {
                $open[$sequence] = true;
            } elseif (in_array($kind, self::CLOSED_MEMBER_EVENTS, true)) {
                unset($open[$sequence]);
            }
        }
        if ($open === []) {
            return null;
        }
        $scopeId = $memberships[max(array_keys($open))] ?? 'root';

        return $scopeId === 'root' ? null : $scopeId;
    }

    /**
     * Request the cancellation of a scope this run opened. Only an update
     * handler may: the request is committed with the update's
     * complete_update, and the Server delivers it on a later workflow task.
     * A failed update commits no request.
     */
    public function requestScopeCancellation(string $scopeId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null): void
    {
        if ($this->scopeRequests === null) {
            throw new LogicException('Query handlers are read-only; only an update handler can request a cancellation scope\'s cancellation.');
        }
        if (!$this->scopesAdvertised) {
            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: cancelling a scope needs a Server that '
                .'advertises cancellation_scopes version 1.');
        }
        $command = WorkflowCommand::requestScopeCancellation($scopeId, $reason, $cleanupTimeoutSeconds);
        $opened = array_column((new CancellationScopeHistory($this->history, $this->runId))->openings, 'scope_id');
        if (!in_array($scopeId, $opened, true)) {
            throw new LogicException("An update handler can only cancel a scope this run opened; {$scopeId} is not one.");
        }
        $this->scopeRequests[] = $command;
    }

    /**
     * @internal The update handler's scope requests, in order.
     *
     * @return list<WorkflowCommand>
     */
    public function scopeRequests(): array
    {
        return $this->scopeRequests ?? [];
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
