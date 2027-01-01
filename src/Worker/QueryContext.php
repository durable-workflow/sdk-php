<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use LogicException;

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

    /** @var list<WorkflowCommand> */
    private array $scopeRequests = [];

    /** The update that this handler answers. Null for a query, which is read-only. */
    private ?string $updateId = null;

    /** @var list<array<string, mixed>> A query sees everything recorded, and an update what came before it. */
    public readonly array $history;

    /** A query or an update has no time of its own. */
    public function replayNow(): DateTimeImmutable
    {
        throw new ReplayClockUnavailable('replayNow() works only in the code of the workflow itself, and not in a query or an update.');
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     * @param int|null $end the number of events that the handler sees, null for all
     */
    public function __construct(
        public readonly string $workflowId,
        public readonly string $runId,
        array $history,
        public readonly array $task,
        ?int $end = null,
    ) {
        $this->history = AppliedMessages::withoutWithdrawn($history, $end);
    }

    /** @internal The Worker lets an update handler request scope cancellation. */
    public function allowScopeRequests(string $updateId): void
    {
        $this->updateId = $updateId;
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
        if ($this->updateId === null) {
            throw new LogicException('Query handlers are read-only; only an update handler can request a cancellation scope\'s cancellation.');
        }
        $command = WorkflowCommand::requestScopeCancellation($scopeId, $reason, $cleanupTimeoutSeconds, $this->updateId);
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
        return $this->scopeRequests;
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
