<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

class ActivityFailed extends DurableWorkflowException
{
    /** The class that older histories record, without a reason, when an attempt's task lease is lost. */
    public const SERVER_LEASE_LOST_TYPE = 'Workflow\\V2\\Exceptions\\ActivityLeaseExpiredException';
    /**
     * The reason code every SDK reports, as the failure `type`, when a Worker
     * releases a claim it can no longer maintain. Identical across SDKs and
     * matchable in a retry policy's `non_retryable_error_types`.
     */
    public const WORKER_LOST_TYPE = 'worker_lost';
    /** The failure `class` this SDK reports with it; each SDK names its own. */
    public const WORKER_LOST_CLASS = 'DurableWorkflow\\Worker\\ActivityWorkerLost';

    /** @param array<string, mixed>|null $failure */
    public function __construct(
        string $message,
        public readonly ?string $activityType = null,
        public readonly ?string $failureType = null,
        public readonly bool $nonRetryable = false,
        public readonly ?array $failure = null,
        public readonly ?string $historyEventType = null,
    ) {
        parent::__construct($message);
    }

    /** @return list<ActivityFailureCause> The recorded causes in their original order. */
    public function causes(): array
    {
        if ($this->historyEventType !== 'ActivityFailed') {
            return [];
        }

        return ActivityFailureCause::fromRecordedException($this->failure['exception'] ?? null);
    }

    /**
     * Why the attempt lost its worker, or null when it failed for another
     * reason: `lease_expired` or `worker_deregistered` (settled by the Server),
     * or `worker_lost` (released by a Worker that could not keep its lease).
     * The attempt's callback may not have finished, so retrying on this reason
     * is the caller's choice; the default retry policy is unchanged.
     */
    public function leaseLossReason(): ?string
    {
        if (in_array(self::WORKER_LOST_TYPE, [$this->failureType, $this->failure['exception_type'] ?? null], true)) {
            return 'worker_lost';
        }
        // Only the Server's own settlement writes the reason. The type and the class come from the program that failed.
        $event = $this->historyEventType === 'ActivityFailed' ? $this->failure : null;
        $old = ($event['exception_class'] ?? null) === self::SERVER_LEASE_LOST_TYPE;
        $reason = $event['failure_reason'] ?? ($old ? 'lease_expired' : null);

        return in_array($reason, ['lease_expired', 'worker_deregistered'], true) ? $reason : null;
    }
}
