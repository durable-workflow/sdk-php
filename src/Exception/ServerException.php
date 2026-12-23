<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use Throwable;

class ServerException extends DurableWorkflowException
{
    /** @param array<string, mixed>|list<mixed>|null $details */
    public function __construct(
        string $message,
        public readonly int $status,
        public readonly ?string $reason = null,
        public readonly ?array $details = null,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, $status, $previous);
    }

    /**
     * PHP prints this for an uncaught exception. The message of a missing Server or a refused token says what to do, so
     * the printout has only that and the caller's own lines. getPrevious() and getTraceAsString() still have the rest.
     */
    public function __toString(): string
    {
        if (!$this->isTransientConnectionFailure() && !in_array($this->status, [401, 403], true)) {
            return parent::__toString();
        }
        $lines = [];
        foreach ($this->getTrace() as $call) {
            if (isset($call['file']) && !str_starts_with($call['file'], dirname(__DIR__).DIRECTORY_SEPARATOR)) {
                $lines[] = sprintf('#%d %s(%d)', count($lines), $call['file'], $call['line'] ?? 0);
            }
        }

        return static::class.': '.$this->getMessage().($lines === [] ? '' : "\nCalled from:\n".implode("\n", $lines));
    }

    public function isTransientConnectionFailure(): bool
    {
        $transport = $this->getPrevious();

        return $this->status === 0
            && $transport instanceof TransportException
            && $transport->status === null
            && $transport->transientConnectionFailure;
    }

    /** A temporary upstream HTTP failure without a Server protocol envelope. */
    public function isTransientUpstreamFailure(): bool
    {
        $transport = $this->getPrevious();

        return in_array($this->status, [502, 503, 504, 520, 521, 522, 523, 524, 530], true)
            && $this->reason === null && $this->details === null
            && $transport instanceof TransportException
            && $transport->status === $this->status && $transport->response === null;
    }

    /** Whether the Server explicitly refused admission and requested a same-identity retry. */
    public function isStorageAdmissionFailure(?string $pollRequestId = null): bool
    {
        $response = $this->details;
        if ($this->status !== 503
            || !in_array($this->reason, ['storage_pressure', 'storage_admission_unavailable'], true)
            || $response === null || array_is_list($response)
            || ($response['reason'] ?? null) !== $this->reason
            || ($response['retryable'] ?? null) !== true
            || !is_int($response['retry_after_seconds'] ?? null)
            || $response['retry_after_seconds'] <= 0
            || !in_array($response['storage_state'] ?? null, ['draining', 'fenced'], true)
            || ($this->reason === 'storage_admission_unavailable' && $response['storage_state'] !== 'fenced')
            || (array_key_exists('request_admitted', $response) && $response['request_admitted'] !== false)) {
            return false;
        }

        if ($pollRequestId === null) {
            // Payload uploads are content-addressed and precede submission of
            // the completion. A late upload refusal can safely reuse its bytes.
            return ($response['request_admitted'] ?? null) === false
                || ($this instanceof ExternalPayloadException && !array_key_exists('request_admitted', $response));
        }

        // A refused claim does not resolve a prior request's uncertain outcome.
        // Preserve its poll identity even when pressure starts during a long poll.
        return array_key_exists('task', $response) && $response['task'] === null
            && ($response['poll_status'] ?? null) === $this->reason
            && ($response['poll_request_id'] ?? null) === $pollRequestId
            && ($response['retry_same_poll_request_id'] ?? null) === true
            && ($response['claim_admitted'] ?? null) === false;
    }

    /** A backend failure whose workflow-task mutation can be retried with the same lease fence. */
    public function isWorkflowTaskBackendUnavailable(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $operation = 'heartbeat_workflow_task',
    ): bool
    {
        $response = $this->details;

        return in_array($operation, ['heartbeat_workflow_task', 'complete_workflow_task'], true)
            && $this->status === 503
            && $this->reason === 'backend_unavailable'
            && $response !== null && !array_is_list($response)
            && ($response['reason'] ?? null) === 'backend_unavailable'
            && ($response['operation'] ?? null) === $operation
            && ($response['outcome'] ?? null) === 'unknown'
            && ($response['retryable'] ?? null) === true
            && ($response['task_id'] ?? null) === $taskId
            && ($response['lease_owner'] ?? null) === $leaseOwner
            && ($response['worker_id'] ?? null) === $leaseOwner
            && array_key_exists('task_queue', $response) && $response['task_queue'] === null
            && ($response['workflow_task_attempt'] ?? null) === $attempt
            && is_int($response['retry_after_seconds'] ?? null)
            && $response['retry_after_seconds'] > 0;
    }

    /** A completion explicitly deferred before commit, under the original lease. */
    public function isWorkflowTaskCompletionDeferred(string $taskId, string $leaseOwner, int $attempt): bool
    {
        return $this->workflowCompletionLockPressureState($taskId, $leaseOwner, $attempt) === false;
    }

    /** A committed completion whose publication needs same-fence reconciliation. */
    public function isWorkflowTaskCompletionPublicationDeferred(string $taskId, string $leaseOwner, int $attempt): bool
    {
        return $this->workflowCompletionLockPressureState($taskId, $leaseOwner, $attempt) === true;
    }

    private function workflowCompletionLockPressureState(string $taskId, string $leaseOwner, int $attempt): ?bool
    {
        $response = $this->details;
        if ($taskId === '' || $leaseOwner === '' || $attempt < 1
            || $this->status !== 503 || $this->reason !== 'backend_lock_pressure'
            || $response === null || array_is_list($response)
            || ($response['reason'] ?? null) !== 'backend_lock_pressure'
            || ($response['operation'] ?? null) !== 'complete_workflow_task'
            || ($response['outcome'] ?? null) !== 'deferred'
            || ($response['task_id'] ?? null) !== $taskId
            || ($response['lease_owner'] ?? null) !== $leaseOwner
            || ($response['workflow_task_attempt'] ?? null) !== $attempt
            || ($response['retryable'] ?? null) !== true
            || !is_bool($response['recorded'] ?? null)
            || !is_int($response['retry_after_seconds'] ?? null)
            || $response['retry_after_seconds'] < 1 || $response['retry_after_seconds'] > 5
            || !is_array($response['backend'] ?? null)
            || ($response['backend']['lock_pressure'] ?? null) !== true) {
            return null;
        }

        // Do not shorten a Server delay beyond the managed worker's five-second
        // retry ceiling. Missing/ambiguous recorded state is never unrecorded.
        return $response['recorded'];
    }

    /** A backend failure whose activity completion can be retried with the same attempt and lease. */
    public function isActivityTaskBackendUnavailable(string $taskId, string $attemptId, string $leaseOwner): bool
    {
        $response = $this->details;

        return $this->status === 503
            && $this->reason === 'backend_unavailable'
            && $response !== null && !array_is_list($response)
            && ($response['reason'] ?? null) === 'backend_unavailable'
            && ($response['operation'] ?? null) === 'complete_activity_task'
            && ($response['outcome'] ?? null) === 'unknown'
            && ($response['retryable'] ?? null) === true
            && ($response['task_id'] ?? null) === $taskId
            && ($response['activity_attempt_id'] ?? null) === $attemptId
            && ($response['lease_owner'] ?? null) === $leaseOwner
            && ($response['worker_id'] ?? null) === $leaseOwner
            && array_key_exists('task_queue', $response) && $response['task_queue'] === null
            && is_int($response['retry_after_seconds'] ?? null)
            && $response['retry_after_seconds'] > 0;
    }

    /** Runtime discovery (cluster info) failed before this request was sent, so it may be repeated. */
    public function isPayloadDiscoveryUnavailable(): bool
    {
        $details = $this->details;

        return $this instanceof ExternalPayloadException
            && $this->status === 503
            && $this->reason === 'payload_discovery_unavailable'
            && $details !== null && !array_is_list($details)
            && ($details['request_admitted'] ?? null) === false
            && ($details['retryable'] ?? null) === true;
    }

    /** Discovery failed before any activity-completion request was submitted. */
    public function isActivityCompletionPayloadDiscoveryUnavailable(string $taskId, string $attemptId, string $leaseOwner): bool
    {
        $details = $this->details;
        $cause = $this->getPrevious();

        return $this instanceof ExternalPayloadException
            && $this->status === 503
            && $this->reason === 'payload_discovery_unavailable'
            && $details !== null && !array_is_list($details)
            && ($details['reason'] ?? null) === 'payload_discovery_unavailable'
            && ($details['operation'] ?? null) === 'complete_activity_task'
            && ($details['request_admitted'] ?? null) === false
            && ($details['retryable'] ?? null) === true
            && ($details['task_id'] ?? null) === $taskId
            && ($details['activity_attempt_id'] ?? null) === $attemptId
            && ($details['lease_owner'] ?? null) === $leaseOwner
            && is_int($details['retry_after_seconds'] ?? null)
            && $details['retry_after_seconds'] > 0
            && $cause instanceof TransportException
            && $cause->status === 503
            && ($cause->response['reason'] ?? null) === 'backend_unavailable'
            && ($cause->response['operation'] ?? null) === 'cluster_info';
    }
}
