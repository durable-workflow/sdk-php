<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use InvalidArgumentException;

/** @internal Which attempt of a local activity the worker runs, and whether an answer is about it. */
final class PreparedLocalActivityAttempt
{
    /** @var array<string, mixed>|null Original scope fence, never renewed callback authority. */
    private ?array $scopeFence = null;

    private function __construct(
        public readonly string $taskId,
        public readonly string $runId,
        public readonly string $leaseOwner,
        public readonly int $workflowTaskAttempt,
        public readonly string $executionId,
        public readonly string $attemptId,
        public readonly string $workerAttemptId,
        public readonly int $attemptNumber,
        public readonly string $cancellationScopeId,
    ) {
    }

    /**
     * @param array<string, mixed> $response
     * @param array<string, string>|null $expectedCleanup
     */
    public static function fromPreparation(
        array $response, string $taskId, string $runId, string $owner, int $epoch, string $nonce,
        ?array $expectedCleanup = null,
        string $cancellationScopeId = 'root',
    ): self
    {
        if ($epoch < 1 || trim($taskId) === '' || trim($runId) === '' || trim($owner) === '' || trim($nonce) === ''
            || trim($cancellationScopeId) === ''
            || ($response['prepared'] ?? null) !== true || !is_bool($response['duplicate'] ?? null)
            || !array_key_exists('reason', $response) || $response['reason'] !== null
            || ($response['workflow_task_id'] ?? null) !== $taskId
            || ($response['workflow_task_attempt'] ?? null) !== $epoch
            || ($response['lease_owner'] ?? null) !== $owner
            || ($response['worker_attempt_id'] ?? null) !== $nonce
            || !is_int($response['attempt_number'] ?? null) || $response['attempt_number'] < 1) {
            throw new InvalidArgumentException('Local admission does not match its original workflow claim and worker nonce.');
        }
        self::validateCleanup($response, $expectedCleanup, $cancellationScopeId);
        self::requireTimes($response, ['server_time', 'lease_expires_at']);

        return new self($taskId, $runId, $owner, $epoch, self::text($response, 'activity_execution_id'),
            self::text($response, 'activity_attempt_id'), $nonce, $response['attempt_number'],
            $cancellationScopeId);
    }

    /**
     * Validate the accepted scope membership and immutable stop fact. This
     * observation cannot renew a lease or authorize workflow cleanup.
     * @param array<string, mixed> $response
     */
    public function scopedCancellation(array $response): ScopedCancellationContext
    {
        $this->validateIdentity($response);
        $snapshot = $response['cancellation_scope'] ?? null;
        $fields = ['schema', 'workflow_run_id', 'scope_id', 'request_id',
            'request_history_event_id', 'cancellation', 'authority_deadline_at'];
        if (($response['active'] ?? null) !== false || ($response['stop_required'] ?? null) !== true
            || ($response['renewed'] ?? null) !== false || ($response['fenced'] ?? null) !== true
            || !in_array($response['reason'] ?? null, ['cancellation_scope_requested', 'cancellation_scope_deadline_expired'], true)
            || ($response['cancellation_request'] ?? null) !== null
            || !is_array($snapshot) || count($snapshot) !== count($fields)
            || array_diff($fields, array_keys($snapshot)) !== []
            || $snapshot['schema'] !== 'durable-workflow.activity-scope-cancellation/v1'
            || $snapshot['workflow_run_id'] !== $this->runId
            || $snapshot['scope_id'] !== $this->cancellationScopeId || !is_array($snapshot['cancellation'])) {
            throw new InvalidArgumentException('Prepared scope stop does not fence its authored membership.');
        }
        self::text($response, 'history_refresh_page_token');
        $eventId = self::text($response, 'cancellation_history_event_id');
        self::text($snapshot, 'request_history_event_id');
        $context = ScopedCancellationContext::fromArray($snapshot['cancellation']);
        $deadline = self::timestamp($snapshot['authority_deadline_at']);
        if ($context->workflowRunId !== $this->runId || $context->scopeId !== $this->cancellationScopeId
            || $snapshot['request_id'] !== $context->requestId
            || $deadline > $context->deadline() || $deadline <= $context->requestedAt()) {
            throw new InvalidArgumentException('Prepared scope stop changed its original request or deadline.');
        }
        $fact = [...$snapshot, 'cancellation' => $context->toArray(),
            'authority_deadline_at' => $deadline->format('U.u'), 'cancellation_history_event_id' => $eventId];
        ksort($fact);
        if ($this->scopeFence !== null && $fact !== $this->scopeFence) {
            throw new InvalidArgumentException('Prepared scope stop replaced its accepted cancellation fact.');
        }
        $this->scopeFence = $fact;

        return $context;
    }

    /**
     * The answer to a lease question or a heartbeat. The Server decides about the limits, the lease and the cleanup, so each newer
     * answer counts as it is. It can show a heartbeat whose own answer was lost, or the time of another Server's clock.
     *
     * @param array<string, mixed> $response
     */
    public function validateObservation(array $response): void
    {
        $this->validateIdentity($response);
        if (!is_bool($response['active'] ?? null)) {
            throw new InvalidArgumentException('The answer about a local activity does not say whether it may go on.');
        }
        if ($response['active']) {
            self::requireTimes($response, ['server_time', 'lease_expires_at', 'workflow_lease_expires_at']);
        }
    }

    /**
     * @param array<string, mixed> $response
     * @param list<string> $fields
     */
    private static function requireTimes(array $response, array $fields): void
    {
        foreach ($fields as $field) {
            self::timestamp($response[$field] ?? null);
        }
    }

    /**
     * @param array<string, mixed> $response
     * @param array<string, mixed>|null $expected
     */
    private static function validateCleanup(array $response, ?array $expected, string $operationScope): void
    {
        $actual = $response['cancellation_cleanup'] ?? null;
        if ($expected === null) {
            if ($actual !== null) {
                throw new InvalidArgumentException('Local receipt invented cancellation cleanup authority.');
            }
            return;
        }
        $fields = ['request_id', 'root_request_id', 'delivery_history_event_id', 'cleanup_deadline_at'];
        if (array_key_exists('scope_id', $expected)) {
            $fields = [...$fields, 'scope_id', 'operation_scope_id', 'preparation_history_event_id', 'authority_deadline_at'];
            if (($expected['scope_id'] ?? null) === 'root'
                || ($expected['operation_scope_id'] ?? null) !== $operationScope
                || ($response['cancellation_scope_id'] ?? $operationScope) !== $operationScope
                || self::timestamp($expected['authority_deadline_at'] ?? null) > self::timestamp($expected['cleanup_deadline_at'] ?? null)) {
                throw new InvalidArgumentException('Local cleanup changed its original authored scope or authority ceiling.');
            }
        }
        if (!is_array($actual) || count($actual) !== count($fields) || count($expected) !== count($fields)) {
            throw new InvalidArgumentException('Local receipt changed canonical cancellation cleanup authority.');
        }
        foreach ($fields as $field) {
            $original = self::text($expected, $field);
            $value = self::text($actual, $field);
            if (in_array($field, ['cleanup_deadline_at', 'authority_deadline_at'], true)
                ? self::timestamp($original) != self::timestamp($value) : $original !== $value) {
                throw new InvalidArgumentException('Local receipt changed canonical cancellation cleanup authority.');
            }
        }
    }

    /** @param array<string, mixed> $response */
    public function validateOutcome(array $response): void
    {
        $this->validateIdentity($response);
        $kind = $response['event_type'] ?? null;
        if (($response['recorded'] ?? null) !== true || !is_bool($response['duplicate'] ?? null)
            || ($response['workflow_run_id'] ?? null) !== $this->runId
            || ($response['worker_attempt_id'] ?? null) !== $this->workerAttemptId
            || !array_key_exists('reason', $response) || $response['reason'] !== null
            || !in_array($kind, ['ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityRetryScheduled'], true)
            // Before a retry, the worker keeps its task if another attempt of it still runs.
            || !is_bool($response['claim_released'] ?? null) || ($response['claim_released'] && $kind !== 'ActivityRetryScheduled')
            || !is_array($response['created_task_ids'] ?? null) || !array_is_list($response['created_task_ids'])
            || count($response['created_task_ids']) !== ($kind === 'ActivityRetryScheduled' ? 1 : 0)) {
            throw new InvalidArgumentException('Local outcome does not prove a canonical receipt for the original attempt.');
        }
        self::text($response, 'event_id');
        self::timestamp($response['recorded_at'] ?? null);
        foreach ($response['created_task_ids'] as $id) {
            self::text(['id' => $id], 'id');
        }
    }

    /** @param array<string, mixed> $response */
    private function validateIdentity(array $response): void
    {
        if (($response['activity_execution_id'] ?? null) !== $this->executionId
            || ($response['activity_attempt_id'] ?? null) !== $this->attemptId
            || ($response['workflow_task_id'] ?? null) !== $this->taskId
            || ($response['workflow_task_attempt'] ?? null) !== $this->workflowTaskAttempt
            || (array_key_exists('lease_owner', $response) && $response['lease_owner'] !== $this->leaseOwner)) {
            throw new InvalidArgumentException('Local receipt belongs to a different attempt or workflow claim.');
        }
    }

    /** @param array<string, mixed> $value */
    private static function text(array $value, string $field): string
    {
        $text = $value[$field] ?? null;
        if (!is_string($text) || trim($text) === '') {
            throw new InvalidArgumentException('Local receipt identity must be a non-empty string.');
        }
        return $text;
    }

    private static function timestamp(mixed $value): DateTimeImmutable
    {
        if (!is_string($value) || preg_match('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\z/', $value) !== 1) {
            throw new InvalidArgumentException('Local receipt timestamps require an ISO date, time and timezone.');
        }
        $timestamp = new DateTimeImmutable($value);
        $errors = DateTimeImmutable::getLastErrors();
        if ($errors !== false && ($errors['warning_count'] !== 0 || $errors['error_count'] !== 0)) {
            throw new InvalidArgumentException('Local receipt timestamp is invalid.');
        }
        return $timestamp;
    }
}
