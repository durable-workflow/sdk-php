<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use Throwable;

/**
 * The Server refused a start that asked for timeout cleanup (422 timeout_cleanup_not_supported).
 *
 * Native admits `timeout_cleanup_seconds` only while a live worker on the run's task queue advertises
 * timeout cleanup. A PHP worker does when it runs with cooperative cancellation enabled. Nothing was
 * started. Start without the allowance, or run a worker that supports it on `taskQueue` and retry.
 * Status, reason and details are kept from the Server's answer.
 */
final class TimeoutCleanupNotSupported extends ServerException
{
    public const REASON = 'timeout_cleanup_not_supported';

    /** @param array<string, mixed>|list<mixed>|null $details */
    public function __construct(
        public readonly ?string $taskQueue,
        string $message,
        int $status,
        ?string $reason,
        ?array $details,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, $status, $reason, $details, $previous);
    }

    public static function matches(ServerException $exception): bool
    {
        return $exception->status === 422 && $exception->reason === self::REASON;
    }

    public static function fromServerException(ServerException $exception, ?string $requestedTaskQueue): self
    {
        $details = $exception->details;
        $taskQueue = is_array($details) && !array_is_list($details) && is_string($details['task_queue'] ?? null)
            ? $details['task_queue']
            : $requestedTaskQueue;

        return new self($taskQueue, $exception->getMessage(), $exception->status, $exception->reason, $details, $exception);
    }
}
