<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use DurableWorkflow\Worker\CancellationContext;
use DurableWorkflow\Worker\ScopedCancellationContext;

/**
 * A cooperative cancellation request delivered at an authored call, or a
 * workflow result that closed cancelled.
 *
 * Timeout cleanup delivers the {@see WorkflowTimeoutCleanupRequested}
 * subtype, so handlers that catch this class also run on timeout cleanup.
 */
class WorkflowCancelled extends DurableWorkflowException
{
    /**
     * @param array{type: string|null, message: string}|null $cleanupFailure The error that ended the cleanup of a
     *     cancelled run. Only a client gets it, when it asks for the result.
     */
    public function __construct(
        string $message = '',
        int $code = 0,
        ?\Throwable $previous = null,
        public readonly ?string $requestId = null,
        public readonly CancellationContext|ScopedCancellationContext|null $context = null,
        public readonly ?array $cleanupFailure = null,
    ) {
        parent::__construct($message, $code, $previous);
    }

    /**
     * The exception for a delivered request: the timeout cleanup subtype when
     * its context's `cause` is `timeout`.
     */
    public static function forContext(
        ?string $requestId,
        CancellationContext|ScopedCancellationContext|null $context,
        ?string $message = null,
    ): self {
        if ($context instanceof CancellationContext && $context->isTimeout()) {
            return $message === null
                ? new WorkflowTimeoutCleanupRequested(requestId: $requestId, context: $context)
                : new WorkflowTimeoutCleanupRequested($message, requestId: $requestId, context: $context);
        }

        return new self($message ?? 'Workflow cancellation was requested.', requestId: $requestId, context: $context);
    }

    /**
     * @internal What a client gets for a run that closed as cancelled.
     *
     * @param mixed $cleanupFailure The Server's record of the failed cleanup, if there is one.
     */
    public static function closed(mixed $reason, mixed $cleanupFailure): self
    {
        $message = is_string($reason) && $reason !== '' ? $reason : 'Workflow was cancelled.';
        if (!is_array($cleanupFailure) || !is_string($cleanupFailure['message'] ?? null)) {
            return new self($message);
        }
        $type = is_string($cleanupFailure['type'] ?? null) ? $cleanupFailure['type'] : null;
        $error = ($type === null ? '' : $type.': ').$cleanupFailure['message'];

        return new self("$message (The cleanup failed: $error)",
            cleanupFailure: ['type' => $type, 'message' => $cleanupFailure['message']]);
    }
}
