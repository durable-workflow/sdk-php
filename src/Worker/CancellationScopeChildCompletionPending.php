<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ServerException;

/**
 * @internal A scope delivery waits for a wait_cancellation_completed (or already closed)
 * child's resolution. The Server recorded the receipts so far. The child's close wakes
 * the parent, and the worker delivers again on that task.
 */
final class CancellationScopeChildCompletionPending extends \RuntimeException
{
    public const REASON = 'cancellation_scope_child_completion_not_established';

    public function __construct(ServerException $refusal)
    {
        parent::__construct(self::REASON.': the scope delivery waits for a child workflow to close.', previous: $refusal);
    }

    public static function matches(\Throwable $error): bool
    {
        return $error instanceof ServerException && $error->status === 409 && $error->reason === self::REASON;
    }
}
