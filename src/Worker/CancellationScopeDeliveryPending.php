<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Exception\ServerException;

/**
 * @internal A scope delivery waits for a wait_cancellation_completed member: a child that
 * hasn't closed, or an activity that hasn't confirmed its stop. The Server recorded the
 * receipts so far. The child's close or the activity's confirmation wakes the run, and the
 * worker delivers again on that task.
 */
final class CancellationScopeDeliveryPending extends \RuntimeException
{
    public const CHILD = 'cancellation_scope_child_completion_not_established';
    public const ACTIVITY = 'cancellation_scope_activity_stop_not_acknowledged';

    private function __construct(public readonly string $reason, string $waitsFor, ?\Throwable $previous = null)
    {
        parent::__construct("{$reason}: the scope delivery waits for {$waitsFor}.", previous: $previous);
    }

    public static function child(\Throwable $error): ?self
    {
        return $error instanceof ServerException && $error->status === 409 && $error->reason === self::CHILD
            ? new self(self::CHILD, 'a child workflow to close', $error) : null;
    }

    public static function activity(): self
    {
        return new self(self::ACTIVITY, 'an activity to confirm that it stopped');
    }
}
