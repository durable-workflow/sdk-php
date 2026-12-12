<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

use Throwable;

/**
 * A portable, application-authored cause in an activity failure's `previous` chain.
 *
 * Chain causes under the classified {@see ActivityFailure} through `previous`,
 * immediate cause first. When the Server advertises
 * `activity_failure_cause_chain` version 1, the Worker reports each cause's
 * type and message in order. The chain stops at the first link that is not a
 * `FailureCause` or cannot be represented within the advertised bounds.
 * A cause never changes the reported type, non-retryable flag, details or
 * retry decision; those come from the classified activity failure alone.
 * PHP class names, stack traces and source locations are never reported.
 */
final class FailureCause extends DurableWorkflowException
{
    public function __construct(
        public readonly string $failureType,
        string $message,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, previous: $previous);
    }
}
