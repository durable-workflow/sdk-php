<?php

declare(strict_types=1);

namespace DurableWorkflow\Failure;

use DurableWorkflow\Exception\ActivityFailure;
use Throwable;

/** @internal Classifies one activity failure across its PHP cause chain. */
final class ActivityFailureClassification
{
    private function __construct(
        public readonly ActivityFailure $cause,
        public readonly bool $nonRetryable,
    ) {
    }

    public static function fromThrowable(Throwable $error): ?self
    {
        $selected = null;
        $nonRetryable = false;
        for ($cause = $error; $cause !== null; $cause = $cause->getPrevious()) {
            if ($cause instanceof ActivityFailure) {
                $selected = $cause;
                $nonRetryable = $nonRetryable || $cause->nonRetryable;
            }
        }

        return $selected === null ? null : new self($selected, $nonRetryable);
    }
}
