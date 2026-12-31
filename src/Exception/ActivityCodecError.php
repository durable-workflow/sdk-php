<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * No payload can hold an activity's result. The attempt is reported as a
 * non-retryable failure: the activity's code has already run, and another
 * attempt would repeat its effects.
 */
final class ActivityCodecError extends DurableWorkflowException
{
    /** `failure.type` and `failure.class` on the wire, the same in every SDK. */
    public const FAILURE_TYPE = 'ActivityCodecError';
}
