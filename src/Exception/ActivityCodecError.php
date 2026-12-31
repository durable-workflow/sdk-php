<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * No payload can hold an activity's result or the details of its heartbeat.
 * `heartbeat()` throws it before anything is sent. An activity that doesn't
 * catch it fails for good, because another attempt would repeat its effects.
 */
final class ActivityCodecError extends ActivityFailure
{
    /** `failure.type` on the wire, the same in every SDK. */
    public const FAILURE_TYPE = 'ActivityCodecError';

    public function __construct(string $message)
    {
        parent::__construct(self::FAILURE_TYPE, $message, nonRetryable: true);
    }
}
