<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** The worker cannot bind an ActivityCompleted result to the workflow's declared kind. */
final class ActivityResultTypeMismatch extends DurableWorkflowException
{
    public const REASON = 'payload_type_mismatch';

    /** The normalized codec error reported beside the reason. */
    public readonly string $codecError;

    public function __construct(
        public readonly string $activityType,
        public readonly ?int $sequence,
        public readonly string $expected,
        public readonly string $actual,
    ) {
        $this->codecError = HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH;
        parent::__construct(sprintf(
            'ActivityCompleted result for %s expected %s, received %s.',
            $activityType,
            $expected,
            $actual,
        ));
    }
}
