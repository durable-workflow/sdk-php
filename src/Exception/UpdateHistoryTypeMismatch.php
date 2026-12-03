<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * A committed update's recorded arguments or result cannot be decoded or bound by this worker.
 *
 * The workflow task faults without blocking replay, so a compatible worker can
 * continue the same run.
 */
final class UpdateHistoryTypeMismatch extends DurableWorkflowException
{
    public const REASON = 'payload_type_mismatch';

    public function __construct(
        public readonly string $workflowType,
        public readonly string $updateName,
        public readonly string $event,
        public readonly int $sequence,
    ) {
        parent::__construct(sprintf(
            '%s for committed update %s.%s at history sequence %d could not be decoded for this worker.',
            $event,
            $workflowType,
            $updateName,
            $sequence,
        ));
    }
}
