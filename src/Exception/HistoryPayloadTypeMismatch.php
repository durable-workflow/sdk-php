<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * A committed signal or update payload cannot be decoded by this worker.
 *
 * The workflow task faults without blocking replay, so a compatible worker can
 * continue the same run. The message is fixed and never names the workflow,
 * the message or its value.
 */
final class HistoryPayloadTypeMismatch extends DurableWorkflowException
{
    public const REASON = 'payload_type_mismatch';

    public function __construct(
        public readonly string $event,
        public readonly ?int $sequence,
    ) {
        parent::__construct(sprintf(
            '%s payload at history sequence %s could not be decoded by this worker.',
            $event,
            $sequence === null ? 'unknown' : (string) $sequence,
        ));
    }
}
