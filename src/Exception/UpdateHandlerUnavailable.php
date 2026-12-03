<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * This worker has no handler for an update that history records as successful.
 *
 * The workflow task faults without blocking replay, so a worker that registers
 * the handler can continue the same run.
 */
final class UpdateHandlerUnavailable extends DurableWorkflowException
{
    public const REASON = 'update_handler_unavailable';

    public function __construct(
        public readonly string $workflowType,
        public readonly string $updateName,
        public readonly int $sequence,
    ) {
        parent::__construct(sprintf(
            'No update handler is registered for committed update %s.%s at history sequence %d.',
            $workflowType,
            $updateName,
            $sequence,
        ));
    }
}
