<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * A newly claimed update's arguments do not decode or bind to its handler.
 *
 * The worker fails that update with this reason and fixed text. The workflow
 * task and the run continue.
 */
final class UpdateArgumentDecodeFailed extends DurableWorkflowException
{
    public const REASON = 'update_argument_decode_failed';

    public const MESSAGE = 'PHP update arguments could not be decoded for the registered handler.';

    public function __construct(
        public readonly string $workflowType,
        public readonly string $updateName,
    ) {
        parent::__construct(self::MESSAGE);
    }
}
