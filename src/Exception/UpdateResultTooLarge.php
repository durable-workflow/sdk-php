<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** What an update handler returned is too large for the Server. The update fails, and the workflow goes on. */
final class UpdateResultTooLarge extends DurableWorkflowException
{
    /** The failure's type on the wire, the same in every SDK. */
    public const FAILURE_TYPE = 'UpdateResultTooLarge';

    public function __construct(string $why)
    {
        parent::__construct("The update's result is too large: ".$why);
    }
}
