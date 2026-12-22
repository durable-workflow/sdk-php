<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** The Server closed the run at its execution or run timeout. See WorkflowStillRunning for a client that stopped waiting. */
class WorkflowTimedOut extends DurableWorkflowException
{
}
