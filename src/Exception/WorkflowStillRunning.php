<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * This client stopped waiting for a result. The run goes on, and its result can be read later.
 *
 * It extends WorkflowTimedOut, which was thrown here before.
 */
final class WorkflowStillRunning extends WorkflowTimedOut
{
}
