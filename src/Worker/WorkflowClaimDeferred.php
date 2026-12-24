<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * @internal Leave the current workflow task claim without completing or
 * failing it: the Server parked this workflow and released the claim, or
 * the worker isn't registered for what the replay requires, so the claim is
 * left to its lease.
 */
final class WorkflowClaimDeferred extends WorkflowClaimAborted
{
}
