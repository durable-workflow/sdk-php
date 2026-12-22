<?php

declare(strict_types=1);

namespace DurableWorkflow;

/** Optional capability exposed by workflow handles that can cancel their run. */
interface CancellableWorkflowHandle extends WorkflowHandleInterface
{
    /** Close the run at once, without its cleanup. To let the workflow clean up first, use requestCancellation(). */
    public function cancel(?string $reason = null): void;
}
