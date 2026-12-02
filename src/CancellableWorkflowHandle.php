<?php

declare(strict_types=1);

namespace DurableWorkflow;

/** Optional capability exposed by workflow handles that can request cancellation. */
interface CancellableWorkflowHandle extends WorkflowHandleInterface
{
    public function cancel(?string $reason = null): void;
}
