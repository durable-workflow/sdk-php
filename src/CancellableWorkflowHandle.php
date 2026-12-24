<?php

declare(strict_types=1);

namespace DurableWorkflow;

/** A workflow handle that can cancel or terminate its run. */
interface CancellableWorkflowHandle extends WorkflowHandleInterface
{
    /**
     * Cancel the run. Its workflow cleans up first. To close the run at once, use terminate().
     *
     * @return array<string, mixed> the Server's answer, see {@see Client::cancelWorkflow()}. Some runs close without a cleanup.
     */
    public function cancel(?string $reason = null, ?int $cleanupTimeoutSeconds = null): array;

    /** Close the run at once, without its cleanup. */
    public function terminate(?string $reason = null): void;
}
