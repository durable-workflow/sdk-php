<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * One durable operation prepared for a {@see WorkflowContext::all()} barrier.
 *
 * @api
 */
final class DeferredWorkflowOperation
{
    /** @internal */
    public function __construct(public readonly WorkflowCommand $command)
    {
    }

    private bool $cancelled = false;

    /**
     * Leave this step out on purpose. It never starts, and the history records nothing.
     *
     * Without this, a workflow that returns before the step was started fails its workflow task with
     * {@see \DurableWorkflow\Exception\StepNeverStarted}, because the step was probably forgotten.
     */
    public function cancel(): void
    {
        $this->cancelled = true;
    }

    public function isCancelled(): bool
    {
        return $this->cancelled;
    }
}
