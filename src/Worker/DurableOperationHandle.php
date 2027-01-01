<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Fiber;
use LogicException;

final class DurableOperationHandle
{
    private ?WorkflowContext $context = null;

    public function __construct(
        public readonly int|string $key,
        public readonly int $index,
        public readonly string $kind,
        public readonly string $identity,
        public readonly int $baseSequence,
        public readonly int $size,
        public readonly string $selectionGroupId,
        public readonly DeferredWorkflowOperation|ParallelWorkflowCommand $operation,
        public readonly string $workflowId,
        public readonly string $runId,
        private readonly ?UnstartedOperation $unstarted = null,
        private readonly bool $lost = false,
    ) {
    }

    public function await(): mixed
    {
        if (Fiber::getCurrent() === null) {
            throw new LogicException('A durable operation handle may only be awaited by an active workflow Fiber.');
        }

        if ($this->unstarted !== null) {
            return $this->unstarted->await($this);
        }

        return $this->context === null ? WorkflowFiberSuspension::suspend($this) : $this->context->awaitHandle($this);
    }

    /**
     * @internal A condition that lost its race. Awaiting it is always a new wait, whose time limit starts anew. So it doesn't
     * matter when the Server ended the first wait, which can be while the worker starts the new one (#1022).
     */
    public function lostCondition(): ?WorkflowCommand
    {
        return $this->lost ? $this->condition() : null;
    }

    /** @internal Whether this condition won its race. If it came true in this task, its end isn't in history yet. */
    public function isWonCondition(): bool
    {
        return !$this->lost && $this->condition() !== null;
    }

    private function condition(): ?WorkflowCommand
    {
        $command = $this->operation instanceof DeferredWorkflowOperation ? $this->operation->command : null;

        return $command?->type === 'open_condition_wait' ? $command : null;
    }

    /** @internal The workflow that waits for the operation. */
    public function in(WorkflowContext $context): void
    {
        $this->context = $context;
    }

    /**
     * Stops an activity or a timer that lost a `select()`. If it has ended, nothing happens. A condition that lost is over anyway.
     *
     * @throws LogicException for a child workflow or a group: cancel the scope that it was started in instead
     */
    public function cancel(): void
    {
        if (Fiber::getCurrent() === null) {
            throw new LogicException('A durable operation handle may only be cancelled by an active workflow Fiber.');
        }

        if ($this->unstarted !== null) {
            $this->unstarted->cancel();

            return;
        }
        if (in_array($this->kind, ['child', 'group'], true)) {
            throw new LogicException("cancel() stops an activity or a timer that lost a select(), not a child workflow or a group. To stop '{$this->key}', "
                .'call select() in a cancellationScope() and cancel the scope.');
        }
        if (in_array($this->kind, ['activity', 'timer'], true)) {
            WorkflowFiberSuspension::suspend(new CancelDurableOperationCommand($this));
        }
    }
}
