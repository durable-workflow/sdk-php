<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * A cancellation scope opened by {@see WorkflowContext::cancellationScope()}.
 *
 * Activities, timers and child workflows started while the scope's body runs
 * belong to it, including deferred operations awaited after the body returns.
 * cancel() records a request for the scope's cancellation when the workflow
 * task completes. The workflow keeps running. On a later task, at the next
 * await inside the scope, the Server fences the scope's activities and timers
 * and asks its children to cancel under their cancellation_policy. That await
 * then throws {@see \DurableWorkflow\Exception\WorkflowCancelled}, which the
 * workflow can catch to continue.
 */
final class CancellationScope
{
    /** @internal Created by WorkflowContext when the scope's opening has committed. */
    public function __construct(
        private readonly WorkflowContext $context,
        public readonly string $id,
        public readonly string $parentId,
        public readonly bool $shieldParent,
    ) {
    }

    /**
     * Request this scope's cancellation.
     *
     * The request is a durable command at the next authored sequence, so replay
     * matches it like any other step. It never throws the cancellation itself.
     *
     * @param string|null $reason at most 1000 characters
     * @param int|null $cleanupTimeoutSeconds 1 to 3600; the Server defaults to 30
     * A Server without cancellation_scopes version 1 fails the workflow task with
     * `cancellation_scope_execution_not_supported` before anything is recorded.
     *
     * @throws \InvalidArgumentException for a reason or timeout outside the contract
     */
    public function cancel(?string $reason = null, ?int $cleanupTimeoutSeconds = null): void
    {
        $this->context->requestScopeCancellation($this, $reason, $cleanupTimeoutSeconds);
    }

    /** @internal */
    public function belongsTo(WorkflowContext $context): bool
    {
        return $this->context === $context;
    }
}
