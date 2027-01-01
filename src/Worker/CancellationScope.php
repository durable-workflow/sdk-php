<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * A cancellation scope opened by {@see WorkflowContext::cancellationScope()}.
 *
 * Activities, timers and child workflows started while the scope's body runs
 * belong to it, including deferred operations awaited after the body returns.
 * cancel() records a request for the scope's cancellation when the workflow
 * task completes. The workflow keeps running. On a later task, the Server
 * fences the scope's open activities and timers and asks its children to
 * cancel under their cancellation_policy. If the workflow waits inside the
 * scope then, that await throws {@see \DurableWorkflow\Exception\WorkflowCancelled},
 * which the workflow can catch to continue. If the scope's body is over, the
 * workflow goes on without an exception, and gets it where it awaits a step
 * that was still open. A child with the policy wait_cancellation_completed
 * holds it until the child has ended.
 *
 * What needs no waiting goes on, also in a cancelled scope: a step that ended
 * before the cancellation gives its result or its error, and a condition that
 * is already true returns. But the step at whose await the workflow got the
 * cancellation counts as open, even if it had just ended: each later await of
 * it gives the cancellation too.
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
