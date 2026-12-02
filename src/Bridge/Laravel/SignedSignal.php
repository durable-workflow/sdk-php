<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

/** @internal The run, payload and command key authorized by a signed URL. */
final class SignedSignal
{
    /** @param list<mixed> $arguments */
    public function __construct(
        public readonly string $workflowId,
        public readonly string $runId,
        public readonly string $signal,
        public readonly array $arguments,
        public readonly string $requestId,
    ) {
    }
}
