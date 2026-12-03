<?php

declare(strict_types=1);

namespace DurableWorkflow;

/** An application workflow client that can leave run and execution timeouts unset. */
interface WorkflowClientWithOptionalTimeouts extends WorkflowClientInterface
{
    /**
     * @param list<mixed> $input
     * @param array<string, mixed>|null $memo
     * @param array<string, mixed>|null $searchAttributes
     */
    public function startWorkflow(
        string $workflowType,
        string $workflowId,
        string $taskQueue,
        array $input = [],
        ?int $executionTimeoutSeconds = null,
        ?int $runTimeoutSeconds = null,
        ?string $duplicatePolicy = null,
        ?array $memo = null,
        ?array $searchAttributes = null,
        ?int $priority = null,
        ?string $fairnessKey = null,
        ?int $fairnessWeight = null,
        ?string $buildId = null,
    ): WorkflowHandleInterface;
}
