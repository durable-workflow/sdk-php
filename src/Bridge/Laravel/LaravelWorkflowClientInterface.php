<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\WorkflowHandleInterface;

/** Laravel workflow starts by service class or protocol type and class-shaped handles. */
interface LaravelWorkflowClientInterface
{
    /**
     * @param string $workflowService An attributed service class or a protocol workflow type.
     * @param list<mixed> $input
     */
    public function start(
        string $workflowService,
        array $input = [],
        ?string $workflowId = null,
        ?WorkflowStartOptions $options = null,
    ): WorkflowHandleInterface;

    /** @param class-string $workflowService */
    public function handle(
        string $workflowService,
        string $workflowId,
        ?string $selectedRunId = null,
    ): WorkflowHandleInterface;
}
