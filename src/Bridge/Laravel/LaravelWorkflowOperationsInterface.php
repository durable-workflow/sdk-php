<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DateInterval;
use DateTimeInterface;
use DurableWorkflow\WorkflowHandleInterface;

/**
 * Laravel workflow operations addressed by durable workflow ID.
 */
interface LaravelWorkflowOperationsInterface extends LaravelWorkflowClientInterface
{
    public function workflow(string $workflowId, ?string $runId = null): WorkflowHandleInterface;

    /** @param list<mixed> $arguments */
    public function signal(string $workflowId, string $name, array $arguments = []): void;

    /** @param list<mixed> $arguments */
    public function query(string $workflowId, string $name, array $arguments = []): mixed;

    /** @param list<mixed> $arguments */
    public function update(
        string $workflowId,
        string $name,
        array $arguments = [],
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
        ?string $requestId = null,
    ): mixed;

    /**
     * Cancel the run. Its workflow cleans up first. To close the run at once, use terminate().
     *
     * @return array<string, mixed> the Server's answer, see {@see \DurableWorkflow\Client::cancelWorkflow()}. Some runs close without a cleanup.
     */
    public function cancel(string $workflowId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null): array;

    /** Close the run at once, without its cleanup. */
    public function terminate(string $workflowId, ?string $reason = null): void;

    /** @param list<mixed> $arguments */
    public function signalUrl(
        string $workflowId,
        string $runId,
        string $signal,
        array $arguments,
        DateTimeInterface|DateInterval|int $expires,
    ): string;

    public function signalUrlsSupported(): bool;
}
