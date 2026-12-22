<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DateInterval;
use DateTimeInterface;
use DurableWorkflow\WorkflowHandleInterface;

/**
 * Laravel workflow operations addressed by durable workflow ID.
 *
 * The SDK's client and fake also have requestCancellation(). The next major release declares it here; until then
 * an application's own implementation may lack it.
 *
 * @method array<string, mixed> requestCancellation(string $workflowId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null) Cancel a run and let its workflow clean up first. Needs workers with cooperative cancellation; without them the run closes when the cleanup time is over.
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

    /** Close the run at once, without its cleanup. To let the workflow clean up first, use requestCancellation(). */
    public function cancel(string $workflowId, ?string $reason = null): void;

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
