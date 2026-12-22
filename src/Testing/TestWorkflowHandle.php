<?php

declare(strict_types=1);

namespace DurableWorkflow\Testing;

use DurableWorkflow\CancellableWorkflowHandle;
use InvalidArgumentException;

/** In-memory workflow handle returned by WorkflowClientFake. */
final class TestWorkflowHandle implements CancellableWorkflowHandle
{
    public function __construct(
        private readonly WorkflowClientFake $client,
        public readonly string $workflowId,
        public readonly string $workflowType = '',
        public readonly ?string $selectedRunId = null,
    ) {
        if ($workflowId === '') {
            throw new InvalidArgumentException('Workflow ID cannot be empty.');
        }
        if ($selectedRunId === '') {
            throw new InvalidArgumentException('Selected run ID cannot be empty. Pass null to follow the current run.');
        }
    }

    /** @param list<mixed> $arguments */
    public function signal(string $name, array $arguments = [], ?string $requestId = null): void
    {
        $this->client->signal($this->workflowId, $name, $arguments);
    }

    /**
     * @param list<mixed> $arguments
     * @return array<string, mixed>
     */
    public function appendMessage(string $streamName, string $messageId, array $arguments = []): array
    {
        return $this->client->appendMessage($this->workflowId, $streamName, $messageId, $arguments);
    }

    /** @param list<mixed> $arguments */
    public function query(string $name, array $arguments = []): mixed
    {
        return $this->client->query($this->workflowId, $name, $arguments);
    }

    /** @param list<mixed> $arguments */
    public function update(
        string $name,
        array $arguments = [],
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
        ?string $requestId = null,
    ): mixed {
        return $this->client->update($this->workflowId, $name, $arguments);
    }

    public function result(float $timeoutSeconds = 30.0, float $pollIntervalSeconds = 0.5): mixed
    {
        return $this->client->result($this->workflowId);
    }

    /** Record cancel(), which closes a real run at once, without its cleanup. See requestCancellation(). */
    public function cancel(?string $reason = null): void
    {
        $this->client->cancel($this->workflowId, $reason);
    }

    /**
     * Record a cancellation that lets the workflow clean up first.
     *
     * @return array<string, mixed>
     */
    public function requestCancellation(?string $reason = null, ?int $cleanupTimeoutSeconds = null): array
    {
        return $this->client->requestCancellation($this->workflowId, $reason, $cleanupTimeoutSeconds, $this->selectedRunId);
    }
}
