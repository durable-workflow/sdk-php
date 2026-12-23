<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel\Testing;

use DateInterval;
use DateTimeInterface;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClient;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowOperationsInterface;
use DurableWorkflow\Bridge\Laravel\SignedSignal;
use DurableWorkflow\Bridge\Laravel\SignalUrlRuntime;
use DurableWorkflow\Bridge\Laravel\SignalUrlSigner;
use DurableWorkflow\Bridge\Laravel\WorkflowServiceResolver;
use DurableWorkflow\Bridge\Laravel\WorkflowStartOptions;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Testing\AssertionFailed;
use DurableWorkflow\Testing\PassedCheck;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\WorkflowHandleInterface;

/** Laravel-native fake for workflow starts and operations. */
final class LaravelWorkflowClientFake implements LaravelWorkflowOperationsInterface, SignalUrlRuntime
{
    private readonly WorkflowClientFake $client;
    private readonly WorkflowServiceResolver $services;
    private readonly LaravelWorkflowClient $workflows;
    /** @var list<string> */
    private array $mintedSignalUrls = [];
    /** @var array<string, true> */
    private array $deliveredSignalRequests = [];
    private bool $supportsSignalUrls = true;

    public function __construct(
        private readonly ServiceConfiguration $configuration,
        ?WorkflowClientFake $client = null,
        ?WorkflowServiceResolver $services = null,
        private readonly ?SignalUrlSigner $signalUrls = null,
    ) {
        $this->client = $client ?? new WorkflowClientFake();
        $this->services = $services ?? new WorkflowServiceResolver($this->configuration);
        $this->workflows = new LaravelWorkflowClient(
            $this->client,
            $this->configuration,
            $this->services,
            $this->signalUrls,
        );
    }

    /**
     * @param string $workflowService An attributed service class or a protocol workflow type.
     * @param list<mixed> $input
     */
    public function start(
        string $workflowService,
        array $input = [],
        ?string $workflowId = null,
        ?WorkflowStartOptions $options = null,
    ): WorkflowHandleInterface {
        return $this->workflows->start($workflowService, $input, $workflowId, $options);
    }

    /** @param class-string $workflowService */
    public function handle(
        string $workflowService,
        string $workflowId,
        ?string $selectedRunId = null,
    ): WorkflowHandleInterface {
        return $this->workflows->handle($workflowService, $workflowId, $selectedRunId);
    }

    public function workflow(string $workflowId, ?string $runId = null): WorkflowHandleInterface
    {
        return $this->workflows->workflow($workflowId, $runId);
    }

    public function signal(string $workflowId, string $name, array $arguments = []): void
    {
        $this->workflows->signal($workflowId, $name, $arguments);
    }

    public function query(string $workflowId, string $name, array $arguments = []): mixed
    {
        return $this->workflows->query($workflowId, $name, $arguments);
    }

    public function update(
        string $workflowId,
        string $name,
        array $arguments = [],
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
        ?string $requestId = null,
    ): mixed {
        return $this->workflows->update($workflowId, $name, $arguments, $waitFor, $waitTimeoutSeconds, $requestId);
    }

    public function cancel(string $workflowId, ?string $reason = null): void
    {
        $this->workflows->cancel($workflowId, $reason);
    }

    /**
     * Cancel a run and let its workflow clean up first. Needs workers with cooperative cancellation;
     * without them the run closes when the cleanup time is over.
     *
     * @return array<string, mixed>
     */
    public function requestCancellation(string $workflowId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null): array
    {
        return $this->workflows->requestCancellation($workflowId, $reason, $cleanupTimeoutSeconds);
    }

    public function signalUrl(
        string $workflowId,
        string $runId,
        string $signal,
        array $arguments,
        DateTimeInterface|DateInterval|int $expires,
    ): string {
        $url = $this->workflows->signalUrl($workflowId, $runId, $signal, $arguments, $expires);
        $this->mintedSignalUrls[] = $url;

        return $url;
    }

    public function signalUrlsSupported(): bool
    {
        return $this->supportsSignalUrls && $this->signalUrls?->enabled === true;
    }

    public function setSignalUrlsSupported(bool $supported): self
    {
        $this->supportsSignalUrls = $supported;

        return $this;
    }

    /** @internal */
    public function deliverSignedSignal(SignedSignal $signal): void
    {
        if (isset($this->deliveredSignalRequests[$signal->requestId])) {
            return;
        }
        $this->client->signal($signal->workflowId, $signal->signal, $signal->arguments);
        $this->deliveredSignalRequests[$signal->requestId] = true;
    }

    public function assertSignalUrlMinted(string $url): void
    {
        if (!in_array($url, $this->mintedSignalUrls, true)) {
            throw new AssertionFailed('The expected workflow signal URL was not minted.');
        }
        PassedCheck::count();
    }

    public function setWorkflowResult(string $workflowId, mixed $result): self
    {
        $this->client->setWorkflowResult($workflowId, $result);

        return $this;
    }

    public function setQueryResult(string $workflowId, string $name, mixed $result): self
    {
        $this->client->setQueryResult($workflowId, $name, $result);

        return $this;
    }

    public function setUpdateResult(string $workflowId, string $name, mixed $result): self
    {
        $this->client->setUpdateResult($workflowId, $name, $result);

        return $this;
    }

    /**
     * @param string $workflowService An attributed service class or a protocol workflow type.
     * @param list<mixed>|null $input
     */
    public function assertWorkflowStarted(
        string $workflowService,
        ?array $input = null,
        ?string $workflowId = null,
        ?WorkflowStartOptions $options = null,
    ): void {
        $options ??= new WorkflowStartOptions();
        $this->client->assertWorkflowStarted(
            $this->services->startType($workflowService, $options->workflowType),
            $input,
            $workflowId,
            $this->configuration->taskQueue($options->taskQueue),
        );
    }

    /** @param list<mixed>|null $arguments */
    public function assertSignalSent(string $workflowId, string $name, ?array $arguments = null): void
    {
        $this->client->assertSignalSent($workflowId, $name, $arguments);
    }

    /** @param list<mixed>|null $arguments */
    public function assertQueryRequested(string $workflowId, string $name, ?array $arguments = null): void
    {
        $this->client->assertQueryRequested($workflowId, $name, $arguments);
    }

    /** @param list<mixed>|null $arguments */
    public function assertUpdateRequested(string $workflowId, string $name, ?array $arguments = null): void
    {
        $this->client->assertUpdateRequested($workflowId, $name, $arguments);
    }

    public function assertResultRequested(string $workflowId): void
    {
        $this->client->assertResultRequested($workflowId);
    }

    /**
     * @param bool|null $withCleanup true for requestCancellation(), false for cancel(), null for either
     */
    public function assertCancellationRequested(string $workflowId, ?string $reason = null, ?bool $withCleanup = null): void
    {
        $this->client->assertCancellationRequested($workflowId, $reason, $withCleanup);
    }

    public function assertWorkflowStartTimeouts(string $workflowId, ?int $executionTimeoutSeconds, ?int $runTimeoutSeconds): void
    {
        $this->client->assertWorkflowStartTimeouts($workflowId, $executionTimeoutSeconds, $runTimeoutSeconds);
    }

    /** Framework-neutral fake retained for the low-level injectable interface. */
    public function workflowClient(): WorkflowClientFake
    {
        return $this->client;
    }
}
