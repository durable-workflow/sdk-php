<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Closure;
use DateInterval;
use DateTimeInterface;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\CancellableWorkflowHandle;
use DurableWorkflow\Client;
use DurableWorkflow\WorkflowClientInterface;
use DurableWorkflow\WorkflowClientWithOptionalTimeouts;
use DurableWorkflow\WorkflowHandleInterface;
use LogicException;

/** Resolves configured Laravel workflow services to their public protocol types. */
final class LaravelWorkflowClient implements LaravelWorkflowOperationsInterface, SignalUrlRuntime
{
    private readonly WorkflowServiceResolver $services;

    /** @param (Closure(): Client)|null $runtimeClient */
    public function __construct(
        private readonly WorkflowClientInterface $client,
        private readonly ServiceConfiguration $configuration,
        ?WorkflowServiceResolver $services = null,
        private readonly ?SignalUrlSigner $signalUrls = null,
        private readonly ?Closure $runtimeClient = null,
    ) {
        $this->services = $services ?? new WorkflowServiceResolver($this->configuration);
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
        $options ??= new WorkflowStartOptions();
        $workflowType = $this->services->startType($workflowService, $options->workflowType);
        $workflowId ??= $this->workflowId($workflowType);

        $start = [
            'workflowType' => $workflowType,
            'workflowId' => $workflowId,
            'taskQueue' => $this->configuration->taskQueue($options->taskQueue),
            'input' => $input,
            'executionTimeoutSeconds' => $options->executionTimeoutSeconds,
            'runTimeoutSeconds' => $options->runTimeoutSeconds,
            'duplicatePolicy' => $options->duplicatePolicy,
            'memo' => $options->memo,
            'searchAttributes' => $options->searchAttributes,
            'priority' => $options->priority,
            'fairnessKey' => $options->fairnessKey,
            'fairnessWeight' => $options->fairnessWeight,
            'buildId' => $options->buildId,
        ];

        return self::startOn($this->client, $start, $options->timeoutCleanupSeconds);
    }

    /**
     * @internal Start with named arguments. A client without optional timeouts keeps the previous
     * implicit deadlines, and the timeout cleanup allowance is sent only when set, to a client that
     * takes it.
     *
     * @param array<string, mixed> $start
     */
    public static function startOn(WorkflowClientInterface $client, array $start, ?int $timeoutCleanupSeconds): WorkflowHandleInterface
    {
        if (!$client instanceof WorkflowClientWithOptionalTimeouts) {
            $start['executionTimeoutSeconds'] ??= 3600;
            $start['runTimeoutSeconds'] ??= 600;
        }
        if ($timeoutCleanupSeconds !== null) {
            self::assertAcceptsTimeoutCleanup($client);
            $start['timeoutCleanupSeconds'] = $timeoutCleanupSeconds;
        }

        return $client->startWorkflow(...$start);
    }

    /** @internal A WorkflowClientInterface implementation that predates timeout cleanup cannot take it. */
    public static function assertAcceptsTimeoutCleanup(object $client): void
    {
        foreach ((new \ReflectionMethod($client, 'startWorkflow'))->getParameters() as $parameter) {
            if ($parameter->getName() === 'timeoutCleanupSeconds') {
                return;
            }
        }

        throw new \InvalidArgumentException('This workflow client cannot set timeout_cleanup_seconds at start.');
    }

    /** @param class-string $workflowService */
    public function handle(
        string $workflowService,
        string $workflowId,
        ?string $selectedRunId = null,
    ): WorkflowHandleInterface {
        $this->services->workflowType($workflowService);

        return $this->workflow($workflowId, $selectedRunId);
    }

    public function workflow(string $workflowId, ?string $runId = null): WorkflowHandleInterface
    {
        return $this->client->workflowHandle($workflowId, $runId);
    }

    public function signal(string $workflowId, string $name, array $arguments = []): void
    {
        $this->workflow($workflowId)->signal($name, $arguments);
    }

    public function query(string $workflowId, string $name, array $arguments = []): mixed
    {
        return $this->workflow($workflowId)->query($name, $arguments);
    }

    public function update(
        string $workflowId,
        string $name,
        array $arguments = [],
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
        ?string $requestId = null,
    ): mixed {
        return $this->workflow($workflowId)->update($name, $arguments, $waitFor, $waitTimeoutSeconds, $requestId);
    }

    public function cancel(string $workflowId, ?string $reason = null): void
    {
        $handle = $this->workflow($workflowId);
        if (!$handle instanceof CancellableWorkflowHandle) {
            throw new LogicException('The configured Laravel workflow client does not provide cancellable workflow handles.');
        }
        $handle->cancel($reason);
    }

    /**
     * Cancel a run and let its workflow clean up first. Needs workers with cooperative cancellation;
     * without them the run closes when the cleanup time is over.
     *
     * @return array<string, mixed>
     */
    public function requestCancellation(string $workflowId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null): array
    {
        $handle = $this->workflow($workflowId);
        if (!self::requestsCancellation($handle)) {
            throw new LogicException('The configured Laravel workflow client does not provide handles that can request a cancellation.');
        }

        return $handle->requestCancellation($reason, $cleanupTimeoutSeconds);
    }

    /** The interface only documents the method, so an application's own handle may lack it. */
    private static function requestsCancellation(object $handle): bool
    {
        return method_exists($handle, 'requestCancellation');
    }

    public function signalUrl(
        string $workflowId,
        string $runId,
        string $signal,
        array $arguments,
        DateTimeInterface|DateInterval|int $expires,
    ): string {
        $urls = $this->signalUrls ?? throw new LogicException('Laravel signal URL signing is unavailable.');

        return $urls->mint($workflowId, $runId, $signal, $arguments, $expires);
    }

    public function signalUrlsSupported(): bool
    {
        return $this->signalUrls?->enabled === true && $this->runtimeClient !== null
            && ($this->runtimeClient)()->clusterInfo()->supportsCommandRequestKeys();
    }

    /** @internal */
    public function deliverSignedSignal(SignedSignal $signal): void
    {
        $runtime = $this->runtimeClient ?? throw new LogicException('Laravel signal URL delivery is unavailable.');
        $runtime()->signalWorkflow($signal->workflowId, $signal->signal, $signal->arguments, $signal->runId, $signal->requestId);
    }

    private function workflowId(string $workflowType): string
    {
        $prefix = trim((string) preg_replace('/[^a-z0-9]+/i', '-', $workflowType), '-');
        if ($prefix === '') {
            $prefix = 'workflow';
        }

        return strtolower($prefix).'-'.bin2hex(random_bytes(12));
    }
}
