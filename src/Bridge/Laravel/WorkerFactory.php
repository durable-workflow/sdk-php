<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Bridge\Event\ActivityProcessStarted;
use DurableWorkflow\Bridge\Event\WorkerDiagnosticEvent;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowFactory;
use Illuminate\Contracts\Container\Container;
use Illuminate\Contracts\Events\Dispatcher;
use InvalidArgumentException;
use Psr\Log\LoggerInterface;

/** Builds workers whose attributed handlers come from Laravel's container. */
final class WorkerFactory
{
    public function __construct(
        private readonly Container $container,
        private readonly ServiceConfiguration $configuration,
        private readonly Client $client,
        private readonly LoggerInterface $logger,
        private readonly ?Dispatcher $events = null,
        private readonly string $credentialRole = 'worker',
        private readonly ?ExecutionTelemetry $telemetry = null,
        private readonly ?string $workerId = null,
        private readonly ?HandlerRegistry $registry = null,
    ) {
        if (!in_array($this->credentialRole, ['worker', 'shared'], true)) {
            throw new InvalidArgumentException('The Laravel worker credential role must be worker or shared.');
        }
    }

    public function make(?string $taskQueue = null, ?string $workerId = null): Worker
    {
        $registered = $this->registry?->registered() ?? $this->configuration->handlers;
        if ($registered === []) {
            throw new InvalidArgumentException(
                'No Durable Workflow handlers are configured. Add service classes to durable-workflow.handlers or configure their directories in durable-workflow.discover.',
            );
        }

        $workerId ??= $this->workerId;
        if ($workerId !== null && ($workerId === '' || trim($workerId) !== $workerId)) {
            throw new InvalidArgumentException('The worker ID must be nonempty and have no surrounding whitespace. Check --worker-id or DURABLE_WORKFLOW_WORKER_ID.');
        }
        $worker = null;
        $worker = new Worker(
            $this->client,
            $this->configuration->taskQueue($taskQueue),
            workerId: $workerId,
            logger: $this->logger,
            diagnosticListener: function (string $name, array $context) use (&$worker): void {
                $this->events?->dispatch(new WorkerDiagnosticEvent($name, $context));
                if ($name !== 'worker.registered' || !$worker instanceof Worker) {
                    return;
                }

                $contracts = $worker->contracts();
                $readiness = [
                    'runtime_host' => $this->runtimeHost(),
                    'namespace' => $this->configuration->namespace,
                    'task_queue' => $worker->taskQueue,
                    'workflow_types' => $contracts['workflows'],
                    'activity_types' => $contracts['activities'],
                    'credential_role' => $this->credentialRole,
                ];
                $this->logger->info('worker.registered_and_polling', $readiness);
                $this->events?->dispatch(new WorkerDiagnosticEvent('worker.registered_and_polling', $readiness));
            },
            stickyCacheCapacity: $this->configuration->stickyCacheCapacity,
            stickyCacheTtlSeconds: $this->configuration->stickyCacheTtlSeconds,
            telemetry: $this->telemetry,
            activityProcesses: $this->configuration->activityProcesses,
            shutdownTimeoutSeconds: $this->configuration->shutdownTimeoutSeconds,
            refusedTokenTimeout: $this->configuration->refusedTokenTimeout,
            changedArguments: $this->configuration->changedArguments,
            enableActivityContinuation: $this->configuration->activityContinuation,
            interceptors: array_map(fn (string $interceptor): object => $this->container->make($interceptor),
                $this->configuration->interceptors),
            sessionCapabilities: $this->configuration->sessionCapabilities,
            maxConcurrentWorkerSessions: $this->configuration->maxConcurrentWorkerSessions,
            supportedPatchIds: $this->configuration->supportedPatchIds,
        );

        $worker->onActivityProcess(function (): void {
            (new InheritedConnections($this->container))->replace();
            $this->events?->dispatch(new ActivityProcessStarted());
        });

        $handlers = [];
        foreach ($registered as $handler) {
            $handlers[] = new WorkflowFactory(fn (): object => $this->container->make($handler));
        }

        return $worker->register(...$handlers);
    }

    /**
     * @internal
     * @return list<string>
     */
    public function unregisteredHandlers(): array
    {
        return $this->registry?->unregistered() ?? [];
    }

    public function pollTimeoutSeconds(): int
    {
        return $this->configuration->pollTimeoutSeconds;
    }

    /** @internal */
    public function runtimeFailureMessage(int $status): ?string
    {
        return RuntimeDiagnostics::message($this->configuration, 'worker', $status);
    }

    private function runtimeHost(): string
    {
        $parts = parse_url($this->configuration->endpoint);
        $host = is_array($parts) ? (string) ($parts['host'] ?? '') : '';
        $port = is_array($parts) ? ($parts['port'] ?? null) : null;

        return is_int($port) ? "{$host}:{$port}" : $host;
    }
}
