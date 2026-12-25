<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Symfony;

use DurableWorkflow\Bridge\Event\ActivityProcessStarted;
use DurableWorkflow\Bridge\Event\WorkerDiagnosticEvent;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\Interceptor\WorkerInterceptor;
use DurableWorkflow\Worker\WorkflowFactory;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Symfony\Contracts\EventDispatcher\EventDispatcherInterface;
use Symfony\Contracts\Service\ServiceProviderInterface;

/** Builds workers from Symfony's tagged, autowired handler services. */
final class WorkerFactory
{
    /**
     * @param ServiceProviderInterface<object>|iterable<object> $handlers
     * @param iterable<WorkerInterceptor> $interceptors ordered; the first is outermost
     * @param object|null $doctrine Doctrine's connection registry, when the application has one
     */
    public function __construct(
        private readonly ServiceConfiguration $configuration,
        private readonly Client $client,
        private readonly ServiceProviderInterface|iterable $handlers,
        private readonly ?LoggerInterface $logger = null,
        private readonly ?EventDispatcherInterface $events = null,
        private readonly ?ExecutionTelemetry $telemetry = null,
        private readonly iterable $interceptors = [],
        private readonly ?object $doctrine = null,
    ) {
    }

    public function make(?string $taskQueue = null): Worker
    {
        $worker = Worker::create(
            $this->client,
            $this->configuration->taskQueue($taskQueue),
            logger: $this->logger ?? new NullLogger(),
            diagnosticListener: function (string $name, array $context): void {
                $event = new WorkerDiagnosticEvent($name, $context);
                $this->events?->dispatch($event, $name);
            },
            stickyCacheCapacity: $this->configuration->stickyCacheCapacity,
            stickyCacheTtlSeconds: $this->configuration->stickyCacheTtlSeconds,
            telemetry: $this->telemetry,
            activityProcesses: $this->configuration->activityProcesses,
            shutdownTimeoutSeconds: $this->configuration->shutdownTimeoutSeconds,
            refusedTokenTimeout: $this->configuration->refusedTokenTimeout,
            changedArguments: $this->configuration->changedArguments,
            enableActivityContinuation: $this->configuration->activityContinuation,
            interceptors: $this->interceptors,
            sessionCapabilities: $this->configuration->sessionCapabilities,
            maxConcurrentWorkerSessions: $this->configuration->maxConcurrentWorkerSessions,
            supportedPatchIds: $this->configuration->supportedPatchIds,
        );

        $worker->onActivityProcess(function (): void {
            if ($this->doctrine !== null) {
                InheritedConnections::replace($this->doctrine);
            }
            $this->events?->dispatch(new ActivityProcessStarted());
        });

        $handlers = [];
        if ($this->handlers instanceof ServiceProviderInterface) {
            $provider = $this->handlers;
            foreach ($provider->getProvidedServices() as $id => $_type) {
                $handlers[] = new WorkflowFactory(static fn (): object => $provider->get($id));
            }
        } else {
            foreach ($this->handlers as $handler) {
                $handlers[] = $handler;
            }
        }
        if ($handlers === []) {
            throw new \InvalidArgumentException(
                'No Durable Workflow handlers are available. Configure at least one attributed service under durable_workflow.handlers.',
            );
        }

        return $worker->register(...$handlers);
    }

    public function pollTimeoutSeconds(): int
    {
        return $this->configuration->pollTimeoutSeconds;
    }
}
