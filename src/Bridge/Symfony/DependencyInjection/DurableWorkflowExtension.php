<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Symfony\DependencyInjection;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Bridge\Symfony\WorkerCommand;
use DurableWorkflow\Bridge\Symfony\WorkerFactory;
use DurableWorkflow\Client;
use DurableWorkflow\WorkflowClientInterface;
use Psr\Log\LoggerInterface;
use Symfony\Component\DependencyInjection\Argument\IteratorArgument;
use Symfony\Component\DependencyInjection\Argument\ServiceLocatorArgument;
use Symfony\Component\DependencyInjection\Argument\TaggedIteratorArgument;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Extension\Extension;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Contracts\EventDispatcher\EventDispatcherInterface;

/** Registers validated, autowired Symfony services without owning durable state. */
final class DurableWorkflowExtension extends Extension
{
    public const HANDLER_TAG = 'durable_workflow.handler';
    private const WORKER_CLIENT_SERVICE = 'durable_workflow.worker_client';

    /** @param array<int, array<string, mixed>> $configs */
    public function load(array $configs, ContainerBuilder $container): void
    {
        /** @var array<string, mixed> $values */
        $values = $this->processConfiguration(new Configuration(), $configs);

        $container->register(ServiceConfiguration::class, ServiceConfiguration::class)
            ->setFactory([ServiceConfiguration::class, 'fromArray'])
            ->setArguments([$values]);
        $container->register(Client::class, Client::class)
            ->setFactory([new Reference(ServiceConfiguration::class), 'controlClient'])
            ->setPublic(true);
        $container->setAlias(WorkflowClientInterface::class, Client::class)->setPublic(true);
        $container->register(self::WORKER_CLIENT_SERVICE, Client::class)
            ->setFactory([new Reference(ServiceConfiguration::class), 'workerClient']);

        foreach ($values['handlers'] as $handler) {
            if (!is_string($handler)) {
                continue;
            }
            if (!$container->hasDefinition($handler) && !$container->hasAlias($handler)) {
                $container->register($handler, $handler)
                    ->setAutowired(true)
                    ->setAutoconfigured(true);
            }
            $definition = $container->findDefinition($handler);
            $definition->addTag(self::HANDLER_TAG);
            $class = $definition->getClass() ?? $handler;
            if (class_exists($class)) {
                foreach ((new \ReflectionClass($class))->getMethods() as $method) {
                    if ($method->getAttributes(Workflow::class) !== []) {
                        $definition->setShared(false);
                        break;
                    }
                }
            }
        }

        $interceptors = [];
        foreach ($values['worker']['interceptors'] ?? [] as $interceptor) {
            if (!is_string($interceptor)) {
                continue;
            }
            if (!$container->hasDefinition($interceptor) && !$container->hasAlias($interceptor)) {
                $container->register($interceptor, $interceptor)
                    ->setAutowired(true)
                    ->setAutoconfigured(true);
            }
            $interceptors[] = new Reference($interceptor);
        }

        $container->register(WorkerFactory::class, WorkerFactory::class)
            ->setArguments([
                new Reference(ServiceConfiguration::class),
                new Reference(self::WORKER_CLIENT_SERVICE),
                new ServiceLocatorArgument(new TaggedIteratorArgument(self::HANDLER_TAG, needsIndexes: true)),
                new Reference(LoggerInterface::class, ContainerBuilder::NULL_ON_INVALID_REFERENCE),
                new Reference(EventDispatcherInterface::class, ContainerBuilder::NULL_ON_INVALID_REFERENCE),
                new Reference(\DurableWorkflow\Telemetry\ExecutionTelemetry::class, ContainerBuilder::NULL_ON_INVALID_REFERENCE),
                new IteratorArgument($interceptors),
                new Reference('doctrine', ContainerBuilder::NULL_ON_INVALID_REFERENCE),
            ])
            ->setPublic(true);
        $container->register(WorkerCommand::class, WorkerCommand::class)
            ->setArguments([new Reference(WorkerFactory::class)])
            ->addTag('console.command');
    }

    public function getAlias(): string
    {
        return 'durable_workflow';
    }
}
