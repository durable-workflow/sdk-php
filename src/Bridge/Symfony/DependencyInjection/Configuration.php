<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Symfony\DependencyInjection;

use DurableWorkflow\Bridge\ServiceConfiguration;
use LogicException;
use Symfony\Component\Config\Definition\Builder\ArrayNodeDefinition;
use Symfony\Component\Config\Definition\Builder\NodeDefinition;
use Symfony\Component\Config\Definition\Builder\TreeBuilder;
use Symfony\Component\Config\Definition\ConfigurationInterface;

/** Symfony configuration schema for connections to a Durable Workflow Server. */
final class Configuration implements ConfigurationInterface
{
    public function getConfigTreeBuilder(): TreeBuilder
    {
        $treeBuilder = new TreeBuilder('durable_workflow');
        $this->configureRoot($treeBuilder->getRootNode());

        return $treeBuilder;
    }

    private function configureRoot(NodeDefinition $rootNode): void
    {
        if (!$rootNode instanceof ArrayNodeDefinition) {
            throw new LogicException('The Durable Workflow configuration root must be an array node.');
        }

        $children = $rootNode->children();
        $children->scalarNode('endpoint')
            ->defaultValue('http://localhost:8080')
            ->cannotBeEmpty()
            ->info('The base URL of the Server, without /api. A path in front of it is kept.');
        $children->scalarNode('namespace')->defaultValue('default')->cannotBeEmpty();
        $children->scalarNode('task_queue')->defaultValue(ServiceConfiguration::DEFAULT_TASK_QUEUE)->cannotBeEmpty();
        $children->integerNode('poll_timeout_seconds')->defaultValue(5)->min(0)->max(60);
        $children->floatNode('request_timeout_seconds')->defaultNull()->min(0.001)
            ->info('Application Client control-request budget; null uses the SDK default. Worker and payload I/O are separate.');
        $children->floatNode('worker_request_timeout_seconds')->defaultNull()->min(0.001)
            ->info('Worker register, heartbeat, complete, fail and deregister budget; null uses the SDK default. Long polls keep their own budget.');

        $children->booleanNode('avro_json')->defaultFalse()
            ->info('Opt in to Avro JSON payloads where the Server advertises them (server#1598). False keeps binary Avro.');

        $worker = $children->arrayNode('worker')->addDefaultsIfNotSet();
        $stickyCache = $worker->children()->arrayNode('sticky_cache')->addDefaultsIfNotSet();
        $cacheChildren = $stickyCache->children();
        $cacheChildren->integerNode('capacity')->defaultValue(100)->min(1);
        $cacheChildren->integerNode('ttl_seconds')->defaultValue(300)->min(1)->max(3600);
        $worker->children()->booleanNode('activity_processes')->defaultFalse()
            ->info('Runs each activity in its own process, so that a cancellation can stop one that sends no heartbeat. Needs pcntl and posix.');
        $worker->children()->floatNode('shutdown_timeout_seconds')->defaultNull()->min(0)
            ->info('With activity processes: how long a stopping worker lets its running activity go on. Null waits until it ends.');
        $worker->children()->floatNode('refused_token_timeout')->defaultValue(300)->min(0)
            ->info('How many seconds a running worker goes on while the Server refuses its token. Zero stops at the first refusal.');
        $worker->children()->enumNode('changed_arguments')->values(['off', 'warn', 'block'])->defaultValue('off')
            ->info('What to do when changed workflow code gives an activity that already ran other arguments.');
        $worker->children()->scalarNode('activity_continuation')
            ->defaultNull()
            ->info('Null uses activity continuation v2 only when the Server negotiates it. False keeps the ordinary activity completion.')
            ->validate()
            ->ifTrue(static fn (mixed $value): bool => $value !== null && !is_bool($value))
            ->thenInvalid('durable_workflow.worker.activity_continuation must be true, false or null.')
            ->end();
        $worker->children()->arrayNode('session_capabilities')
            ->info('What this worker offers worker sessions, such as gpu:nvidia-l4. A session\'s activities go only to a worker that lists every requirement.')
            ->defaultValue([])
            ->scalarPrototype()
            ->cannotBeEmpty();
        $worker->children()->integerNode('max_concurrent_worker_sessions')
            ->defaultNull()
            ->min(1)
            ->info('The most worker sessions the worker holds at once. Null uses the Server\'s default, 10.');
        $worker->children()->variableNode('supported_patch_ids')
            ->defaultNull()
            ->info('The staged workflow patches that the code of this worker knows, as a list. An empty list is for a worker that can take part before there is a patch.')
            ->validate()
            ->ifTrue(static fn (mixed $value): bool => $value !== null && (!is_array($value) || !array_is_list($value)
                || array_filter($value, static fn (mixed $id): bool => !is_string($id)) !== []))
            ->thenInvalid('durable_workflow.worker.supported_patch_ids must be a list of strings, or null.')
            ->end();
        $worker->children()->arrayNode('interceptors')
            ->info('Ordered worker interceptor service IDs or classes; the first is outermost.')
            ->defaultValue([])
            ->scalarPrototype()
            ->cannotBeEmpty();

        $credentials = $children->arrayNode('credentials');
        $credentials->addDefaultsIfNotSet();
        $credentialChildren = $credentials->children();
        $credentialChildren->scalarNode('token')->defaultNull();
        $credentialChildren->scalarNode('control_token')->defaultNull();
        $credentialChildren->scalarNode('worker_token')->defaultNull();

        $children->arrayNode('handlers')
            ->defaultValue([])
            ->scalarPrototype()
            ->cannotBeEmpty();
    }
}
