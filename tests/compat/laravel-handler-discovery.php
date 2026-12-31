<?php

declare(strict_types=1);

use DurableWorkflow\Bridge\Laravel\DurableWorkflowServiceProvider;
use DurableWorkflow\Bridge\Laravel\Facades\DurableWorkflow;
use DurableWorkflow\Bridge\Laravel\HandlerCacheCommand;
use DurableWorkflow\Bridge\Laravel\HandlerClearCommand;
use DurableWorkflow\Bridge\Laravel\HandlerRegistry;
use DurableWorkflow\Bridge\Laravel\WorkerCommand;
use DurableWorkflow\Bridge\Laravel\WorkerFactory;
use DurableWorkflow\Bridge\Laravel\WorkflowServiceResolver;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Exception\InvalidWorkerDefinition;
use Illuminate\Config\Repository;
use Illuminate\Events\Dispatcher;
use Illuminate\Filesystem\Filesystem;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Facade;

/** @param array<string, mixed> $defaultConfig */
function qualifyLaravelHandlerDiscovery(array $defaultConfig): void
{
    if (!class_exists(HandlerRegistry::class)) {
        return;
    }

    // Published-package jobs also load versions from before the cache diagnostics.
    $supportsCacheDiagnostics = method_exists(HandlerRegistry::class, 'usingCache'); // @phpstan-ignore function.alreadyNarrowedType

    $root = sys_get_temp_dir().'/durable-workflow-discovery-'.bin2hex(random_bytes(8));
    $outside = 'DiscoveryApp\\Other\\Outside';
    $greeting = 'DiscoveryApp\\Workflows\\Greeting';
    $duplicate = 'DiscoveryApp\\Workflows\\Duplicate';
    $fresh = 'DiscoveryApp\\Workflows\\FreshGreeting';
    $autoload = static function (string $class) use ($root): void {
        $prefix = 'DiscoveryApp\\';
        if (str_starts_with($class, $prefix)) {
            $file = $root.'/app/'.str_replace('\\', '/', substr($class, strlen($prefix))).'.php';
            if (is_file($file)) {
                require $file;
            }
        }
    };
    spl_autoload_register($autoload);
    try {
        mkdir($root.'/app/Workflows', recursive: true);
        mkdir($root.'/app/Activities');
        mkdir($root.'/app/Other');
        mkdir($root.'/bootstrap/cache', recursive: true);
        file_put_contents($root.'/composer.json', json_encode(['autoload' => ['psr-4' => ['DiscoveryApp\\' => 'app/']]], JSON_THROW_ON_ERROR));
        putDiscoveryFixture($root, 'Workflows', 'Greeting', 'Workflow', 'discovered.greet');
        putDiscoveryFixture($root, 'Activities', 'Greet', 'Activity', 'discovered.send');
        putDiscoveryFixture($root, 'Other', 'Outside', 'Workflow', 'outside.greet');

        $bootstrap = static function (
            array $overrides,
            string $environment,
        ) use ($root, $defaultConfig): Application {
            $app = new Application($root);
            $app->instance('env', $environment);
            $app->instance('config', new Repository(['durable-workflow' => $overrides + $defaultConfig]));
            (new DurableWorkflowServiceProvider($app))->register();

            return $app;
        };
        $app = $bootstrap(['handlers' => [$outside]], 'production');
        if ($app->make(WorkerFactory::class)->make()->contracts()['workflows'] !== ['outside.greet']
            || $app->make('config')->get('durable-workflow.discover') !== []
        ) {
            throw new RuntimeException('An existing Laravel configuration stopped serving its explicit list.');
        }

        $template = require dirname(__DIR__, 2).'/resources/laravel/durable-workflow.php';
        $config = [
            'handlers' => [],
            'discover' => $template['discover'],
            'warn_unregistered_handlers_in' => ['Workflows', 'Other'],
        ];
        if ($supportsCacheDiagnostics) {
            $app = $bootstrap(['handlers' => [$outside]] + $config, 'production');
            Facade::setFacadeApplication($app);
            $fake = DurableWorkflow::fake();
            DurableWorkflow::start($outside, workflowId: 'explicit-production');
            DurableWorkflow::start('billing.close_invoice', workflowId: 'wire-production');
            $fake->assertWorkflowStarted($outside, workflowId: 'explicit-production');
            $fake->assertWorkflowStarted('billing.close_invoice', workflowId: 'wire-production');
            Facade::clearResolvedInstances();
        }
        $app = $bootstrap($config, 'local');
        $factory = $app->make(WorkerFactory::class);
        $contracts = $factory->make()->contracts();
        if ($contracts['workflows'] !== ['discovered.greet'] || $contracts['activities'] !== ['discovered.send']
            || $factory->unregisteredHandlers() !== [$outside]
        ) {
            throw new RuntimeException('Laravel discovery did not serve the selected directories and warn only about the omitted class.');
        }
        $configuration = $app->make(ServiceConfiguration::class);
        $events = new Dispatcher($app);
        $transport = new LaravelBridgeTransport([
            ['registered' => true, 'registration_token' => str_repeat('a', 32)],
            ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'],
        ]);
        $app->instance(WorkerFactory::class, new WorkerFactory(
            $app, $configuration, $configuration->workerClient($transport), new LaravelBridgeLogger(), $events,
            registry: $app->make(HandlerRegistry::class),
        ));
        $artisan = new \Illuminate\Console\Application($app, $events, 'compat');
        $artisan->addCommands([new WorkerCommand($app, $events), new HandlerCacheCommand(), new HandlerClearCommand()]);
        $exitCode = $artisan->call('durable-workflow:work');
        $startup = $artisan->output();
        if ($exitCode !== 0
            || !str_contains($startup, 'Registered and polling:')
            || !str_contains($startup, 'workflows=[discovered.greet]')
            || !str_contains($startup, 'activities=[discovered.send]')
            || !str_contains($startup, "Attributed handler {$outside}")
            || str_contains($startup, "Attributed handler {$greeting}")) {
            throw new RuntimeException('The Laravel worker startup did not report discovered types and omitted classes.');
        }
        Facade::setFacadeApplication($app);
        Facade::clearResolvedInstances();
        $fake = DurableWorkflow::fake();
        DurableWorkflow::start($greeting, workflowId: 'discovered-start');
        $fake->assertWorkflowStarted($greeting, workflowId: 'discovered-start');
        Facade::clearResolvedInstances();

        if ($artisan->call('durable-workflow:cache') !== 0) {
            throw new RuntimeException('Laravel could not cache handler discovery.');
        }
        putDiscoveryFixture($root, 'Workflows', 'FreshGreeting', 'Workflow', 'discovered.fresh');
        $app = $bootstrap($config, 'production');
        if ($app->make(WorkerFactory::class)->make()->contracts() !== $contracts) {
            throw new RuntimeException('The production Laravel worker did not use the cached handler set.');
        }
        if ($supportsCacheDiagnostics) {
            $app = $bootstrap($config, 'local');
            try {
                $app->make(WorkflowServiceResolver::class)->startType($fresh);
                throw new RuntimeException('The new handler was already present in the old cache.');
            } catch (InvalidArgumentException $error) {
                if (!str_contains($error->getMessage(), 'php artisan durable-workflow:clear')) {
                    throw $error;
                }
            }
        }
        if ($artisan->call('durable-workflow:clear') !== 0) {
            throw new RuntimeException('Laravel could not clear its handler cache.');
        }
        $app = $bootstrap($config, 'production');
        try {
            $app->make(WorkerFactory::class)->make();
            throw new RuntimeException('Laravel scanned with an empty production handler cache.');
        } catch (RuntimeException $error) {
            if (!str_contains($error->getMessage(), 'php artisan durable-workflow:cache')) {
                throw $error;
            }
        }
        $app = $bootstrap($config, 'local');
        if ($supportsCacheDiagnostics) {
            Facade::setFacadeApplication($app);
            $fake = DurableWorkflow::fake();
            DurableWorkflow::start($fresh, workflowId: 'fresh-local');
            $fake->assertWorkflowStarted($fresh, workflowId: 'fresh-local');
            Facade::clearResolvedInstances();
        }
        putDiscoveryFixture($root, 'Workflows', 'Duplicate', 'Workflow', 'discovered.greet');
        $app = $bootstrap($config, 'local');
        try {
            $app->make(WorkerFactory::class)->make();
            throw new RuntimeException('Laravel registered two classes for the same workflow type.');
        } catch (InvalidWorkerDefinition $error) {
            if (!str_contains($error->getMessage(), $greeting)
                || !str_contains($error->getMessage(), $duplicate)) {
                throw $error;
            }
        }
    } finally {
        Facade::clearResolvedInstances();
        spl_autoload_unregister($autoload);
        (new Filesystem())->deleteDirectory($root);
    }
}

function putDiscoveryFixture(string $root, string $directory, string $class, string $attribute, string $type): void
{
    file_put_contents($root."/app/{$directory}/{$class}.php", <<<PHP
        <?php
        namespace DiscoveryApp\\{$directory};

        final class {$class}
        {
            #[\\DurableWorkflow\\Attribute\\{$attribute}('{$type}')]
            public function handle(\\DurableWorkflow\\Worker\\{$attribute}Context \$context): string
            {
                return 'served';
            }
        }
        PHP);
}
