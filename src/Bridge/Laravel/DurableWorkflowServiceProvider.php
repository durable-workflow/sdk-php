<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Composer\InstalledVersions;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\WorkflowClientInterface;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Foundation\Application;
use Illuminate\Support\ServiceProvider;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

/** Auto-discovered Laravel registration for the optional service-mode bridge. */
final class DurableWorkflowServiceProvider extends ServiceProvider
{
    private bool $reportedDevelopmentCredential = false;

    public function register(): void
    {
        $version = InstalledVersions::isInstalled('laravel/framework')
            ? InstalledVersions::getVersion('laravel/framework') : null;
        LaravelPlatform::assertSupported($version, PHP_VERSION_ID);

        $configuration = $this->app->make('config');
        $discovery = $configuration->get('durable-workflow.discover', []);
        $this->mergeConfigFrom($this->configPath(), 'durable-workflow');
        $configuration->set('durable-workflow.discover', $discovery);

        $this->app->singleton(ServiceConfiguration::class, function (): ServiceConfiguration {
            $values = $this->app->make('config')->get('durable-workflow', []);

            // Laravel configuration is serializable and may be cached. Credentials
            // belong to the process and are resolved by each role-specific factory.
            if (is_array($values)) {
                unset($values['credentials']);
                $runtimeUrl = $values['runtime_url'] ?? null;
                if (!is_string($runtimeUrl)) {
                    throw new \InvalidArgumentException(
                        'Durable Workflow Laravel runtime_url must be a string. Set DURABLE_WORKFLOW_RUNTIME_URL to the Server origin or complete Cloud namespace runtime URL.',
                    );
                }
                $values['endpoint'] = $runtimeUrl;
                unset($values['runtime_url']);
                if (array_key_exists('poll_timeout_seconds', $values)) {
                    $values['poll_timeout_seconds'] = self::pollTimeout($values['poll_timeout_seconds']);
                }
            }

            return ServiceConfiguration::fromArray(is_array($values) ? $values : []);
        });
        $this->app->singleton(
            Client::class,
            fn ($app): Client => ProcessCredentialResolver::applicationClient(
                $app->make(ServiceConfiguration::class),
                environment: $this->localEnvironment(),
                onDevelopmentFallback: $this->reportDevelopmentCredential(...),
            ),
        );
        $this->app->singleton(
            WorkflowClientInterface::class,
            static fn ($app): WorkflowClientInterface => new DeferredWorkflowClient(
                static fn (): WorkflowClientInterface => $app->make(Client::class),
            ),
        );
        $this->app->singleton(
            HandlerRegistry::class,
            static fn (Application $app): HandlerRegistry => new HandlerRegistry(
                $app,
                $app->make(ServiceConfiguration::class),
            ),
        );
        $this->app->singleton(
            WorkflowServiceResolver::class,
            static fn ($app): WorkflowServiceResolver => new WorkflowServiceResolver(
                $app->make(ServiceConfiguration::class),
                $app->make(HandlerRegistry::class),
            ),
        );
        $this->app->bind(
            LaravelWorkflowClient::class,
            static fn ($app): LaravelWorkflowClient => new LaravelWorkflowClient(
                $app->make(WorkflowClientInterface::class),
                $app->make(ServiceConfiguration::class),
                $app->make(WorkflowServiceResolver::class),
            ),
        );
        $this->app->alias(LaravelWorkflowClient::class, LaravelWorkflowClientInterface::class);
        $this->app->alias(LaravelWorkflowClient::class, LaravelWorkflowOperationsInterface::class);
        $this->app->singleton(WorkerFactory::class, function ($app): WorkerFactory {
            $logger = $app->bound(LoggerInterface::class)
                ? $app->make(LoggerInterface::class)
                : new NullLogger();
            $events = $app->bound(Dispatcher::class) ? $app->make(Dispatcher::class) : null;
            $configuration = $app->make(ServiceConfiguration::class);
            $environment = $this->localEnvironment();
            $workerId = $app->make('config')->get('durable-workflow.worker_id');
            if ($workerId !== null && !is_string($workerId)) {
                throw new \InvalidArgumentException('DURABLE_WORKFLOW_WORKER_ID must be a string.');
            }

            return new WorkerFactory(
                $app,
                $configuration,
                ProcessCredentialResolver::workerClient(
                    $configuration,
                    environment: $environment,
                    onDevelopmentFallback: $this->reportDevelopmentCredential(...),
                ),
                $logger,
                $events,
                ProcessCredentialResolver::workerCredentialRole($configuration, $environment),
                $app->bound(\DurableWorkflow\Telemetry\ExecutionTelemetry::class)
                    ? $app->make(\DurableWorkflow\Telemetry\ExecutionTelemetry::class) : null,
                workerId: $workerId,
                registry: $app->make(HandlerRegistry::class),
            );
        });
    }

    private function localEnvironment(): ?string
    {
        return $this->app->bound('env') && $this->app->environment('local') ? 'local' : null;
    }

    private static function pollTimeout(mixed $value): int
    {
        if (is_string($value) && ctype_digit($value)) {
            $value = (int) $value;
        }
        if (!is_int($value) || $value < 0 || $value > 60) {
            throw new \InvalidArgumentException('DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS must be an integer between 0 and 60.');
        }

        return $value;
    }

    private function reportDevelopmentCredential(ServiceConfiguration $configuration): void
    {
        if ($this->reportedDevelopmentCredential || !$this->app->bound(LoggerInterface::class)) {
            return;
        }
        $this->reportedDevelopmentCredential = true;
        $this->app->make(LoggerInterface::class)->info(
            'Durable Workflow is using the default credential for the loopback development Server.',
            ['runtime_url' => RuntimeDiagnostics::displayUrl($configuration->endpoint), 'namespace' => $configuration->namespace],
        );
    }

    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->publishes([
                $this->configPath() => $this->app->configPath('durable-workflow.php'),
            ], 'durable-workflow-config');
            $this->commands([WorkerCommand::class, HandlerCacheCommand::class, HandlerClearCommand::class]);
            $this->optimizes('durable-workflow:cache', 'durable-workflow:clear', 'durable-workflow');
        }
    }

    private function configPath(): string
    {
        return dirname(__DIR__, 3).'/resources/laravel/durable-workflow.php';
    }
}
