<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Bridge\Event\WorkerDiagnosticEvent;
use DurableWorkflow\Bridge\FrameworkRuntimeException;
use DurableWorkflow\Bridge\ServiceConfiguration;
use Illuminate\Console\Command;
use Illuminate\Contracts\Container\Container;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Foundation\Application;
use Throwable;

/** Runs a supervised service-mode worker from Artisan. */
final class WorkerCommand extends Command
{
    protected $signature = 'durable-workflow:worker
        {--queue= : Override the configured task queue}
        {--poll-timeout= : Long-poll timeout in seconds (0-60)}';

    protected $description = 'Run the Durable Workflow service-mode worker';

    public function __construct(
        private readonly Container $container,
        private readonly ?Dispatcher $events = null,
    ) {
        parent::__construct();
    }

    public function handle(): int
    {
        try {
            ServiceConfiguration::assertWorkerExtensions();
            $workers = $this->container->make(WorkerFactory::class);
            $queue = $this->option('queue');
            $timeout = $this->pollTimeout($workers);
            $this->warnUnregisteredHandlers();
            $worker = $workers->make(is_string($queue) && $queue !== '' ? $queue : null);
            $this->events?->listen(WorkerDiagnosticEvent::class, function (WorkerDiagnosticEvent $event): void {
                if ($event->name !== 'worker.registered_and_polling') {
                    return;
                }

                $workflowTypes = $event->context['workflow_types'] ?? [];
                $activityTypes = $event->context['activity_types'] ?? [];
                $workflows = is_array($workflowTypes)
                    ? implode(', ', array_filter($workflowTypes, 'is_string'))
                    : '';
                $activities = is_array($activityTypes)
                    ? implode(', ', array_filter($activityTypes, 'is_string'))
                    : '';
                $this->components->info(sprintf(
                    'Registered and polling: runtime=%s namespace=%s queue=%s workflows=[%s] activities=[%s] credential_role=%s.',
                    (string) ($event->context['runtime_host'] ?? ''),
                    (string) ($event->context['namespace'] ?? ''),
                    (string) ($event->context['task_queue'] ?? ''),
                    $workflows,
                    $activities,
                    (string) ($event->context['credential_role'] ?? ''),
                ));
            });
            $this->components->info("Starting Durable Workflow worker on task queue {$worker->taskQueue}.");
            $worker->run($timeout);

            return self::SUCCESS;
        } catch (FrameworkRuntimeException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw FrameworkRuntimeException::fromThrowable($exception);
        }
    }

    private function warnUnregisteredHandlers(): void
    {
        if (!$this->container instanceof Application) {
            return;
        }
        $directories = $this->container->make('config')->get('durable-workflow.warn_unregistered_handlers_in', []);
        if ($directories === []) {
            return;
        }
        if (!is_array($directories) || !array_is_list($directories)) {
            throw new \InvalidArgumentException('durable-workflow.warn_unregistered_handlers_in must be a list of app-relative directories.');
        }

        $configuration = $this->container->make(ServiceConfiguration::class);
        $unregistered = UnregisteredHandlerFinder::find(
            $this->container->path(),
            $this->container->getNamespace(),
            $directories,
            $configuration->handlers,
        );
        foreach ($unregistered as $handler) {
            $this->components->warn("Attributed handler {$handler} is missing from durable-workflow.handlers.");
        }
    }

    private function pollTimeout(WorkerFactory $workers): int
    {
        $value = $this->option('poll-timeout');
        if ($value === null || $value === '') {
            return $workers->pollTimeoutSeconds();
        }
        if (!is_string($value) || !ctype_digit($value) || (int) $value > 60) {
            throw new \InvalidArgumentException('The --poll-timeout option must be an integer between 0 and 60.');
        }

        return (int) $value;
    }
}
