<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Bridge\Event\WorkerDiagnosticEvent;
use DurableWorkflow\Bridge\FrameworkRuntimeException;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Bridge\WorkerRunLimits;
use DurableWorkflow\ConsoleLogger;
use DurableWorkflow\Exception\ServerException;
use Illuminate\Console\Command;
use Illuminate\Contracts\Container\Container;
use Illuminate\Contracts\Events\Dispatcher;
use Symfony\Component\Console\Formatter\OutputFormatter;
use Throwable;

/** Runs a supervised service-mode worker from Artisan. */
final class WorkerCommand extends Command
{
    protected $signature = 'durable-workflow:work
        {--queue= : Override the configured task queue}
        {--poll-timeout= : Long-poll timeout in seconds (0-60)}
        {--worker-id= : Override the configured worker ID}
        {--max-tasks= : Stop after this many tasks}
        {--max-time= : Stop after this many seconds}
        {--memory= : Stop when the process uses this many megabytes after a task}';

    protected $description = 'Run the Durable Workflow service-mode worker';

    protected $aliases = ['durable-workflow:worker'];

    protected $help = 'The durable-workflow:worker alias is deprecated. Use durable-workflow:work.';

    public function __construct(
        private readonly Container $container,
        private readonly ?Dispatcher $events = null,
    ) {
        parent::__construct();
    }

    public function handle(): int
    {
        $workers = null;
        try {
            ServiceConfiguration::assertWorkerExtensions();
            $workers = $this->container->make(WorkerFactory::class);
            $queue = $this->option('queue');
            $timeout = $this->pollTimeout($workers);
            $workerId = $this->option('worker-id');
            $limits = WorkerRunLimits::fromOptions($this->option(...));
            foreach ($workers->unregisteredHandlers() as $handler) {
                $this->components->warn("Attributed handler {$handler} is missing from durable-workflow.handlers and durable-workflow.discover.");
            }
            $worker = $workers->make(is_string($queue) && $queue !== '' ? $queue : null, is_string($workerId) ? $workerId : null);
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
            $console = new ConsoleLogger(function (string $line): void {
                $this->output->getErrorStyle()->writeln(OutputFormatter::escape($line));
            });
            $worker->showMessagesOn(static function (string $event, array $context, string $level) use ($console): void {
                if ($event !== 'worker.registered') { // shown above, with the credential role
                    $console->log($level, $event, $context);
                }
            });
            $worker->run($timeout, ...$limits);

            return self::SUCCESS;
        } catch (FrameworkRuntimeException $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            if ($exception instanceof ServerException && $workers !== null
                && ($message = $workers->runtimeFailureMessage($exception->status)) !== null) {
                throw new FrameworkRuntimeException($message, $exception->status, $exception);
            }
            throw FrameworkRuntimeException::fromThrowable($exception);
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
