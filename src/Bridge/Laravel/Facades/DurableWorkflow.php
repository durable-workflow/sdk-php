<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel\Facades;

use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowOperationsInterface;
use DurableWorkflow\Bridge\Laravel\SignalUrlRuntime;
use DurableWorkflow\Bridge\Laravel\SignalUrlSigner;
use DurableWorkflow\Bridge\Laravel\Testing\LaravelWorkflowClientFake;
use DurableWorkflow\Bridge\Laravel\WorkflowServiceResolver;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\WorkflowClientInterface;
use DurableWorkflow\WorkflowHandleInterface;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Support\Facades\Facade;

/**
 * Laravel facade for application workflow interactions and test fakes.
 *
 * @method static WorkflowHandleInterface start(string $workflowService, list<mixed> $input = [], ?string $workflowId = null, ?\DurableWorkflow\Bridge\Laravel\WorkflowStartOptions $options = null)
 * @method static WorkflowHandleInterface handle(string $workflowService, string $workflowId, ?string $selectedRunId = null)
 * @method static WorkflowHandleInterface workflow(string $workflowId, ?string $runId = null)
 * @method static void signal(string $workflowId, string $name, list<mixed> $arguments = [])
 * @method static mixed query(string $workflowId, string $name, list<mixed> $arguments = [])
 * @method static mixed update(string $workflowId, string $name, list<mixed> $arguments = [], string $waitFor = 'completed', ?int $waitTimeoutSeconds = null, ?string $requestId = null)
 * @method static void cancel(string $workflowId, ?string $reason = null) Close the run at once, without its cleanup. To let the workflow clean up first, use requestCancellation().
 * @method static array<string, mixed> requestCancellation(string $workflowId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null) Cancel a run and let its workflow clean up first.
 * @method static string signalUrl(string $workflowId, string $runId, string $signal, list<mixed> $arguments, \DateTimeInterface|\DateInterval|int $expires)
 * @method static bool signalUrlsSupported()
 */
final class DurableWorkflow extends Facade
{
    public static function fake(?LaravelWorkflowClientFake $fake = null): LaravelWorkflowClientFake
    {
        $application = static::durableWorkflowApplication();
        if (!$application instanceof Application) {
            throw new \RuntimeException('A Laravel application must be bootstrapped before DurableWorkflow::fake().');
        }
        $fake ??= new LaravelWorkflowClientFake(
            $application->make(ServiceConfiguration::class),
            services: $application->make(WorkflowServiceResolver::class),
            signalUrls: $application->make(SignalUrlSigner::class),
        );
        $application->instance(WorkflowClientInterface::class, $fake->workflowClient());
        $application->instance(LaravelWorkflowClientInterface::class, $fake);
        $application->instance(LaravelWorkflowOperationsInterface::class, $fake);
        $application->instance(SignalUrlRuntime::class, $fake);
        static::clearResolvedInstance(WorkflowClientInterface::class);
        static::clearResolvedInstance(LaravelWorkflowClientInterface::class);
        static::clearResolvedInstance(LaravelWorkflowOperationsInterface::class);

        return $fake;
    }

    protected static function getFacadeAccessor(): string
    {
        return LaravelWorkflowClientInterface::class;
    }

    /** Normalize the nullable runtime state hidden by older Laravel PHPDoc. */
    private static function durableWorkflowApplication(): mixed
    {
        return static::getFacadeApplication();
    }
}
