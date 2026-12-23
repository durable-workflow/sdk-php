<?php

declare(strict_types=1);

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\CooperativeWorkerTransport;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;

require dirname(__DIR__).'/Support/CooperativeWorkerTransport.php';

final class CompatCancelledWorkflow
{
    #[Workflow('compat.cancelled')]
    public function run(WorkflowContext $context): string
    {
        try {
            $context->activity('compat.slow');
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static fn (): mixed => $context->activity('compat.cleanup'));
            throw $cancelled;
        }

        return 'not cancelled';
    }
}

/**
 * A cancelled run cleans up on the worker that a bridge makes from its configuration, with and without activity processes.
 *
 * @param Closure(ServiceConfiguration, Transport): Worker $makeWorker
 */
function verifyFrameworkCancellation(Closure $makeWorker, string $bridge): void
{
    if (!property_exists(ServiceConfiguration::class, 'activityProcesses')) {
        return; // An older SDK needs a setting for the cleanup.
    }
    foreach ([false, true] as $processes) {
        $transport = new CooperativeWorkerTransport();
        $transport->workflowType = 'compat.cancelled';
        $transport->observation['requested_at'] = gmdate('Y-m-d\TH:i:s\Z');
        $transport->observation['cleanup_deadline_at'] = gmdate('Y-m-d\TH:i:s\Z', time() + 60);
        $transport->history[1]['recorded_at'] = $transport->observation['requested_at'];
        $transport->history[1]['payload']['cleanup_deadline_at'] = $transport->observation['cleanup_deadline_at'];
        $worker = $makeWorker(ServiceConfiguration::fromArray([
            'endpoint' => 'http://localhost:8080',
            'task_queue' => 'cancelled-runs',
            'handlers' => [CompatCancelledWorkflow::class],
            'worker' => ['activity_processes' => $processes],
        ]), $transport);
        $transport->leaseOwner = (new ReflectionProperty($worker, 'workerId'))->getValue($worker);
        $worker->tick(0);
        $commands = array_map(static fn (array $completion): array => array_column($completion['commands'], 'activity_type'), $transport->completions);
        if (count($transport->deliveries) !== 1 || $commands !== [['compat.cleanup']] || $transport->failures !== []) {
            throw new RuntimeException("{$bridge}: a cancelled run did not clean up: "
                .json_encode([$processes, $transport->deliveries, $commands, $transport->failures]));
        }
    }
}
