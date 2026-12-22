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
 * sdk-php#768: a run with a cancellation request, on the worker a bridge makes from its configuration.
 *
 * @param Closure(ServiceConfiguration, Transport): Worker $makeWorker
 */
function verifyFrameworkCooperativeCancellation(Closure $makeWorker, string $bridge): void
{
    if (!property_exists(ServiceConfiguration::class, 'cooperativeCancellation')) {
        return; // An older SDK has no such setting.
    }
    foreach ([false, true] as $enabled) {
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
            'worker' => ['cooperative_cancellation' => $enabled],
        ]), $transport);
        $transport->leaseOwner = (new ReflectionProperty($worker, 'workerId'))->getValue($worker);
        $worker->tick(0);
        $commands = array_map(static fn (array $completion): array => array_column($completion['commands'], 'activity_type'), $transport->completions);
        if ($enabled ? count($transport->deliveries) !== 1 || $commands !== [['compat.cleanup']] || $transport->failures !== []
            : $transport->deliveries !== [] || $transport->completions !== []) {
            throw new RuntimeException("{$bridge} did not follow worker.cooperative_cancellation for a cancelled run: "
                .json_encode([$enabled, $transport->deliveries, $commands, $transport->failures]));
        }
    }
}
