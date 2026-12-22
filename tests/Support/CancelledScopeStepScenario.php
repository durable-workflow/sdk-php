<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;

/** Which step follows after a scope's cancellation reached the workflow (durable-workflow/.github#916), recorded on Native 3.74.0. */
final class CancelledScopeStepScenario
{
    public const WORKFLOW = 'golden.cancelled-scope-step';

    /**
     * @param callable(WorkflowContext, mixed...): mixed $workflow
     * @param list<array<string, mixed>> $history up to the delivery of the cancellation
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     */
    public static function replay(callable $workflow, array $history, array $input, array $task): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, $input, 'queue', ['cancel_requested' => false, ...$task],
            allowCancellationScopeAuthoring: true, replayCommittedCancellationScopes: true, prepareCancellationScopeDelivery: true,
            cancellationScopes: CancellationScopeCapability::version1());
    }

    public static function saga(WorkflowContext $context): void
    {
        $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
            $saga = $context->saga();
            $saga->run(static function () use ($context, $scope, $saga): void {
                $context->activity('mark', ['book']);
                $saga->addCompensation('mark', ['unbook']);
                $scope->cancel('own');
                $context->sleep(300);
            });
        });
    }
}
