<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/**
 * Replays histories that Native recorded for workflow-requested cancellation scopes
 * (server cancellation_scopes v1, sdk-php#702). The workflow is the live check's: a
 * scope starts a child, races an activity against a short timer, cancels itself and
 * awaits; the parent catches the scoped cancellation and continues.
 */
final class NativeCancellationScopeScenario
{
    public const PARENT = 'golden.native-scope-parent';

    /**
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replay(array $history, array $input, array $task): array
    {
        if (!is_string($task['workflow_id'] ?? null) || !is_string($task['run_id'] ?? null)) {
            throw new RuntimeException('A Native scope fixture names its recorded workflow_id and run_id in workflow.task.');
        }
        $codec = new AvroPayloadCodec();
        $result = (new Replayer($codec))->replay(self::parent(...), $history, $input, 'regression-corpus', $task,
            allowCancellationScopeAuthoring: true, replayCommittedCancellationScopes: true,
            prepareCancellationScopeDelivery: true, cancellationScopes: CancellationScopeCapability::version1());
        $commands = [];
        foreach ($result->commands as $command) {
            if (is_array($command['result'] ?? null) && isset($command['result']['codec'], $command['result']['blob'])) {
                $command['result'] = $codec->decodeEnvelope($command['result']);
            }
            unset($command['arguments']);
            $commands[] = $command;
        }
        $delivery = $result->cancellationScopeDelivery;
        if ($delivery !== null) {
            $commands[] = ['type' => 'cancellation_scope_delivery', 'scope_id' => $delivery->context->scopeId,
                'sequence' => $delivery->boundary->sequence, 'call_kind' => $delivery->boundary->callKind,
                'prepared' => $delivery->preparationHistoryEventId !== null];
        }

        return $commands;
    }

    /** @return list<string> */
    public static function parent(WorkflowContext $context, string $policy): array
    {
        $events = [];
        try {
            $events[] = $context->cancellationScope(static function (CancellationScope $scope) use ($context, &$events, $policy): string {
                $events[] = 'scope opened';
                $context->startChildWorkflow('scope.child', [], ['cancellation_policy' => $policy]);
                $events[] = 'child started';
                $selection = $context->select([
                    'slow' => $context->deferActivity('scope.slow', [], ['start_to_close_timeout' => 300]),
                    'stop' => $context->deferTimer(2),
                ]);
                $events[] = 'winner '.$selection->key;
                $scope->cancel('the stop timer fired');
                $context->sleep(3600);

                return 'not cancelled';
            });
        } catch (WorkflowCancelled $cancelled) {
            $events[] = 'cancelled: '.$cancelled->getMessage();
        }
        $events[] = $context->activity('scope.after');

        return $events;
    }
}
