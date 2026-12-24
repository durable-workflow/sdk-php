<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\Saga;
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

    /** sdk-php#704: an update handler cancels the scope the run waits in. */
    public const UPDATED = 'golden.native-scope-update';

    public const STOP_UPDATE = 'stop';

    /**
     * Workflows whose run is cancelled at their second step. Each ends its cleanup with the activity scope.after.
     *
     * @return array<string, \Closure(WorkflowContext): void>
     */
    public static function cancelledRuns(): array
    {
        $after = static fn (WorkflowContext $context): mixed => $context->cancellationShield(static fn (): mixed => $context->activity('scope.after'));
        $scope = static fn (bool $local): \Closure => static function (WorkflowContext $context) use ($after, $local): void {
            if ($local) {
                // In the task that opens the first scope.
                $context->localActivity('scope.local');
                $context->saga()->run(static fn (Saga $saga): mixed => $context->localActivity('scope.local'));
            }
            try {
                $context->cancellationScope(static function () use ($context): void {
                    $context->sleep(1);
                    $context->sleep(30);
                });
            } catch (WorkflowCancelled $cancelled) {
                try {
                    $context->cancellationScope(static function (CancellationScope $second) use ($context): void {
                        $second->cancel('not needed');
                        $context->sleep(60);
                    });
                } catch (WorkflowCancelled) {
                    if ($local) {
                        $context->cancellationShield(static fn (): mixed => $context->localActivity('scope.local'));
                        $context->cancellationShield(static fn (): mixed => $context->cancellationScope(static fn (): mixed => $context->activity('scope.after')));
                    }
                }
                $after($context);
                throw $cancelled;
            }
        };

        return [
            'cancelled.scope' => $scope(false),
            'cancelled.local-activity' => $scope(true),
            'cancelled.decided-race' => static function (WorkflowContext $context) use ($after): void {
                $context->sleep(1);
                try {
                    $context->select(['true' => $context->deferCondition(static fn (): bool => true, 'true'),
                        'work' => $context->deferActivity('scope.after')])->handles['work']->await();
                    $context->sleep(30);
                } catch (WorkflowCancelled $cancelled) {
                    $after($context);
                    throw $cancelled;
                }
            },
        ];
    }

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
        $workflow = ($task['workflow_type'] ?? self::PARENT) === self::UPDATED ? self::updated(...) : self::parent(...);

        return self::replayWith($workflow, $history, $input, $task);
    }

    /**
     * Replay a Native scope history as a Worker on a Server with this descriptor does, and list
     * the commands, and the scope delivery, the task would send.
     *
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replayWith(callable $workflow, array $history, array $input, array $task): array
    {
        $codec = new AvroPayloadCodec();
        $result = (new Replayer($codec))->replay($workflow, $history, $input, 'regression-corpus', $task);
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
                'prepared' => $delivery->preparationHistoryEventId !== null,
                ...($delivery->boundary->operationSequence === null ? [] : ['operation_sequence' => $delivery->boundary->operationSequence,
                    'operation_sequence_span' => $delivery->boundary->operationSequenceSpan])];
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

    /**
     * The scope waits on a slow activity until an update cancels it; the
     * workflow catches the scoped cancellation and continues.
     *
     * @return list<string>
     */
    public static function updated(WorkflowContext $context): array
    {
        $events = [];
        try {
            $events[] = $context->cancellationScope(static function (CancellationScope $scope) use ($context, &$events): string {
                $events[] = 'scope opened';

                return $context->activity('scope.slow', [], ['start_to_close_timeout' => 300]);
            });
        } catch (WorkflowCancelled $cancelled) {
            $events[] = 'cancelled: '.$cancelled->getMessage();
        }
        $events[] = $context->activity('scope.after');

        return $events;
    }

    /** The update: cancel the scope of the operation the run waits on, and name it. */
    public static function stop(QueryContext $context): string
    {
        $scopeId = $context->cancellationScopeId();
        if ($scopeId === null) {
            throw new RuntimeException('The run is not waiting inside a scope.');
        }
        $context->requestScopeCancellation($scopeId, 'the stop update arrived', 30);

        return $scopeId;
    }
}
