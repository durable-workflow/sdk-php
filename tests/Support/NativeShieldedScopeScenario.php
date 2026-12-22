<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * Cancellation scopes opened inside a shield (sdk-php#814), recorded on Native 3.74.0. The `before-*` histories
 * come from 3.65.0's worker, which recorded such a scope without `shield_parent` and held its own request back.
 */
final class NativeShieldedScopeScenario
{
    public const WORKFLOW = 'golden.native-shielded-scope';

    public const STEP = 'golden.shielded-step';

    /**
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    public static function replay(array $history, array $input, array $task): array
    {
        try {
            return NativeCancellationScopeScenario::replayWith(self::workflow(...), CancellationScopeCapability::version1WithWaits(),
                $history, $input, $task);
        } catch (WorkflowCancelled) {
            // The run's own cancellation, which the workflow doesn't catch.
            return [['type' => 'fail_workflow', 'cancelled' => true]];
        }
    }

    /**
     * The modes, each with the scope A inside a shield unless noted:
     * - `own`: A cancels itself, then waits.
     * - `past`: A cancels itself, runs two activities, then waits.
     * - `nested`: B in A waits; A is cancelled. No shield began between them, so B follows A.
     * - `inner`: B waits in a second shield in A and cancels itself.
     * - `held`: A is around the shield and cancels itself inside it, so the rest of the shield runs.
     * - `run`: the run is cancelled while A waits; the rest of the shield runs.
     */
    public static function workflow(WorkflowContext $context, string $mode): string
    {
        $step = static fn (string $label): mixed => $context->activity(self::STEP, [$label]);
        $scoped = static function (callable $body) use ($context, $step): string {
            try {
                $context->cancellationScope($body);
            } catch (WorkflowCancelled) {
                $step('caught');

                return 'caught';
            }

            return 'ended';
        };
        $cancelAndWait = static function (CancellationScope $scope) use ($context): void {
            $scope->cancel('own request');
            $context->sleep(300);
        };

        $result = match ($mode) {
            'own' => $context->cancellationShield(static fn (): string => $scoped($cancelAndWait)),
            'past' => $context->cancellationShield(static fn (): string => $scoped(static function (CancellationScope $a) use ($step, $context): void {
                $a->cancel('own request');
                $step('one');
                $step('two');
                $context->sleep(300);
            })),
            'nested' => $context->cancellationShield(static fn (): string => $scoped(static fn (CancellationScope $a): mixed => $context->cancellationScope(
                static fn (): mixed => $cancelAndWait($a)))),
            'inner' => $context->cancellationShield(static fn (): string => $scoped(static fn (): string => $context->cancellationShield(
                static fn (): string => $scoped($cancelAndWait)))),
            'held' => $scoped(static function (CancellationScope $a) use ($step, $context): void {
                $context->cancellationShield(static function () use ($a, $step): void {
                    $a->cancel('own request');
                    $step('in the shield');
                });
                $context->sleep(300);
            }),
            'run' => $context->cancellationShield(static fn (): string => $scoped(static function () use ($step, $context): void {
                $context->sleep(12);
                $step('in the shield');
            })),
        };
        if ($mode === 'run') {
            $step('after the shield');
        }

        return $result;
    }
}
