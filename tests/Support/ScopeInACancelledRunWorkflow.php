<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** The run is cancelled, and the workflow cancels a scope in which it awaits a step from outside. The step is a child workflow, or one that lost a race. */
final class ScopeInACancelledRunWorkflow
{
    /** What the await in the scope gave, and the one after it. */
    public const SEEN = [
        'child, cleanup in a shield' => ['cancelled', 'ended'],
        'loser, cleanup in a shield' => ['cancelled', 'ended'],
        'child, cleanup in a shielded scope' => ['cancelled', 'ended'],
        'loser, cleanup in a shielded scope' => ['cancelled', 'ended'],
        'child, cleanup in a shielded scope, run cancelled again' => ['cancelled', 'ended'],
        'loser, cleanup in a shielded scope, run cancelled again' => ['cancelled', 'ended'],
        'child, run cancelled in a shield' => ['cancelled', 'ended'],
        'loser, run cancelled in a shield' => ['cancelled', 'ended'],
        'child, run cancelled in a shielded scope' => ['cancelled', 'ended'],
        'loser, run cancelled in a shielded scope' => ['cancelled', 'ended'],
        // The step is of a scope around the shielded one. Cancelled: the workflow has cancelled that one as well.
        'child of a scope around it' => ['cancelled', 'ended'],
        'loser of a scope around it' => ['cancelled', 'ended'],
        'child of a cancelled scope around it' => ['cancelled', 'ended'],
        'loser of a cancelled scope around it' => ['cancelled', 'ended'],
        // The cancellation of the run arrives at the same await. It comes first, and the step was open then.
        'child of the run, run cancelled before the scope' => ['cancelled', 'cancelled'],
        'loser of the run, run cancelled before the scope' => ['cancelled', 'cancelled'],
        // The workflow awaits the step in a second scope, and the run is cancelled. The scope of the step comes first, because that stops the step.
        'loser of an earlier scope' => ['cancelled', 'cancelled'],
    ];

    public static function run(WorkflowContext $context, string $form): void
    {
        $seen = [];
        $see = static function (\Closure $await) use (&$seen): void {
            try {
                $seen[] = $await() === 'ended' ? 'ended' : 'nothing';
            } catch (WorkflowCancelled) {
                $seen[] = 'cancelled';
            }
        };
        $start = static fn () => str_starts_with($form, 'loser')
            ? $context->select(['child' => $context->deferChildWorkflow('brief', [9]), 'timer' => $context->deferTimer(1)])->handles['child']
            : $context->startChildWorkflow('brief', [9]);
        $cancelledScope = static fn ($step) => $context->cancellationScope(static function (CancellationScope $scope) use ($see, $step): void {
            $scope->cancel('enough', 60);
            $see(static fn (): mixed => $step->await());
        });
        $after = static function ($step) use ($context, $see, &$seen): void {
            $see(static fn (): mixed => $step->await());
            $context->activity('brief', [0, $seen]);
        };
        if (str_contains($form, 'earlier scope')) {
            $step = $context->cancellationScope(static fn () => $start());
            $context->cancellationShield(static fn () => $context->sleep(3));
            $context->cancellationScope(static function () use ($context, $see, $step): void {
                $see(static fn (): mixed => $step->await());
                $see(static fn (): mixed => $context->sleep(600));
            });
            $context->cancellationShield(static fn () => $context->activity('brief', [0, $seen]));

            return;
        }
        if (str_contains($form, 'of the run')) {
            $step = $start();
            $context->cancellationShield(static fn () => $context->sleep(3));
            $cancelledScope($step);
            $context->cancellationShield(static fn () => $after($step));

            return;
        }
        $body = static function ($step) use ($context, $cancelledScope, $after): void {
            $context->sleep(3);
            $cancelledScope($step);
            $after($step);
        };
        if (str_contains($form, 'scope around it')) {
            try {
                $context->cancellationScope(static function (CancellationScope $around) use ($context, $form, $start, $body): void {
                    $step = $start();
                    if (str_contains($form, 'cancelled scope')) {
                        $around->cancel('enough', 60);
                    }
                    $context->cancellationScope(static fn () => $body($step), true);
                    $context->sleep(600);
                });
            } catch (WorkflowCancelled $cancelled) {
                if (!str_contains($form, 'cancelled scope')) {
                    throw $cancelled;
                }
                $context->sleep(600); // The run's own cancellation.
            }
        }
        $shielded = static fn () => str_contains($form, 'shielded scope')
            ? $context->cancellationScope(static fn () => $body($start()), true)
            : $context->cancellationShield(static fn () => $body($start()));
        if (!str_contains($form, 'cleanup')) {
            $shielded();
            $context->sleep(600);
        }
        try {
            $context->sleep(600);
        } catch (WorkflowCancelled $cancelled) {
            $shielded();
            throw $cancelled;
        }
    }
}
