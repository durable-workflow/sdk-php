<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** A cancelled workflow waits for a condition that is over at once: alone, or in a race against a timer. Only that condition gets into history. */
final class DecidedRaceWorkflow
{
    /** What the wait gives. Without time, the workflow would have to wait, so it gets the cancellation. */
    public const SEEN = [
        'scope, no time, first' => 'cancelled',
        'scope, no time, second' => 'cancelled',
        'scope, no time, alone' => 'cancelled',
        'scope, no time, group' => 'cancelled',
        'scope, true, first' => 'went on',
        'scope, true, second' => 'went on',
        'scope, true, alone' => 'went on',
        'scope, true, group' => 'went on',
        // The wait had ended before the run was cancelled. The cancellation would arrive at the next step, but that's in a shield.
        'run, no time, first' => 'went on',
        'run, no time, second' => 'went on',
        'run, no time, alone' => 'went on',
        'run, no time, group' => 'went on',
    ];

    public static function run(WorkflowContext $context, string $form): string
    {
        [$target, $how, $place] = explode(', ', $form);
        $condition = static fn (string $key) => $context->deferCondition(static fn (): bool => $how === 'true', $key, $how === 'true' ? null : 0);
        $wait = static fn (): mixed => match ($place) {
            'alone' => $context->waitCondition(static fn (): bool => $how === 'true', 'over', $how === 'true' ? null : 0),
            'first' => $context->select([$condition('over'), $context->deferTimer(600)]),
            'second' => $context->select([$context->deferTimer(600), $condition('over')]),
            'group' => $context->select([static fn () => $context->all([$condition('over'), $condition('over-too')]), $context->deferTimer(600)]),
        };
        try {
            if ($target === 'scope') {
                $context->cancellationScope(static function (CancellationScope $scope) use ($wait): void {
                    $scope->cancel('enough');
                    $wait();
                });
            } else {
                $wait(); // The run is cancelled when history has the condition.
            }
            $seen = 'went on';
        } catch (WorkflowCancelled) {
            $seen = 'cancelled';
        }

        return $context->cancellationShield(static fn (): string => $context->activity('echo', [$seen]));
    }
}
