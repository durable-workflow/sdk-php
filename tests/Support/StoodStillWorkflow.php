<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** Small workflows found by random programs: each of them stood still when it was cancelled. */
final class StoodStillWorkflow
{
    public const FORMS = ['step that ended in a shielded scope', 'cancelled loser', 'cancelled loser before a scope', 'decided race',
        'lost condition in a scope', 'child of an inner scope', 'child of two cancelled scopes', 'local cleanup', 'local activity in a shield',
        'record before the end of a scope', 'condition before the end of a scope', 'step that ended after its scope',
        'step of a scope that runs on'];

    public static function run(WorkflowContext $context, string $form): string
    {
        try {
            self::steps($context, $form);
            $context->sleep(600);
        } catch (WorkflowCancelled $cancelled) {
            $form === 'local cleanup' ? $context->localActivity('cleanup', options: ['cancellation_policy' => 'try_cancel'])
                : $context->cancellationShield(static fn (): mixed => $context->activity('cleanup'));
            throw $cancelled;
        }

        return 'not cancelled';
    }

    private static function steps(WorkflowContext $context, string $form): void
    {
        // It takes its time to stop.
        $child = static fn (): mixed => $context->startChildWorkflow('slow to stop');
        $race = static fn (): mixed => $context->select(['first' => $context->deferChildWorkflow('sleeps', [0]), 'late' => $context->deferTimer(1)])->handles['late'];
        match ($form) {
            'step that ended in a shielded scope' => $context->cancellationShield(static fn (): mixed => self::ended(
                static fn (): mixed => $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
                    $step = $context->startChildWorkflow('sleeps', [600]);
                    $scope->cancel('enough');
                    $step->await();
                }),
            )),
            'cancelled loser' => [$late = $race(), $context->sleep(2), $late->cancel()],
            'cancelled loser before a scope' => [$race()->cancel(), $context->cancellationScope(static fn (): mixed => $context->sleep(600))],
            'decided race' => $context->cancellationScope(static fn (): mixed => $context->select([
                'now' => $context->deferCondition(static fn (): bool => true, 'now'), 'late' => $context->deferTimer(600),
            ]))->handles['late']->await(),
            'lost condition in a scope' => [
                $late = $context->select(['late' => $context->deferCondition(static fn (): bool => false, 'never'), 'first' => $context->deferTimer(1)])->handles['late'],
                $context->cancellationScope(static fn (): mixed => $late->await()),
            ],
            'child of an inner scope' => [
                $step = $context->cancellationScope(static fn (): mixed => $context->cancellationScope(static function (CancellationScope $inner) use ($child): mixed {
                    $step = $child();
                    $inner->cancel('enough');

                    return $step;
                })),
                $context->sleep(1),
                // The child still cleans up, but the workflow doesn't wait for that.
                self::ended(static fn (): mixed => $step->await()),
            ],
            'child of two cancelled scopes' => $context->cancellationScope(static function (CancellationScope $outer) use ($context, $child): void {
                $context->cancellationScope(static function (CancellationScope $inner) use ($child): void {
                    $child();
                    $inner->cancel('enough');
                });
                $context->sleep(1);
                $outer->cancel('enough');
            }),
            'record before the end of a scope' => $context->cancellationScope(static function (CancellationScope $scope) use ($context, $child): void {
                $child();
                $scope->cancel('enough');
                $context->cancellationShield(static fn (): mixed => $context->sleep(1));
                $context->sideEffect(static fn (): int => 1);
            }),
            'condition before the end of a scope' => $context->cancellationScope(static function (CancellationScope $scope) use ($context): void {
                $scope->cancel('enough');
                $context->cancellationShield(static fn (): mixed => $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go'));
                $context->sideEffect(static fn (): int => 1);
            }),
            'step that ended after its scope' => [
                $step = $context->cancellationScope(static function (CancellationScope $scope) use ($context): mixed {
                    $step = $context->startChildWorkflow('sleeps', [1], ['cancellation_policy' => 'abandon']);
                    $scope->cancel('enough');

                    return $step;
                }),
                $context->sleep(3),
                $step->await(),
            ],
            'step of a scope that runs on' => $context->cancellationScope(static fn (): mixed => $context->select([
                'now' => $context->deferCondition(static fn (): bool => true, 'now'), 'late' => $context->deferTimer(15),
            ])->handles['late'], shieldParent: true)->await(),
            'local cleanup' => null,
            'local activity in a shield' => $context->cancellationShield(static fn (): mixed => [$context->sleep(8), $context->localActivity('quick', options: ['cancellation_policy' => 'try_cancel'])]),
        };
    }

    private static function ended(callable $wait): void
    {
        try {
            $wait();
        } catch (WorkflowCancelled) {
        }
    }
}
