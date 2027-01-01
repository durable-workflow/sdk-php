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
        'step of a scope that runs on', 'ended condition in a shield', 'condition in a shield', 'timed condition in a shield',
        'ended condition in a shield of a scope', 'condition in a shield of a scope', 'timed condition in a shield of a scope',
        'condition of a group in a shield of a scope', 'condition of a race in a shield of a scope',
        'cancelled scope', 'cancelled scope in a cancelled scope', 'cancelled scope in a cancelled scope with a local cleanup', 'scope in a shielded scope', 'cancelled scope in a shielded scope'];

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
            'condition of a group in a shield of a scope', 'condition of a race in a shield of a scope' => $context->cancellationScope(
                static function (CancellationScope $scope) use ($context, $form): void {
                    $scope->cancel('enough');
                    $steps = ['go' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'), 'timer' => $context->deferTimer(str_contains($form, 'group') ? 1 : 600)];
                    $context->cancellationShield(static fn (): mixed => str_contains($form, 'group') ? $context->all(array_values($steps)) : $context->select($steps));
                },
            ),
            'cancelled scope', 'cancelled scope in a cancelled scope', 'cancelled scope in a cancelled scope with a local cleanup', 'scope in a shielded scope', 'cancelled scope in a shielded scope' => [
                self::waitForAStepOfTheOuterScope($context, $form),
                $context->sleep(1),
            ],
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
            'ended condition in a shield', 'condition in a shield', 'timed condition in a shield' => self::lostConditionInAShield($context, $form),
            'ended condition in a shield of a scope', 'condition in a shield of a scope', 'timed condition in a shield of a scope' => self::ended(
                static fn (): mixed => $context->cancellationScope(static fn (CancellationScope $scope): mixed => self::lostConditionInAShield($context, $form, $scope)),
            ),
            'local cleanup' => null,
            'local activity in a shield' => $context->cancellationShield(static fn (): mixed => [$context->sleep(8), $context->localActivity('quick', options: ['cancellation_policy' => 'try_cancel'])]),
        };
    }

    /** Scopes inside each other. The innermost one waits for a step of the outermost one, which is cancelled, and then cleans up. */
    private static function waitForAStepOfTheOuterScope(WorkflowContext $context, string $form): void
    {
        $context->cancellationScope(static function (CancellationScope $outer) use ($context, $form): void {
            $step = $context->startChildWorkflow('sleeps', [600]);
            $inner = static fn (): mixed => $context->cancellationScope(static function (CancellationScope $inner) use ($context, $outer, $step, $form): void {
                if (str_starts_with($form, 'cancelled scope in')) {
                    $inner->cancel('enough');
                }
                $outer->cancel('enough');
                self::ended(static fn (): mixed => $step->await());
                $undo = static fn (): mixed => str_ends_with($form, 'local cleanup') ? $context->localActivity('undo', options: ['cancellation_policy' => 'try_cancel'])
                    : $context->activity('undo');
                $form === 'scope in a shielded scope' ? $undo() : $context->cancellationShield($undo);
            });
            str_ends_with($form, 'shielded scope') ? $context->cancellationScope($inner, shieldParent: true) : $inner();
        });
    }

    /** The workflow awaits a condition that lost its race in a shield. The cancellation has to come at the next wait, which is a condition, too. */
    private static function lostConditionInAShield(WorkflowContext $context, string $form, ?CancellationScope $cancelled = null): void
    {
        $race = static fn (): mixed => $context->select(['first' => $context->deferTimer(1), 'late' => $context->deferCondition(
            static fn (): bool => $context->signals('go') !== [], 'go', str_starts_with($form, 'timed') ? 3 : null,
        )])->handles['late'];
        $late = null;
        if (str_starts_with($form, 'ended')) {
            self::ended(static function () use ($context, $race, &$late): void {
                $context->cancellationScope(static function (CancellationScope $scope) use ($context, $race, &$late): void {
                    $late = $race();
                    $scope->cancel('enough');
                    $context->sleep(600);
                });
            });
        } else {
            $late = $race();
        }
        $cancelled?->cancel('enough');
        self::ended(static fn (): mixed => $context->cancellationShield(static fn (): mixed => $late->await()));
        $context->waitCondition(static fn (): bool => false, 'never');
    }

    private static function ended(callable $wait): void
    {
        try {
            $wait();
        } catch (WorkflowCancelled) {
        }
    }
}
