<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\ScopedCancellationContext;
use DurableWorkflow\Worker\WorkflowContext;

/** Waits in a scope in one of many forms. The code around the scope cleans up without a shield (durable-workflow/.github#904). */
final class AroundScopeWorkflow
{
    public static function run(WorkflowContext $context, string $form): void
    {
        $seen = [];
        $after = static fn (string $what): string => $context->activity('after', [$what]);
        $timer = static fn (): mixed => $context->sleep(600);
        $scope = static fn (callable $body): mixed => $context->cancellationScope($body);
        $rethrow = static function (callable $handle) use ($timer): void {
            try {
                $timer();
            } catch (WorkflowCancelled $cancelled) {
                $handle();
                throw $cancelled;
            }
        };
        $what = static fn (WorkflowCancelled $cancelled): string => ($cancelled->context instanceof ScopedCancellationContext ? 'scope' : 'run')
            .($context->isCancellationRequested() ? ', run cancelled' : ', run not cancelled');
        $body = match ($form) {
            'timer' => static fn () => $scope($timer),
            'activity' => static fn () => $scope(static fn () => $context->activity('never', [], ['queue' => 'nobody'])),
            'child' => static fn () => $scope(static fn () => $context->childWorkflow('waits', [])),
            'condition' => static fn () => $scope(static fn () => $context->waitCondition(static fn (): bool => false, 'never')),
            'group' => static fn () => $scope(static fn () => $context->all([static fn () => $context->sleep(600), static fn () => $context->sleep(601)])),
            'race' => static fn () => $scope(static fn () => $context->select([
                'late' => $context->deferActivity('never', [], ['queue' => 'nobody']), 'later' => $context->deferTimer(600)])),
            'nested' => static fn () => $scope(static fn () => $scope($timer)),
            'cleanup in both scopes' => static function () use ($context, $scope, $rethrow, $after, &$seen): void {
                $scope(static function () use ($context, $scope, $rethrow, $after, &$seen): void {
                    $clean = static function (string $what) use ($context, $after, &$seen): void {
                        $seen[] = $context->cancellationShield(static fn (): string => $after($what));
                    };
                    try {
                        $scope(static fn () => $rethrow(static fn () => $clean('inner cleaned up')));
                    } catch (WorkflowCancelled $cancelled) {
                        $clean('outer cleaned up');
                        throw $cancelled;
                    }
                });
            },
            'wrapped' => static fn () => $scope(static function () use ($timer): void {
                try {
                    $timer();
                } catch (WorkflowCancelled $cancelled) {
                    throw new \RuntimeException('The order stopped.', previous: $cancelled);
                }
            }),
            'step before the exit' => static fn () => $scope(static fn () => $rethrow(static fn () => $context->sideEffect(static fn (): int => 1))),
            'a shield in the scope' => static function () use ($context, $scope, $timer, $after, &$seen): void {
                $scope(static function () use ($context, $timer, $after, &$seen): void {
                    $context->cancellationShield(static fn () => $context->sleep(4));
                    $seen[] = $context->cancellationShield(static fn (): string => $after('shielded step'));
                    $timer();
                });
            },
            'a child of an ended scope' => static fn () => $scope(static fn () => $context->startChildWorkflow('waits', []))->await(),
            'a step of an ended scope' => static fn () => $scope(static fn () => $context->select([
                'soon' => $context->deferTimer(1), 'late' => $context->deferActivity('never', [], ['queue' => 'nobody'])]))->handles['late']->await(),
            'handled inside' => static function () use ($scope, $timer, &$seen): void {
                $scope(static function () use ($timer, &$seen): void {
                    try {
                        $timer();
                    } catch (WorkflowCancelled) {
                        $seen[] = 'handled';
                    }
                });
            },
            'replaced inside' => static function () use ($scope, $timer, &$seen): void {
                try {
                    $scope(static function () use ($timer): void {
                        try {
                            $timer();
                        } catch (WorkflowCancelled) {
                            throw new \RuntimeException('The order stopped.');
                        }
                    });
                } catch (\RuntimeException) {
                    $seen[] = 'another error';
                }
            },
            'a shield around the scope' => static function () use ($context, $scope, &$seen): void {
                $context->cancellationShield(static fn () => $scope(static fn () => $context->sleep(4)));
                $seen[] = 'whole scope';
            },
            'cancelled by the workflow first' => static function () use ($context, $timer, $after, $what, &$seen): void {
                try {
                    $context->cancellationScope(static function (CancellationScope $scope) use ($context, $timer, $after, &$seen): void {
                        $scope->cancel('not needed');
                        try {
                            $timer();
                        } catch (WorkflowCancelled $cancelled) {
                            $context->cancellationShield(static fn () => $context->sleep(4));
                            $seen[] = $context->cancellationShield(static fn (): string => $after('inside'));
                            throw $cancelled;
                        }
                    });
                } catch (WorkflowCancelled $cancelled) {
                    // The run was cancelled in the meantime, but this isn't its cancellation.
                    $seen[] = $what($cancelled);
                }
            },
        };
        try {
            $body();
            $after('never');
        } catch (WorkflowCancelled|\RuntimeException $error) {
            $cancelled = $error instanceof WorkflowCancelled ? $error : $error->getPrevious();
            $seen[] = $what($cancelled);
            $seen[] = $after('released');
            $seen[] = $after('told');
            $context->activity('report', [$seen]);
            throw $error;
        }
    }
}
