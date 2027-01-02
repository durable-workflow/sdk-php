<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * Calls that leave nothing in history: a group that is cancelled before it starts, and a second cancel() of a scope. The
 * next recorded step belongs to the call after them.
 */
final class NotInHistoryWorkflow
{
    public const FORMS = [
        'a group in a cancelled scope',
        'a group in a cancelled scope of a cancelled run',
        'a group in a cancelled run',
        'a second cancel()',
    ];

    public static function run(WorkflowContext $context, string $form): string
    {
        if ($form === 'a second cancel()') {
            return self::cancelTwice($context);
        }
        $groups = static function (\Closure $first) use ($context): void {
            try {
                $first();
            } catch (WorkflowCancelled $cancelled) {
                $context->all([$context->deferActivity('brief', [1]), $context->deferTimer(1)], 'cancel_remaining');
                $context->activity('brief', [2]);
                throw $cancelled;
            }
        };
        $group = static fn (): array => $context->all([static fn (): mixed => $context->localActivity('brief', [0]), $context->deferTimer(600)]);
        $inAScope = static function () use ($context, $groups, $group): void {
            try {
                $groups(static fn (): mixed => $context->cancellationScope(static function (CancellationScope $scope) use ($group): void {
                    $scope->cancel('enough', 60);
                    $group();
                }));
            } catch (WorkflowCancelled) {
            }
        };
        if (str_ends_with($form, 'of a cancelled run')) {
            try {
                $context->sleep(3);
                $context->sleep(600);
            } catch (WorkflowCancelled $cancelled) {
                $inAScope();
                throw $cancelled;
            }
        }
        if (str_contains($form, 'scope')) {
            $inAScope();
        } else {
            $context->cancellationShield(static fn () => $context->sleep(3));
            $groups($group);
        }

        return 'done';
    }

    private static function cancelTwice(WorkflowContext $context): string
    {
        $first = $context->cancellationScope(static fn (CancellationScope $scope): CancellationScope => $scope);
        $second = $context->cancellationScope(static fn (CancellationScope $scope): CancellationScope => $scope);
        $first->cancel('enough', 60);
        $context->activity('brief', [1]);
        $first->cancel('enough', 60);
        $second->cancel('enough', 60);
        $context->activity('brief', [2]);

        return 'done';
    }
}
