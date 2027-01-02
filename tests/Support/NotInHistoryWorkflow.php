<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * Calls that leave nothing in history: a group that is cancelled before it starts, a second cancel() of a scope, and each
 * call in a scope whose cancellation has arrived. The next recorded step belongs to the call after them.
 */
final class NotInHistoryWorkflow
{
    public const FORMS = [
        'a group in a cancelled scope',
        'a group in a cancelled scope of a cancelled run',
        'a group in a cancelled run',
        'a second cancel()',
    ];

    /** Calls that the workflow makes again, with the same arguments. */
    public const CALLS = ['timer', 'activity', 'local activity', 'child', 'group', 'race', 'race with a true condition', 'true condition', 'condition with a time limit',
        'condition that is true later', 'signal that has come', 'signal that comes later', 'scope', 'started child', 'side effect'];

    /** Where the first of these calls is: where the cancellation of its scope arrives, or after that. Or it's recorded, and the cancellation arrives after it. */
    public const PLACES = ['at the cancellation', 'after the cancellation', 'before the cancellation'];

    /**
     * What the call gave in the cancelled scope, in a shield there, and after the scope. In the last place, the run is cancelled, and there's no shield.
     *
     * @return list<string>
     */
    public static function seen(string $call, string $place): array
    {
        $ends = $call === 'condition with a time limit' ? 'false' : 'done';
        $waits = !in_array($call, ['true condition', 'signal that has come', 'side effect'], true)
            && ($call !== 'race with a true condition' || $place === 'after the cancellation');

        return [$waits ? 'cancelled' : 'done', $ends, $ends];
    }

    /** @return list<string> */
    public static function again(WorkflowContext $context, string $call, string $place): array
    {
        $seen = [];
        $now = (object) ['open' => str_contains($call, 'true condition')];
        $calls = [
            'timer' => static fn (): mixed => $context->sleep(2),
            'activity' => static fn (): mixed => $context->activity('brief', [2]),
            'local activity' => static fn (): mixed => $context->localActivity('brief', [2], ['cancellation_policy' => 'try_cancel']),
            'child' => static fn (): mixed => $context->childWorkflow('brief', [2]),
            'group' => static fn (): mixed => $context->all([static fn (): mixed => $context->localActivity('brief', [1]), $context->deferActivity('brief', [2]), $context->deferTimer(1)]),
            'race' => static fn (): mixed => $context->select(['activity' => $context->deferActivity('brief', [2]), 'timer' => $context->deferTimer(600)])->result(),
            'race with a true condition' => static fn (): mixed => $context->select(['condition' => $context->deferCondition(static fn (): bool => $now->open, 'open'), 'timer' => $context->deferTimer(600)])->result(),
            'true condition' => static fn (): mixed => $context->waitCondition(static fn (): bool => $now->open, 'open'),
            'condition with a time limit' => static fn (): mixed => $context->waitCondition(static fn (): bool => false, 'never', 2),
            'condition that is true later' => static fn (): mixed => $context->waitCondition(static fn (): bool => $now->open, 'open'),
            'signal that has come' => static fn (): mixed => $context->waitCondition(static fn (): bool => $context->signals('early') !== [], 'signal'),
            'signal that comes later' => static fn (): mixed => $context->waitCondition(static fn (): bool => $context->signals('late') !== [], 'signal'),
            'scope' => static fn (): mixed => $context->cancellationScope(static fn (): mixed => $context->activity('brief', [2])),
            'started child' => static fn (): mixed => $context->startChildWorkflow('brief', [2])->await(),
            'side effect' => static fn (): mixed => $context->sideEffect(static fn (): int => 1),
        ];
        $see = static function (bool $shielded = false) use ($context, $call, $calls, &$seen): void {
            try {
                $value = $shielded && $call === 'scope'
                    ? $context->cancellationScope(static fn (): mixed => $context->activity('brief', [2]), true)
                    : $calls[$call]();
                $seen[] = $value === false ? 'false' : 'done';
            } catch (WorkflowCancelled) {
                $seen[] = 'cancelled';
            }
        };
        if ($place === 'before the cancellation') {
            try {
                $context->cancellationScope(static function () use ($see, $context): void {
                    $see();
                    $context->sleep(600);
                });
            } catch (WorkflowCancelled $cancelled) {
                $now->open = true;
                $see();
                $see(true);
                $context->activity('brief', [0, $seen]);
                throw $cancelled;
            }
        }
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $place, $see, $now): void {
                $scope->cancel('enough', 60);
                if ($place === 'after the cancellation') {
                    try {
                        $context->sleep(600);
                    } catch (WorkflowCancelled) {
                    }
                }
                $see();
                $now->open = true;
                $context->cancellationShield(static fn () => $see(true));
            });
        } catch (WorkflowCancelled) {
        }
        $see();
        $context->activity('brief', [0, $seen]);

        return $seen;
    }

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
