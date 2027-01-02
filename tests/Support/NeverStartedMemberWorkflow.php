<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** A race is won at once, so its other member never starts. The workflow cancels the scope of the race and awaits that member. */
final class NeverStartedMemberWorkflow
{
    public const MEMBERS = ['activity', 'timer', 'child', 'group', 'condition'];

    /** What the two awaits gave, by where the workflow awaits the member. */
    public const SEEN = [
        'outside, in the same task' => ['cancelled', 'cancelled'],
        'outside, in a later task' => ['cancelled', 'cancelled'],
        'outside, after the scope around it was cancelled' => ['cancelled', 'cancelled'],
        'in a shield of the scope, in the same task' => ['cancelled', 'cancelled'],
        'in the cleanup of the scope' => ['cancelled', 'cancelled'],
        'in the cleanup of the scope around it' => ['cancelled', 'cancelled'],
        'outside, after the scope around it had its cancellation' => ['cancelled', 'cancelled'],
        'in the cleanup in which the race is' => ['result', 'result'],
        'in the cleanup in which the race is, in a scope of its own' => ['result', 'result'],
        'in the cleanup in which the race is, in a cancelled scope around it' => ['result', 'result'],
        'outside, after a child of the scope got the cancellation' => ['cancelled', 'cancelled'],
        'outside, after a child of the scope has stopped' => ['cancelled', 'cancelled'],
        'outside, while a child of the scope stops' => ['cancelled', 'cancelled'],
        'outside, while a child of the scope stops, in a later task' => ['cancelled', 'cancelled'],
        'outside, when a child that started in a shield of the scope stops' => ['cancelled', 'cancelled'],
        'in a scope of its own, after a child of the scope has stopped' => ['cancelled', 'cancelled'],
        'outside, after the scope around it was cancelled and its child has stopped' => ['cancelled', 'cancelled'],
        'outside, when the workflow cancels the scope after its end' => ['cancelled', 'cancelled'],
        'outside, when the workflow cancels the scope after its end and a child of the scope takes 10 seconds to stop' => ['cancelled', 'cancelled'],
        'outside, when a shielded timer of the scope lies in between' => ['cancelled', 'cancelled'],
        'outside, when the race is in a shield of the scope' => ['cancelled', 'cancelled'],
        'outside, from a shielded scope' => ['result', 'result'],
        'outside, without a cancellation' => ['result', 'result'],
    ];

    /** @var (\Closure(string): void)|null what the worker does when the workflow comes to the first await, with the workflow's ID */
    public static ?\Closure $atTheAwait = null;

    /** @return list<string> */
    public static function run(WorkflowContext $context, string $where, string $member): array
    {
        $late = $child = $ended = null;
        $seen = [];
        $await = static function () use ($context, &$late, &$seen): void {
            if (self::$atTheAwait !== null) {
                (self::$atTheAwait)($context->workflowId);
            }
            for ($time = 0; $time < 2; ++$time) {
                try {
                    $late->await();
                    $seen[] = 'result';
                } catch (WorkflowCancelled) {
                    $seen[] = 'cancelled';
                }
            }
        };
        $race = static function () use ($context, $member, &$late): void {
            $late = $context->select([
                'ready' => $context->deferCondition(static fn (): bool => true, 'ready'),
                'late' => match ($member) {
                    'activity' => $context->deferActivity('late'),
                    'timer' => $context->deferTimer(1),
                    'child' => $context->deferChildWorkflow('late'),
                    'condition' => $context->deferCondition(static fn (): bool => true, 'late'),
                    default => static fn () => $context->all([$context->deferActivity('late'), $context->deferTimer(1)]),
                },
            ])->handles['late'];
        };
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $where, $race, $await, &$child, &$ended): void {
                $ended = $scope;
                match ($where) {
                    'outside, after the scope around it was cancelled', 'outside, after the scope around it was cancelled and its child has stopped',
                    'in the cleanup of the scope around it',
                    'outside, after the scope around it had its cancellation' => $context->cancellationScope($race),
                    'outside, from a shielded scope' => $context->cancellationScope($race, true),
                    'in the cleanup in which the race is', 'in the cleanup in which the race is, in a scope of its own',
                    'in the cleanup in which the race is, in a cancelled scope around it' => null,
                    'outside, when the race is in a shield of the scope' => $context->cancellationShield($race),
                    default => $race(),
                };
                if ($where === 'in the cleanup in which the race is, in a cancelled scope around it') {
                    // The cancellation of the middle scope arrives in the inner one. The outer one is cancelled too.
                    $context->cancellationScope(static function (CancellationScope $middle) use ($context, $scope, $race, $await): void {
                        try {
                            $context->cancellationScope(static function () use ($context, $scope, $middle): void {
                                $scope->cancel('enough', 60);
                                $middle->cancel('enough', 60);
                                $context->sleep(5);
                            });
                        } catch (WorkflowCancelled) {
                            $context->cancellationShield(static function () use ($race, $await): void {
                                $race();
                                $await();
                            });
                        }
                    });

                    return;
                }
                if (str_starts_with($where, 'in the cleanup in which the race is')) {
                    try {
                        $context->cancellationScope(static function (CancellationScope $inner) use ($context): void {
                            $inner->cancel('enough', 60);
                            $context->sleep(5);
                        });
                    } catch (WorkflowCancelled) {
                        $scope->cancel('enough', 60);
                        $context->cancellationShield(static function () use ($context, $where, $race, $await): void {
                            str_ends_with($where, 'of its own') ? $context->cancellationScope($race) : $race();
                            $await();
                        });
                    }

                    return;
                }
                $start = static function () use ($context, $where, &$child): void {
                    $child = $context->startChildWorkflow('slow', [str_contains($where, '10 seconds') ? 10 : 2], ['cancellation_policy' => str_contains($where, 'got the cancellation') ? 'try_cancel' : 'wait_cancellation_completed']);
                };
                if (str_contains($where, ' child') && !str_contains($where, 'in a shield')) {
                    $start();
                }
                if ($where !== 'outside, without a cancellation' && !str_contains($where, 'run was cancelled') && !str_contains($where, 'after its end')) {
                    $scope->cancel('enough', 60);
                }
                if (str_contains($where, 'shielded timer')) {
                    $context->cancellationShield(static fn (): mixed => $context->sleep(1));
                }
                if (str_contains($where, 'started in a shield')) {
                    $context->cancellationShield($start);
                }
                if ($where === 'in a shield of the scope, in the same task') {
                    $context->cancellationShield($await);
                } elseif ($where === 'outside, after the scope around it had its cancellation') {
                    $context->sleep(5);
                } elseif ($where === 'in the cleanup of the scope' || $where === 'in the cleanup of the scope around it') {
                    try {
                        $context->sleep(5);
                    } catch (WorkflowCancelled) {
                        $context->cancellationShield($await);
                    }
                }
            });
        } catch (WorkflowCancelled) {
        }
        if (str_contains($where, 'after its end')) {
            $ended->cancel('enough', 60);
        } elseif (str_ends_with($where, 'in a later task')) {
            $context->sleep(1);
        } elseif ($child !== null && !str_contains($where, 'while')) {
            try {
                $child->await();
            } catch (WorkflowCancelled) {
            }
        }
        if (str_starts_with($where, 'in a scope of its own')) {
            $context->cancellationScope($await);
        } elseif ($seen === []) {
            $await();
        }
        $context->activity('note');

        return $seen;
    }
}
