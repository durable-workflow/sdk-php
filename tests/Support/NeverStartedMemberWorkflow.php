<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** A race is won at once, so its other member never starts. The workflow cancels the scope of the race and awaits that member. */
final class NeverStartedMemberWorkflow
{
    public const MEMBERS = ['activity', 'timer', 'child', 'group'];

    /** What the two awaits gave, by where the workflow awaits the member. */
    public const SEEN = [
        'outside, in the same task' => ['cancelled', 'cancelled'],
        'outside, in a later task' => ['cancelled', 'cancelled'],
        'outside, after the scope around it was cancelled' => ['cancelled', 'cancelled'],
        'in a shield of the scope, in the same task' => ['cancelled', 'cancelled'],
        'in the cleanup of the scope' => ['cancelled', 'cancelled'],
        'outside, from a shielded scope' => ['result', 'result'],
        'outside, without a cancellation' => ['result', 'result'],
    ];

    /** @return list<string> */
    public static function run(WorkflowContext $context, string $where, string $member): array
    {
        $late = null;
        $seen = [];
        $await = static function () use (&$late, &$seen): void {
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
                    default => static fn () => $context->all([$context->deferActivity('late'), $context->deferTimer(1)]),
                },
            ])->handles['late'];
        };
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $where, $race, $await): void {
                match ($where) {
                    'outside, after the scope around it was cancelled' => $context->cancellationScope($race),
                    'outside, from a shielded scope' => $context->cancellationScope($race, true),
                    default => $race(),
                };
                if ($where !== 'outside, without a cancellation') {
                    $scope->cancel('enough', 60);
                }
                if ($where === 'in a shield of the scope, in the same task') {
                    $context->cancellationShield($await);
                } elseif ($where === 'in the cleanup of the scope') {
                    try {
                        $context->sleep(5);
                    } catch (WorkflowCancelled) {
                        $context->cancellationShield($await);
                    }
                }
            });
        } catch (WorkflowCancelled) {
        }
        if ($where === 'outside, in a later task') {
            $context->sleep(1);
        }
        if ($seen === []) {
            $await();
        }
        $context->activity('note');

        return $seen;
    }
}
