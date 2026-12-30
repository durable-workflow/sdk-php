<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\WorkflowContext;

/** Local activities in every place where a workflow can call one. Each run starts with one outside of all of them. */
final class LocalActivityPlacesWorkflow
{
    /** Place => the activities that run, in their order. A worker is lost during the first `b` of a `lost` place. */
    public const PLACES = [
        'with a policy' => ['first', 'a'], 'scope' => ['first', 'a', 'b'], 'group' => ['first', 'a', 'b'], 'nested groups' => ['first', 'a', 'b'],
        'group in a scope' => ['first', 'a', 'b'], 'group in a shield' => ['first', 'a', 'b'], 'group with a condition' => ['first', 'a', 'b'],
        'group with a retry' => ['first', 'a', 'a', 'b'], 'long' => ['first', 'a', 'b'],
        'lost in a group' => ['first', 'a', 'b', 'remote', 'b', 'c'], 'lost in a scope' => ['first', 'a', 'b', 'b', 'c'],
    ];
    /** Place => the activities that run if the run is cancelled during `a`. */
    public const CANCELLED = ['scope' => ['first', 'a', 'undo'], 'group' => ['first', 'a', 'undo'], 'group in a scope' => ['first', 'a', 'undo']];

    /** @param array<string, int> $seconds how long an activity takes */
    public static function run(WorkflowContext $context, string $id, string $place, array $seconds = []): string
    {
        $local = static fn (string $name, array $options = []): mixed => $context->localActivity('mark', [$id, $name, $seconds[$name] ?? 0],
            $options + ['retry_policy' => ['max_attempts' => 3], 'start_to_close_timeout' => 120]);
        $a = static fn (): mixed => $local('a');
        $b = static fn (): mixed => $local('b');
        $c = static fn (): mixed => $local('c');
        $local('first');
        $group = static fn (): array => $context->all([$a, $context->deferTimer(1), $b]);
        try {
            match ($place) {
                'with a policy' => $local('a', ['cancellation_policy' => 'wait_cancellation_completed']),
                'scope' => $context->cancellationScope(static fn (): array => [$a(), $b()]),
                'group', 'group with a retry', 'long' => $group(),
                'nested groups' => $context->all([$a, static fn (): array => $context->all([$b, $context->deferTimer(1)])]),
                'group in a scope' => $context->cancellationScope($group),
                'group in a shield' => $context->cancellationShield($group),
                'group with a condition' => $context->all([$a, $context->deferCondition(static fn (): bool => false, 'never', 1), $b]),
                'lost in a group' => $context->all([$a, $context->deferActivity('mark', [$id, 'remote', 0]), $context->deferTimer(1), $b, $c]),
                'lost in a scope' => $context->cancellationScope(static fn (): array => [$a(), $b(), $c()]),
            };
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static fn (): mixed => $local('undo'));
            throw $cancelled;
        }

        return 'done';
    }
}
