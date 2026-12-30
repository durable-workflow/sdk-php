<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\SelectionResult;
use DurableWorkflow\Worker\WorkflowContext;

/** A timer wins a race against a condition in a scope. The workflow leaves the scope and awaits the condition. */
final class LosingConditionWorkflow
{
    public const CANCELLED = ['before the await', 'long before the await', 'by an update'];
    public const PLACES = ['in the run', 'in another scope', 'in a shield'];

    public static function run(WorkflowContext $context, string $cancelled, string $place, ?int $limit): string
    {
        [$scope, $race] = $context->cancellationScope(static fn (CancellationScope $scope): array => [$scope, $context->select([
            'timer' => $context->deferTimer(1),
            'condition' => $context->deferCondition(static fn (): bool => false, 'never', $limit),
        ])]);
        if ($cancelled !== 'by an update') {
            $scope->cancel('enough', 60);
        }
        if ($cancelled === 'long before the await') {
            $context->sleep(2);
        }
        try {
            self::await($context, $race, $place);
        } catch (WorkflowCancelled) {
            $context->activity('cleanup');
        }
        $context->sleep(1);
        $context->activity('next');

        return 'went on';
    }

    private static function await(WorkflowContext $context, SelectionResult $race, string $place): mixed
    {
        $await = static fn (): mixed => $race->handles['condition']->await();

        return match ($place) {
            'in the run' => $await(),
            'in another scope' => $context->cancellationScope($await),
            'in a shield' => $context->cancellationShield($await),
        };
    }
}
