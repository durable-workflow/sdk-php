<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * The workflows of tests/fixtures/lost-condition-in-a-scope. A run records the source of its conditions, so a change
 * here needs a new recording.
 */
final class LostConditionWorkflows
{
    /**
     * @param ?string $at receives where a workflow stands
     * @return array<string, Closure(WorkflowContext): string>
     */
    public static function all(?string &$at = null): array
    {
        return [
            'cancelled-at-the-condition' => static function (WorkflowContext $context) use (&$at): string {
                return self::raceThenWait($context, static fn (): bool => $context->signals('never') !== [], $at);
            },
            'cancelled-at-the-next-step' => static function (WorkflowContext $context) use (&$at): string {
                return self::raceThenWait($context, static fn (): bool => $context->signals('go') !== [], $at);
            },
        ];
    }

    private static function raceThenWait(WorkflowContext $context, Closure $condition, ?string &$at): string
    {
        return $context->cancellationScope(static function () use ($context, $condition, &$at): string {
            $at = 'race';
            $race = $context->select(['t' => $context->deferTimer(1), 'a' => $context->deferCondition($condition, 'a')]);
            $at = 'condition';
            $race->handles['a']->await();
            $at = 'next step';
            $context->sleep(300);

            return $race->key;
        });
    }
}
