<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** Three local activities, with a pause after the first in which the workers are replaced. */
final class LocalActivityFormsWorkflow
{
    /** The places where the two kinds of local activities take different steps. */
    public const PLACES = ['in the run', 'in a shield', 'in the cleanup of a scope'];
    /** Here only prepared local activities can run. */
    public const PREPARED_PLACES = ['in a scope', 'in a group', 'in a group in a shield'];

    public static function run(WorkflowContext $context, string $id, string $place): string
    {
        $mark = static fn (int $number): mixed => $context->localActivity('mark', ["{$id} {$number}"]);
        $one = static function () use ($context, $mark): void {
            $mark(1);
            $context->sleep(6);
            $mark(2);
            $mark(3);
        };
        $group = static function () use ($context, $mark): void {
            $context->all([static fn (): mixed => $mark(1)]);
            $context->sleep(6);
            $context->all([static fn (): mixed => $mark(2), static fn (): mixed => $mark(3)]);
        };
        match ($place) {
            'in the run' => $one(),
            'in a shield' => $context->cancellationShield($one),
            'in the cleanup of a scope' => self::cleanup($context, $one),
            'in a scope' => $context->cancellationScope($one),
            'in a group' => $group(),
            'in a group in a shield' => $context->cancellationShield($group),
        };

        return 'done';
    }

    private static function cleanup(WorkflowContext $context, \Closure $steps): void
    {
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $steps): void {
                $scope->cancel('enough', 60);
                try {
                    $context->sleep(60);
                } catch (WorkflowCancelled $cancelled) {
                    $context->cancellationShield($steps);
                    throw $cancelled;
                }
            });
        } catch (WorkflowCancelled) {
        }
    }
}
