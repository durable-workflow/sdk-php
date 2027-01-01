<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** A child ends by itself just before the cancellation of a scope arrives. The workflow awaits it in the scope, in the cleanup and after the scope. */
final class AwaitedAtTheCancellationWorkflow
{
    /** What these three awaits gave. */
    public const SEEN = [
        'the workflow waits for the child' => ['cancelled', 'cancelled', 'cancelled'],
        'the workflow waits for a child that lost a race' => ['cancelled', 'cancelled', 'cancelled'],
        'the workflow waits for a timer' => ['cancelled', 'ended', 'ended'],
    ];

    /** @var int<0, max> in microseconds */
    public static int $pause = 2_500_000;

    /** @return list<string> */
    public static function run(WorkflowContext $context, string $form): array
    {
        $seen = [];
        $see = static function (\Closure $await) use (&$seen): void {
            try {
                $seen[] = $await() === 'ended' ? 'ended' : 'nothing';
            } catch (WorkflowCancelled) {
                $seen[] = 'cancelled';
            }
        };
        $child = null;
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $form, $see, &$child): void {
                $scope->cancel('enough', 60);
                $context->cancellationShield(static function () use ($context, $form, &$child): void {
                    $child = $form === 'the workflow waits for a child that lost a race'
                        ? $context->select(['child' => $context->deferChildWorkflow('brief'), 'timer' => $context->deferTimer(1)])->handles['child']
                        : $context->startChildWorkflow('brief');
                    $context->sleep(1);
                });
                usleep(self::$pause); // The child ends in another worker while this task runs.
                $see(static fn (): mixed => $form === 'the workflow waits for a timer' ? $context->sleep(30) : $child->await());
                $context->cancellationShield(static fn () => $see(static fn (): mixed => $child->await()));
            });
        } catch (WorkflowCancelled) {
        }
        $see(static fn (): mixed => $child->await());

        return $seen;
    }
}
