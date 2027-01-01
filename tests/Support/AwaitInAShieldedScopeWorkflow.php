<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** The run is cancelled while the workflow is in a scope that is shielded from its parent. There it awaits a step from outside. */
final class AwaitInAShieldedScopeWorkflow
{
    public const FORMS = ['child of the run', 'loser of the run', 'child of the scope around it', 'loser of the scope around it',
        'child of the cancelled scope around it', 'loser of the cancelled scope around it'];

    /** What the await in the scope gives, and the next wait after it. */
    public const SEEN = ['ended', 'cancelled'];

    public static function run(WorkflowContext $context, string $form): mixed
    {
        $seen = [];
        $see = static function (\Closure $await) use (&$seen): void {
            try {
                $seen[] = $await();
            } catch (WorkflowCancelled) {
                $seen[] = 'cancelled';
            }
        };
        $body = static function (?CancellationScope $around = null) use ($context, $form, $see, &$seen): mixed {
            $step = str_starts_with($form, 'loser')
                ? $context->select(['child' => $context->deferChildWorkflow('brief', [6]), 'timer' => $context->deferTimer(1)])->handles['child']
                : $context->startChildWorkflow('brief', [6]);
            $context->cancellationScope(static function () use ($context, $form, $see, $step, $around): void {
                $context->sleep(3);
                $await = static function () use ($see, $step): void {
                    $see(static fn (): mixed => $step->await());
                };
                if (str_contains($form, 'cancelled scope')) {
                    $around?->cancel('enough', 60);
                    $context->cancellationScope($await);
                } else {
                    $await();
                }
            }, shieldParent: true);
            $see(static fn (): mixed => $context->sleep(600));

            return $context->cancellationShield(static fn (): mixed => $context->activity('echo', [$seen]));
        };

        return str_ends_with($form, 'scope around it') ? $context->cancellationScope($body) : $body();
    }
}
