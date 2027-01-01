<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\WorkflowContext;

/** The workflow awaits a condition that lost its race. That wait is cancelled, and the cleanup awaits the same handle again. */
final class CancelledSecondWaitWorkflow
{
    /** What the workflow saw, by who is cancelled: a step of a cancelled scope always gives the scope's cancellation. */
    public const SEEN = [
        'scope' => ['timer', 'cancelled', 'cancelled'],
        'run' => ['timer', 'cancelled', false],
    ];

    /** @return list<mixed> */
    public static function run(WorkflowContext $context, string $cancelled): array
    {
        $seen = [];
        $body = static function () use ($context, &$seen): void {
            $race = $context->select(['approved' => $context->deferCondition(static fn (): bool => false, 'approved', 4), 'timer' => $context->deferTimer(1)]);
            $seen[] = $race->key;
            try {
                $race->handles['approved']->await();
            } catch (WorkflowCancelled $error) {
                $seen[] = 'cancelled';
                try {
                    $seen[] = $context->cancellationShield(static fn (): mixed => $race->handles['approved']->await());
                } catch (WorkflowCancelled) {
                    $seen[] = 'cancelled';
                }
                throw $error;
            }
        };
        try {
            $cancelled === 'scope' ? $context->cancellationScope($body) : $body();
        } catch (WorkflowCancelled $error) {
            $context->activity('note', [$seen]);
            if ($cancelled === 'run') {
                throw $error;
            }
        }

        return $seen;
    }
}
