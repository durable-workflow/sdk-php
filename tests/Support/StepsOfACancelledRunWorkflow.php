<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\WorkflowContext;

/** The run is cancelled, and its cleanup awaits each step twice: at once, and when all of them have ended. */
final class StepsOfACancelledRunWorkflow
{
    /** What the two rounds of awaits gave, for the place where the cancellation arrived. */
    public const SEEN = [
        'at a child that has just ended' => ['child' => 'cancelled', 'ended child' => 'ended'],
        'at another step' => ['activity' => 'cancelled', 'abandoned activity' => 'cancelled', 'timer' => 'cancelled', 'child' => 'cancelled',
            'abandoned activity of a left scope' => 'cancelled', 'abandoned child of a left scope' => 'cancelled', 'ended child' => 'ended'],
    ];

    /** @var int<0, max> in microseconds */
    public static int $pause = 2_500_000;

    public static function run(WorkflowContext $context, string $form): never
    {
        $steps = [];
        try {
            if ($form === 'at another step') {
                self::startMany($context, $steps);
            }
            $steps['ended child'] = $context->startChildWorkflow('brief', [1]);
            $steps['child'] = $context->startChildWorkflow('brief', [$form === 'at another step' ? 14 : 4]);
            $context->cancellationShield(static fn () => $context->sleep(3)); // The request comes now.
            if ($form === 'at another step') {
                $context->sleep(600);
            }
            usleep(self::$pause); // The child ends in another worker while this task runs.
            $steps['child']->await();
            throw new \LogicException('The run was not cancelled.');
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static function () use ($context, $form, $steps): void {
                $seen = [self::awaitAll($steps, $form)];
                $context->sleep(12);
                $seen[] = self::awaitAll($steps, $form);
                $context->activity('brief', [0, $seen]);
            });
            throw $cancelled;
        }
    }

    /** @param array<string, mixed> $steps */
    private static function startMany(WorkflowContext $context, array &$steps): void
    {
        $abandon = ['cancellation_policy' => 'abandon'];
        $activity = static fn (array $options = []) => $context->select(['step' => $context->deferActivity('brief', [14], $options), 'quick' => $context->deferTimer(1)])->handles['step'];
        $steps['activity'] = $activity();
        $steps['abandoned activity'] = $activity($abandon + ['schedule_to_close_timeout' => 60]);
        $steps['timer'] = $context->select(['step' => $context->deferTimer(14), 'quick' => $context->deferActivity('brief', [0])])->handles['step'];
        $context->cancellationScope(static function () use ($context, $activity, $abandon, &$steps): void {
            $steps['abandoned activity of a left scope'] = $activity($abandon + ['schedule_to_close_timeout' => 60]);
            $steps['abandoned child of a left scope'] = $context->select(['step' => $context->deferChildWorkflow('brief', [14], $abandon), 'quick' => $context->deferTimer(1)])->handles['step'];
        });
    }

    /**
     * @param array<string, mixed> $steps
     * @return array<string, string>
     */
    private static function awaitAll(array $steps, string $form): array
    {
        $seen = [];
        foreach (array_keys(self::SEEN[$form]) as $name) {
            try {
                $steps[$name]->await();
                $seen[$name] = 'ended';
            } catch (WorkflowCancelled) {
                $seen[$name] = 'cancelled';
            }
        }

        return $seen;
    }
}
