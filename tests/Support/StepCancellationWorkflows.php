<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * Workflows whose run or scope is cancelled at each kind of step. The recorded histories in
 * `tests/fixtures/step-cancellation` were made with them on a real Server. The `gated` activities
 * finish while the cancellation is being delivered.
 *
 * Each result names what the workflow saw, then its two cleanup steps.
 */
final class StepCancellationWorkflows
{
    private const ACTIVITIES = ['queue' => 'activities', 'retry_policy' => ['max_attempts' => 1]];

    /** @return array<string, Closure(WorkflowContext): mixed> */
    public static function all(): array
    {
        $workflows = [];
        foreach (self::steps() as $name => $step) {
            // The Server refuses a run's cancellation at a selection with an open condition or child (server#2049),
            // and misplaces the cleanup when the run is cancelled just before a group (server#2050).
            if (!in_array($name, ['select-condition', 'select-child', 'next-all', 'next-select'], true)) {
                $workflows["run-{$name}"] = self::cancelledRun($step);
            }
            $workflows["scope-{$name}"] = self::cancelledScope($step);
        }

        return $workflows;
    }

    /** @return array<string, Closure(WorkflowContext): mixed> */
    private static function steps(): array
    {
        $gated = static fn (WorkflowContext $context, array $options = []) => $context->deferActivity('gated', [], $options + self::ACTIVITIES);
        $shielded = static fn (WorkflowContext $context) => $context->cancellationScope(
            static fn () => $context->activity('gated', [], self::ACTIVITIES), shieldParent: true);

        return [
            'activity' => static fn (WorkflowContext $context) => $context->activity('gated', [], self::ACTIVITIES),
            'activity-abandon' => static fn (WorkflowContext $context) => $context->activity('gated', [],
                self::ACTIVITIES + ['cancellation_policy' => 'abandon', 'schedule_to_close_timeout' => 600]),
            'activity-failed' => static fn (WorkflowContext $context) => $context->activity('gated-failure', [], self::ACTIVITIES),
            'timer' => static fn (WorkflowContext $context) => $context->sleep(6),
            'child' => static fn (WorkflowContext $context) => $context->childWorkflow('gated-child'),
            'condition-timeout' => static fn (WorkflowContext $context) => $context->waitCondition(static fn (): bool => false, 'never', 6),
            'all' => static fn (WorkflowContext $context) => $context->all([$gated($context), $gated($context)]),
            'all-half' => static fn (WorkflowContext $context) => $context->all([$gated($context), $context->deferTimer(600)]),
            'select' => static fn (WorkflowContext $context) => $context->select(['work' => $gated($context), 'deadline' => $context->deferTimer(600)]),
            'select-condition' => static fn (WorkflowContext $context) => $context->select([
                'wait' => $context->deferCondition(static fn (): bool => false, 'never'), 'deadline' => $context->deferTimer(600)]),
            'select-child' => static fn (WorkflowContext $context) => $context->select([
                'child' => $context->deferChildWorkflow('gated-child'), 'deadline' => $context->deferTimer(600)]),
            // One member finishes and is read long before the cancellation reaches the other member.
            'handle' => static function (WorkflowContext $context) use ($gated): void {
                $selected = $context->select(['quick' => $context->deferTimer(1), 'work' => $gated($context)]);
                if ($selected->key !== 'quick') {
                    throw new \LogicException('The timer fires first.');
                }
                $context->activity('echo', ['read'], self::ACTIVITIES);
                $selected->remaining()['work']->await();
            },
            // The cancellation arrives during the inner scope, so it is delivered at a call that was never scheduled.
            'next-timer' => static function (WorkflowContext $context) use ($shielded): void { $shielded($context); $context->sleep(600); },
            'next-all' => static function (WorkflowContext $context) use ($shielded): void {
                $shielded($context);
                $context->all([$context->deferTimer(600), $context->deferTimer(600)]);
            },
            'next-select' => static function (WorkflowContext $context) use ($gated, $shielded): void {
                $shielded($context);
                $context->select(['work' => $gated($context), 'deadline' => $context->deferTimer(600)]);
            },
        ];
    }

    /** @param Closure(WorkflowContext): mixed $step */
    private static function cancelledRun(Closure $step): Closure
    {
        return static function (WorkflowContext $context) use ($step): array {
            $seen = self::outcome(static fn () => $step($context));

            return $context->cancellationShield(static fn (): array => [$seen, ...self::cleanup($context)]);
        };
    }

    /** @param Closure(WorkflowContext): mixed $step */
    private static function cancelledScope(Closure $step): Closure
    {
        return static function (WorkflowContext $context) use ($step): array {
            $seen = self::outcome(static fn () => $context->cancellationScope(static fn () => $step($context)));

            return [$seen, ...self::cleanup($context)];
        };
    }

    private static function outcome(Closure $body): string
    {
        try {
            $body();

            return 'finished';
        } catch (WorkflowCancelled) {
            return 'cancelled';
        } catch (ActivityFailed) {
            return 'failed';
        }
    }

    /** @return list<string> The worker is restarted during the timer, so the rest runs after a cold replay. */
    private static function cleanup(WorkflowContext $context): array
    {
        $first = $context->activity('echo', ['first'], self::ACTIVITIES);
        $context->sleep(4);

        return [$first, $context->activity('echo', ['second'], self::ACTIVITIES)];
    }
}
