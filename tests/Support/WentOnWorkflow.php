<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\WorkflowContext;

/** A workflow that awaits a step it has started before, goes on, and is cancelled at its next step. */
final class WentOnWorkflow
{
    /** What comes before the cancelled step. None of the calls at the end of a line takes a place in history. */
    public const BEFORE = ['child', 'race', 'lost condition', 'cancelled loser', 'shield', 'long shield', 'version'];
    public const NEXT = ['timer', 'activity', 'child', 'started child', 'group', 'condition'];
    /** The run is cancelled while a long shield is still open. */
    private const LONG_SECONDS = 30;

    /** No worker takes the activities of this queue. */
    private const NOBODY = ['queue' => 'nobody-works-here'];

    public static function run(WorkflowContext $context, string $place, string $before, string $next): void
    {
        $steps = static function () use ($context, $before, $next): void {
            self::before($context, $before);
            self::next($context, $next);
        };
        try {
            $place === 'scope' ? $context->cancellationScope($steps) : $steps();
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static fn (): mixed => $context->activity('cleanup'));
            throw $cancelled;
        }
    }

    private static function before(WorkflowContext $context, string $before): void
    {
        $child = static fn (int $seconds): mixed => $context->startChildWorkflow('sleeps', [$seconds])->await();
        $race = static fn (string $late): mixed => $context->select(['first' => $context->deferTimer(1), 'late' => $context->deferActivity($late, [], $late === 'never' ? self::NOBODY : [])])->handles['late'];
        match ($before) {
            'child' => $child(1),
            'race' => $race('slow')->await(),
            'lost condition' => $context->select([
                'late' => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'), 'first' => $context->deferTimer(1),
            ])->handles['late']->await(),
            'cancelled loser' => $race('never')->cancel(),
            'shield' => $context->cancellationShield(static fn (): mixed => $child(1)),
            'long shield' => $context->cancellationShield(static fn (): mixed => $child(self::LONG_SECONDS)),
            'version' => [$context->getVersion('v', -1, 1), $context->sleep(1), $context->getVersion('v', -1, 1)],
        };
    }

    private static function next(WorkflowContext $context, string $next): void
    {
        match ($next) {
            'timer' => $context->sleep(600),
            'activity' => $context->activity('never', [], self::NOBODY),
            'child' => $context->childWorkflow('sleeps', [600]),
            'started child' => $context->startChildWorkflow('sleeps', [600])->await(),
            'group' => $context->all([$context->deferTimer(600), $context->deferActivity('never', [], self::NOBODY)]),
            'condition' => $context->waitCondition(static fn (): bool => false, 'never'),
        };
    }
}
