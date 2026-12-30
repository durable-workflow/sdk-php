<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** The workflow waits in many ways for an activity that keeps the only worker busy, and undoes it if it's cancelled. */
final class BusyWorkerWorkflow
{
    /** The Server delivers the cancellation while the worker is busy, so the activity stops. */
    public const STOPS = ['alone', 'as the second of three', 'as the third of three', 'after a signal', 'after a timer', 'in a scope', 'in two scopes', 'after a scope', 'in a group', 'in a group in a scope',
        'in a race', 'in a race in a scope', 'awaited later', 'awaited later in a scope', 'awaited after its scope', 'beside a condition', 'in a child', 'in a child in a scope',
        'in a started child', 'in a child of a child'];
    /** The worker says no place, so the activity ends by itself first. */
    public const RUNS_ON = ['in a shield', 'in a shield in a scope', 'in a scope in a shield'];

    public static function run(WorkflowContext $context, string $id, string $form, string $policy): string
    {
        $options = ['cancellation_policy' => $policy, 'heartbeat_timeout' => 30, 'start_to_close_timeout' => 60];
        $busy = static fn (): mixed => $context->activity('export', [$id], $options);
        $deferred = static fn (): mixed => $context->deferActivity('export', [$id], $options);
        $scope = static fn (callable $steps): mixed => $context->cancellationScope(static fn (CancellationScope $scope): mixed => $steps());
        $shield = static fn (callable $steps): mixed => $context->cancellationShield($steps);
        $race = static fn (): mixed => $context->select(['ready' => $context->deferCondition(static fn (): bool => true, 'ready'), 'export' => $deferred()])->handles['export'];
        $child = static fn (string $of): array => [$id, $of, $policy];
        $timer = static fn (): mixed => $context->deferTimer(300);
        try {
            match ($form) {
                'after a timer' => [$context->sleep(1), $busy()],
                'alone' => $busy(),
                'as the second of three' => [$context->activity('quick'), $busy(), $context->activity('quick')],
                'as the third of three' => [$context->activity('quick'), $context->activity('quick'), $busy()],
                'after a signal' => [$context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go'), $busy()],
                'in a scope' => $scope($busy),
                'in two scopes' => $scope(static fn (): mixed => $scope($busy)),
                'after a scope' => [$scope(static fn (): mixed => $context->activity('quick')), $busy()],
                'in a group' => $context->all([$deferred(), $timer()]),
                'in a group in a scope' => $scope(static fn (): mixed => $context->all([$deferred(), $timer()])),
                'in a race' => $context->select(['export' => $deferred(), 'timer' => $timer()]),
                'in a race in a scope' => $scope(static fn (): mixed => $context->select(['export' => $deferred(), 'timer' => $timer()])),
                'awaited later' => $race()->await(),
                'awaited later in a scope' => $scope(static fn (): mixed => $race()->await()),
                'awaited after its scope' => $scope($race)->await(),
                'beside a condition' => $context->all([$deferred(), $context->deferCondition(static fn (): bool => false, 'never')]),
                'in a child' => $context->childWorkflow('busy', $child('alone'), ['cancellation_policy' => $policy]),
                'in a child in a scope' => $scope(static fn (): mixed => $context->childWorkflow('busy', $child('in a scope'), ['cancellation_policy' => $policy])),
                'in a started child' => $context->startChildWorkflow('busy', $child('after a timer'), ['cancellation_policy' => $policy])->await(),
                'in a child of a child' => $context->childWorkflow('busy', $child('in a child'), ['cancellation_policy' => $policy]),
                'in a shield' => [$shield($busy), $context->sleep(300)],
                'in a shield in a scope' => $scope(static fn (): array => [$shield($busy), $context->sleep(300)]),
                'in a scope in a shield' => [$shield(static fn (): mixed => $scope($busy)), $context->sleep(300)],
            };
        } catch (WorkflowCancelled $cancelled) {
            $shield(static fn (): mixed => $context->activity('undo', [$id]));
            throw $cancelled;
        }

        return 'done';
    }
}
