<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Attribute\Signal;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Exception\DurableWorkflowException;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;

/** A workflow cancels a scope and awaits something in it: https://github.com/durable-workflow/sdk-php/issues/940 */
final class CancelledScopeAwaitWorkflow
{
    /** What is open when the scope is cancelled. */
    public const OPEN = ['activity', 'timer', 'condition', 'child', 'child group', 'abandoned activity', 'abandoned child', 'child that ends later'];

    /** What has ended by then, and what the workflow gets. */
    public const ENDED = ['done activity' => 'got done', 'failed activity' => 'ActivityFailed: broken', 'done child' => 'got done',
        'failed child' => 'ChildWorkflowFailed: broken', 'done child group' => 'got ["done","done"]'];

    /** Where the workflow awaits it. */
    public const PLACES = ['at once', 'after the cancellation', 'outside', 'outside, after the cancellation'];

    #[Workflow('awaits')]
    public function run(WorkflowContext $context, string $step, string $place): string
    {
        $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');
        $id = '';
        $await = static fn (): mixed => null;
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $step, $place, &$id, &$await): void {
                $id = $scope->id;
                $await = self::started($context, $step);
                $scope->cancel('stop');
                if (str_contains($place, 'after')) {
                    try {
                        $context->sleep(600);
                    } catch (WorkflowCancelled) {
                        $cleaned = $context->cancellationShield(static fn (): array => [$context->activity('work', ['cleanup']), $context->sleep(1), $context->childWorkflow('sleeper', [0])]);
                        if ($cleaned !== ['done', null, 'done']) {
                            throw new \LogicException('The cleanup gave '.json_encode($cleaned));
                        }
                    }
                }
                if (!str_starts_with($place, 'outside')) {
                    $await = self::seen($await, $id);
                }
            });
        } catch (WorkflowCancelled $cancelled) {
            return 'left with '.$cancelled->getMessage();
        }
        if ($place === 'outside, after the cancellation') {
            $step === 'child that ends later' ? $context->sleep(9) : $context->activity('work', ['between']);
        }
        $seen = is_string($await) ? $await : self::seen($await, $id);
        $context->activity('work', ['after']);

        return $seen;
    }

    #[Signal('go')]
    public function go(): void
    {
    }

    public static function register(Worker $worker): void
    {
        $worker->register(self::class);
        $worker->registerWorkflow('sleeper', static function (WorkflowContext $context, int $seconds): string {
            $seconds === 0 || $context->sleep(abs($seconds));

            return $seconds < 0 ? throw new \RuntimeException('broken') : 'done';
        });
        $worker->registerActivity('work', static fn (ActivityContext $context, string $name): string => $name === 'broken' ? throw new \RuntimeException('broken') : 'done');
    }

    /** @return \Closure(): mixed how to await the step */
    private static function started(WorkflowContext $context, string $step): \Closure
    {
        $activity = static fn (string $name, array $options = []): mixed => $context->deferActivity('work', [$name], $options);
        $idle = ['queue' => 'nobody'];
        $children = static fn (int $seconds): \Closure => static fn (): array => $context->all([$context->deferChildWorkflow('sleeper', [$seconds]), $context->deferChildWorkflow('sleeper', [$seconds])]);
        // A step can only stay open like that as the member of a race that doesn't win. A child can also be started.
        $race = static fn (mixed $member, mixed $winner = null): \Closure
            => $context->select(['member' => $member, 'winner' => $winner ?? $context->deferTimer(1)])->handles['member']->await(...);
        $child = static fn (string $type, array $arguments = [], string $policy = 'try_cancel'): \Closure
            => $context->startChildWorkflow($type, $arguments, ['cancellation_policy' => $policy])->await(...);

        $await = match ($step) {
            'activity' => $race($activity('idle', $idle)),
            'abandoned activity' => $race($activity('idle', $idle + ['cancellation_policy' => 'abandon', 'schedule_to_close_timeout' => 600])),
            'timer' => $race($context->deferTimer(600), $activity('winner')),
            'condition' => $race($context->deferCondition(static fn (): bool => false, 'never')),
            'child group' => $race($children(600)),
            'child' => $child('sleeper', [600]),
            'abandoned child' => $child('sleeper', [600], 'abandon'),
            'child that ends later' => $child('sleeper', [6], 'abandon'),
            'done activity' => $race($activity('done')),
            'failed activity' => $race($context->deferActivity('work', ['broken'], ['retry_policy' => ['max_attempts' => 1]])),
            'done child group' => $race($children(0)),
            'done child' => $child('sleeper', [0]),
            'failed child' => $child('sleeper', [-1]),
            'true condition' => static fn (): bool => $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'again'),
            'false condition' => static fn (): bool => $context->waitCondition(static fn (): bool => false, 'never'),
            default => throw new \LogicException($step),
        };
        if (isset(self::ENDED[$step])) {
            $context->sleep(3);
        }

        return $await;
    }

    private static function seen(\Closure $await, string $scope): string
    {
        try {
            $value = $await();

            return 'got '.(is_string($value) ? $value : json_encode($value, JSON_THROW_ON_ERROR));
        } catch (WorkflowCancelled $cancelled) {
            return 'cancelled'.($cancelled->context?->scopeId === $scope ? ': '.$cancelled->context->reason : ' without the scope');
        } catch (DurableWorkflowException $error) {
            return (new \ReflectionClass($error))->getShortName().': '.$error->getMessage();
        }
    }
}
