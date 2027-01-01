<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DateTimeImmutable;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Assert;

/** Reads the time after each kind of step, in a cancellation scope and in the cleanup after a cancellation. */
final class ReplayClockWorkflow
{
    private const CLEANUP = ['ConditionWaitSatisfied', 'TimerFired', 'ActivityCompleted', 'ChildRunCompleted', 'ActivityCompleted', 'ConditionWaitSatisfied', 'SelectionResolved'];

    /** For each form: the events that give the times, in this order. null: the time stays. */
    public const FORMS = [
        'steps' => [null, 'ActivityCompleted', 'ActivityCompleted', null, null, null, null, null, 'ActivityCompleted', 'SelectionResolved', null, 'ActivityCompleted',
            null, 'TimerFired', 'ChildRunCompleted'],
        'redriven' => [null, 'ActivityCompleted', 'TimerFired', null, 'ActivityCompleted'],
        'steps in a scope' => [null, 'ActivityCompleted', 'TimerFired', 'ChildRunCompleted', 'ActivityCompleted', 'ConditionWaitSatisfied', null],
        'a cancelled child that ends later' => ['CancellationScopeDelivered', 'ConditionWaitSatisfied', 'TimerFired'],
        'a cancelled child that it awaits after the scope' => [null, 'ConditionWaitSatisfied', 'TimerFired'],
        'cleanup in a cancelled scope' => ['CancellationScopeDelivered', ...self::CLEANUP],
        'cleanup in a cancelled run' => ['CooperativeCancellationDelivered', ...self::CLEANUP],
    ];

    public static function register(Worker $worker): void
    {
        $worker->registerWorkflow('replay clock', self::run(...));
        $worker->registerWorkflow('replay clock child', static function (WorkflowContext $context, int $seconds): void {
            try {
                $context->sleep($seconds);
            } finally {
                $context->cancellationShield(static fn () => $context->sleep(3));
            }
        });
        $worker->registerActivity('work', static fn (ActivityContext $context, mixed $times = null): mixed => $times);
        $worker->registerActivity('sends heartbeats', static function (ActivityContext $context): void {
            for ($i = 0; $i < 15; ++$i) {
                usleep(100_000);
                $context->heartbeat();
            }
        });
        $worker->registerActivity('fails at first', static fn (ActivityContext $context): string => $context->attemptNumber === 1
            ? throw new \RuntimeException('Not yet.') : 'done');
        $worker->registerActivity('fails in the first run', static function (ActivityContext $context): void {
            $place = sys_get_temp_dir()."/{$context->workflowId}";
            if (!is_file($place)) {
                touch($place);
                throw new \RuntimeException('Not in this run.');
            }
            unlink($place);
        });
        $worker->registerUpdate('replay clock', 'note', static fn (QueryContext $context): string => 'noted');
    }

    /** @var list<string> what the last replay read */
    public static array $times = [];

    public static function run(WorkflowContext $context, string $form): void
    {
        self::$times = [];
        $read = static function () use ($context): void {
            self::$times[] = $context->replayNow()->format('Y-m-d\TH:i:s.uP');
        };
        match ($form) {
            'steps' => self::steps($context, $read),
            'redriven' => self::redriven($context, $read),
            'steps in a scope' => $context->cancellationScope(static function (CancellationScope $scope) use ($context, $read): void {
                $read();
                $context->activity('work');
                $read();
                $context->sleep(1);
                $read();
                $context->childWorkflow('replay clock child', [0]);
                $read();
                $context->all([$context->deferActivity('work'), $context->deferTimer(0)]);
                $read();
                $context->waitCondition(static fn (): bool => true, 'true');
                $read();
                $scope->cancel('enough');
                $read();
            }),
            'a cancelled child that ends later' => self::cancelledChild($context, $read, true),
            'a cancelled child that it awaits after the scope' => self::cancelledChild($context, $read, false),
            'cleanup in a cancelled scope' => self::ended(static fn () => $context->cancellationScope(static function (CancellationScope $scope) use ($context, $read): void {
                $scope->cancel('enough');
                self::cleanup($context, $read);
            })),
            'cleanup in a cancelled run' => self::cleanup($context, $read),
        };
        // Every replay compares the times with the recorded ones.
        $context->cancellationShield(static fn () => $context->activity('work', [self::$times]));
    }

    /** @param \Closure(): void $read */
    private static function steps(WorkflowContext $context, \Closure $read): void
    {
        $read();
        $context->activity('sends heartbeats');
        $read();
        $context->activity('fails at first', [], ['retry_policy' => ['max_attempts' => 2]]);
        $read();
        $context->sideEffect(static fn (): int => 1);
        $read();
        $context->getVersion('change', 1, 1);
        $read();
        $context->upsertMemo(['key' => 'value']);
        $read();
        $child = $context->startChildWorkflow('replay clock child', [0]);
        $read();
        $context->localActivity('work');
        $read();
        $context->activity('sends heartbeats'); // The test sends an update meanwhile.
        $read();
        $race = $context->select(['work' => $context->deferActivity('work'), 'timer' => $context->deferTimer(60)]);
        $read();
        $race->handles['timer']->cancel();
        $read();
        $context->all([$context->deferActivity('work')], 'settle');
        $read();
        $context->all([static function () use ($context, $read): void {
            $read();
            $context->sleep(1);
        }]);
        $read();
        $child->await();
        $read();
    }

    /** @param \Closure(): void $read */
    private static function redriven(WorkflowContext $context, \Closure $read): void
    {
        $read();
        $context->activity('work');
        $read();
        $context->sleep(1);
        $read();
        $context->sideEffect(static fn (): int => 1);
        $read();
        $context->activity('fails in the first run', [], ['retry_policy' => ['max_attempts' => 1]]);
        $read();
    }

    /** @param \Closure(): void $read */
    private static function cleanup(WorkflowContext $context, \Closure $read): void
    {
        try {
            $context->sleep(60);
        } catch (WorkflowCancelled) {
            $read();
            $context->cancellationShield(static function () use ($context, $read): void {
                $context->waitCondition(static fn (): bool => true, 'at-once');
                $read();
                $context->sleep(1);
                $read();
                $context->activity('work');
                $read();
                $context->childWorkflow('replay clock child', [0]);
                $read();
                $context->all([$context->deferTimer(0), $context->deferActivity('work')]);
                $read();
                $context->waitCondition(static fn (): bool => true, 'true');
                $read();
                $context->select(['work' => $context->deferActivity('work'), 'timer' => $context->deferTimer(60)]);
                $read();
            });
        }
    }

    /** @param \Closure(): void $read */
    private static function cancelledChild(WorkflowContext $context, \Closure $read, bool $awaitInTheScope): void
    {
        $child = null;
        self::ended(static fn () => $context->cancellationScope(static function (CancellationScope $scope) use ($context, $awaitInTheScope, &$child): void {
            $child = $context->startChildWorkflow('replay clock child', [60]);
            $scope->cancel('enough');
            if ($awaitInTheScope) {
                $child->await();
            }
        }));
        self::ended(static fn () => $child?->await());
        $read();
        // The Server records the start of the task for it, which was before the cancellation was delivered.
        $context->waitCondition(static fn (): bool => true, 'true');
        $read();
        $context->sleep(6);
        $read();
    }

    private static function ended(\Closure $steps): void
    {
        try {
            $steps();
        } catch (WorkflowCancelled) {
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param list<string> $times what the workflow gave its last activity
     */
    public static function check(string $form, array $history, array $times): void
    {
        Assert::assertCount(count(self::FORMS[$form]), $times, $form);
        $ends = [];
        foreach ($history as $event) {
            $payload = $event['payload'];
            if (($payload['execution_mode'] ?? null) !== 'local') {
                $ends[$event['type']][] = new DateTimeImmutable($payload['reused_recorded_at'] ?? $payload['resolved_at'] ?? $event['recorded_at']);
            }
        }
        $last = new DateTimeImmutable(self::start($history));
        foreach (self::FORMS[$form] as $i => $type) {
            $end = $type === null ? $last : array_shift($ends[$type]);
            if ($type === 'SelectionResolved') {
                array_shift($ends['ActivityCompleted']); // The activity that won.
            }
            $last = max($last, $end);
            Assert::assertEquals($last, new DateTimeImmutable($times[$i]), "{$form}: time {$i}, {$type}");
        }
    }

    /** @param list<array<string, mixed>> $history */
    public static function start(array $history): string
    {
        return $history[1]['payload']['replayed_started_at'] ?? $history[0]['payload']['command']['applied_at'];
    }
}
