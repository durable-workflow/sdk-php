<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DateTimeImmutable;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Assert;

/** A step takes part in a race of one second. The workflow awaits it after that and reads the time (sdk-php#1024). */
final class AwaitClockWorkflow
{
    /** For each form: the event that ends the step, and whether that is before the await(). */
    public const FORMS = [
        'activity' => ['ActivityCompleted', false],
        'activity, ended before' => ['ActivityCompleted', true],
        'failing activity' => ['ActivityFailed', false],
        'failing activity, ended before' => ['ActivityFailed', true],
        'child' => ['ChildRunCompleted', false],
        'child, ended before' => ['ChildRunCompleted', true],
        'group' => ['ChildRunCompleted', false],
        'group, ended before' => ['ChildRunCompleted', true],
        'condition' => ['ConditionWaitSatisfied', false],
        'condition that won' => ['ConditionWaitSatisfied', true],
    ];

    public static function register(Worker $worker): void
    {
        $worker->registerWorkflow('await clock', self::run(...));
        $worker->declareSignal('await clock', 'go', static function (): void {});
        $worker->registerWorkflow('await clock child', static function (WorkflowContext $context): string {
            $context->sleep(2);

            return 'done';
        });
        $worker->registerActivity('work', static function (ActivityContext $context, bool $fails): string {
            sleep(2);

            return $fails ? throw new \RuntimeException('It failed.') : 'done';
        });
    }

    /** @return array{string, string} the time before the await() and after it */
    public static function run(WorkflowContext $context, string $form): array
    {
        [$kind] = explode(',', $form);
        $race = $context->select([
            'step' => match ($kind) {
                'activity', 'failing activity' => $context->deferActivity('work', [$kind !== 'activity'], ['retry_policy' => ['max_attempts' => 1]]),
                'child' => $context->deferChildWorkflow('await clock child'),
                'group' => static fn (): array => $context->all([$context->deferChildWorkflow('await clock child'), $context->deferChildWorkflow('await clock child')]),
                default => $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'),
            },
            'timer' => $context->deferTimer($form === 'condition that won' ? 60 : 1),
        ]);
        if (str_ends_with($form, 'ended before')) {
            $context->sleep(4);
        }
        $before = $context->replayNow();
        try {
            $race->handles['step']->await();
        } catch (ActivityFailed) {
        }

        return [$before->format('Y-m-d\TH:i:s.uP'), $context->replayNow()->format('Y-m-d\TH:i:s.uP')];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array{string, string} $times
     */
    public static function check(string $form, array $history, array $times): void
    {
        [$type, $endedBefore] = self::FORMS[$form];
        $ends = array_filter($history, static fn (array $event): bool => ($event['event_type'] ?? $event['type']) === $type);
        $end = end($ends);
        Assert::assertIsArray($end, $form);
        $end = new DateTimeImmutable($end['payload']['resolved_at'] ?? $end['recorded_at']);
        [$before, $after] = array_map(static fn (string $time): DateTimeImmutable => new DateTimeImmutable($time), $times);

        if ($endedBefore) {
            Assert::assertGreaterThanOrEqual($end, $before, "{$form}: the step ended before the await().");
            Assert::assertEquals($before, $after, "{$form}: the time stays.");
        } else {
            Assert::assertGreaterThan($before, $end, "{$form}: the step ended after the await() began.");
            Assert::assertEquals($end, $after, "{$form}: the time is the end of the step.");
        }
    }
}
