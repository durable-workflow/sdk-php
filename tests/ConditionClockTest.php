<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * replayNow() after a condition wait. A satisfied wait resumes the workflow at the time its workflow task began, which
 * the Server records as resolved_at. A time limit that ended resumes it at the time its timer fired. A race resumes it
 * when the Server records the winner.
 */
final class ConditionClockTest extends TestCase
{
    private const FORMAT = 'Y-m-d\TH:i:s.uP';
    private const OPENED = '2026-12-23T10:00:00.250000+00:00';
    private const BEGAN = '2026-12-23T10:00:01.500000+00:00';
    private const FIRED = '2026-12-23T10:00:05.123456+00:00';
    private const RECORDED = '2026-12-23T10:00:05.750000+00:00';

    private static bool $holds = false;

    /** @return iterable<string, array{string, bool}> */
    public static function shapes(): iterable
    {
        foreach (['alone', 'all', 'select'] as $shape) {
            yield "{$shape}, with a time limit" => [$shape, true];
            yield "{$shape}, without one" => [$shape, false];
        }
    }

    #[DataProvider('shapes')]
    public function testASatisfiedWaitResumesWhenItsTaskBegan(string $shape, bool $limited): void
    {
        $handler = self::handler($shape, $limited);
        $history = $this->opened($handler, $shape);
        $live = $this->replay($handler, $history, true);
        self::assertSame(['type' => 'resolve_condition_wait', 'sequence' => 1], $live->commands[0]);
        if ($shape !== 'select') {
            self::assertSame([true, self::BEGAN], self::completed($live));
        }

        $history[] = self::event('ConditionWaitSatisfied', self::RECORDED, [...self::condition($history), 'resolved_at' => self::BEGAN]);
        $history = [...$history, ...self::decided($history, $shape, 'ConditionWaitSatisfied')];
        self::assertSame([true, $shape === 'select' ? self::RECORDED : self::BEGAN], self::completed($this->replay($handler, $history, true)));
    }

    #[TestWith(['alone'])]
    #[TestWith(['all'])]
    #[TestWith(['select'])]
    public function testATimeLimitResumesWhenItsTimerFired(string $shape): void
    {
        $handler = self::handler($shape, true);
        $history = $this->opened($handler, $shape);
        $condition = self::condition($history);
        $timer = [...$condition, 'timer_id' => 'limit', 'timer_kind' => 'condition_timeout', 'delay_seconds' => 5];
        $history[] = self::event('TimerScheduled', self::OPENED, $timer);
        $history[] = self::event('TimerFired', self::FIRED, $timer);
        $history = [...$history, ...self::decided($history, $shape, 'TimerFired')];

        self::assertSame([false, $shape === 'select' ? self::RECORDED : self::FIRED], self::completed($this->replay($handler, $history, false)));
    }

    /** A condition that is already true ends in the task that reaches it, so the code after it runs at that task's time. */
    public function testAConditionThatIsAlreadyTrueResumesInTheSameTask(): void
    {
        $result = $this->replay(self::handler('alone', false), [], true);

        self::assertSame([true, self::BEGAN], self::completed($result));
    }

    /** Up to 3.69, the time was in condition_wait_resolution_clock. A run without it kept its earlier time. */
    public function testAWaitFromAnEarlierReleaseKeepsItsTime(): void
    {
        $handler = self::handler('alone', false);
        $history = $this->opened($handler, 'alone');
        $satisfied = self::condition($history);

        self::assertSame([true, null], self::completed($this->replay($handler, [...$history, self::event('ConditionWaitSatisfied', self::RECORDED, $satisfied)], true)));
        $satisfied['condition_wait_resolution_clock'] = ['schema' => 'durable-workflow.condition-wait-resolution-clock/v1', 'resolved_at' => self::BEGAN];
        self::assertSame([true, self::BEGAN], self::completed($this->replay($handler, [...$history, self::event('ConditionWaitSatisfied', self::RECORDED, $satisfied)], true)));
    }

    /** all() resumes when its last member ended. */
    public function testAGroupResumesWithItsLastMember(): void
    {
        $handler = self::handler('all', false, true);
        $history = $this->opened($handler, 'all');
        $timer = $history[1]['payload'];
        $satisfied = self::event('ConditionWaitSatisfied', self::RECORDED, [...self::condition($history), 'resolved_at' => self::BEGAN]);
        $fired = self::event('TimerFired', self::FIRED, $timer);

        self::assertSame([true, self::FIRED], self::completed($this->replay($handler, [...$history, $satisfied, $fired], true)));
    }

    public function testThePredicateCannotReadTheClock(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $unavailable = false;
            $context->waitCondition(static function () use ($context, &$unavailable): bool {
                try {
                    $context->replayNow();
                } catch (ReplayClockUnavailable) {
                    $unavailable = true;
                }

                return true;
            });

            return [$unavailable];
        }, [], true);

        self::assertSame([true], self::completed($result));
    }

    private static function handler(string $shape, bool $limited, bool $withTimer = false): Closure
    {
        return static function (WorkflowContext $context) use ($shape, $limited, $withTimer): array {
            $condition = static fn () => $context->deferCondition(static fn (): bool => self::$holds, 'ready', $limited ? 5 : null);
            $value = match ($shape) {
                'alone' => $context->waitCondition(static fn (): bool => self::$holds, 'ready', $limited ? 5 : null),
                'all' => $context->all($withTimer ? [$condition(), $context->deferTimer(5)] : [$condition()])[0],
                default => $context->select(['ready' => $condition(), 'timer' => $context->deferTimer(60)])->value,
            };
            try {
                return [$value, $context->replayNow()->format(self::FORMAT)];
            } catch (ReplayClockUnavailable) {
                return [$value, null];
            }
        };
    }

    /** @return list<array<string, mixed>> the history once every member is open */
    private function opened(Closure $handler, string $shape): array
    {
        $history = [];
        foreach ($this->replay($handler, [], false)->commands as $offset => $command) {
            $payload = [...array_diff_key($command, ['type' => true]), 'sequence' => $offset + 1];
            $history[] = $command['type'] === 'open_condition_wait'
                ? self::event('ConditionWaitOpened', self::OPENED, [...$payload, 'condition_wait_id' => 'wait'])
                : self::event('TimerScheduled', self::OPENED, [...$payload, 'timer_id' => 'timer']);
        }

        return $history;
    }

    /** @param list<array<string, mixed>> $history
     *  @return array<string, mixed>
     */
    private static function condition(array $history): array
    {
        return $history[0]['payload'];
    }

    /** @param list<array<string, mixed>> $history
     *  @return list<array<string, mixed>>
     */
    private static function decided(array $history, string $shape, string $by): array
    {
        if ($shape !== 'select') {
            return [];
        }

        return [self::event('SelectionResolved', self::RECORDED, ['sequence' => 1, 'selection_group_id' => 'select-calls:1:2',
            'selection_group_base_sequence' => 1, 'selection_group_size' => 2, 'member_key' => 'ready', 'member_index' => 0,
            'member_base_sequence' => 1, 'member_size' => 1, 'operation_kind' => 'condition', 'operation_identity' => 'wait',
            'resolution_event_id' => $history[array_key_last($history)]['id'], 'resolution_event_type' => $by, 'outcome' => 'completed'])];
    }

    /** @param array<string, mixed> $payload
     *  @return array<string, mixed>
     */
    private static function event(string $type, string $at, array $payload): array
    {
        return ['id' => $type.$payload['sequence'], 'event_type' => $type, 'recorded_at' => $at, 'payload' => $payload];
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(Closure $handler, array $history, bool $holds): ReplayResult
    {
        self::$holds = $holds;

        return (new Replayer(new AvroPayloadCodec()))->replay($handler, $history, [], 'queue',
            ['workflow_id' => 'clock', 'workflow_type' => 'clock', 'run_id' => 'run-1', 'started_at' => self::BEGAN]);
    }

    private static function completed(ReplayResult $result): mixed
    {
        $last = $result->commands[array_key_last($result->commands)] ?? null;
        self::assertSame('complete_workflow', $last['type'] ?? null);

        return (new AvroPayloadCodec())->decodeEnvelope($last['result']);
    }
}
