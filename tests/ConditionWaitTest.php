<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A condition wait opens once and ends once. The worker looks at every open condition in every workflow task, and names
 * the ones that are true. The Server ends a wait whose time limit has passed.
 */
final class ConditionWaitTest extends TestCase
{
    public function testAConditionStaysOpenUntilItIsTrue(): void
    {
        $workflow = self::votes(2);
        [$open] = $this->replay($workflow, [])->commands;
        self::assertSame('open_condition_wait', $open['type']);
        self::assertSame('votes', $open['condition_key']);
        self::assertSame(120, $open['timeout_seconds']);

        $history = [self::opened(1, $open), self::signal('vote')];
        self::assertSame([], $this->replay($workflow, $history)->commands);
        self::assertSame([], $this->replay($workflow, $history)->commands, 'a second worker sees the same');

        $history[] = self::signal('vote');
        $commands = $this->replay($workflow, $history)->commands;
        self::assertSame(['type' => 'resolve_condition_wait', 'sequence' => 1], $commands[0]);
        self::assertTrue(self::completed($commands));

        $history[] = self::event('ConditionWaitSatisfied', self::opened(1, $open)['payload']);
        $commands = $this->replay($workflow, $history)->commands;
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertTrue(self::completed($commands));
    }

    public function testAnUpdateMakesAConditionTrue(): void
    {
        $workflow = static fn (WorkflowContext $context): bool => $context->waitCondition(
            static fn (): bool => ($context->updates('approve')[0][0] ?? false) === true, 'approval');
        $history = [self::opened(1, $this->replay($workflow, [])->commands[0]), self::event('UpdateApplied', [
            'sequence' => 1, 'update_id' => 'u1', 'update_name' => 'approve', 'arguments' => (new AvroPayloadCodec())->envelope([true])])];

        self::assertSame(['resolve_condition_wait', 'complete_workflow'], array_column($this->replay($workflow, $history)->commands, 'type'));
    }

    public function testAConditionThatIsAlreadyTrueIsRecordedAndTheWorkflowGoesOn(): void
    {
        $workflow = static fn (WorkflowContext $context): array => [
            $context->waitCondition(static fn (): bool => true, 'ready', 60), $context->activity('next')];
        $commands = $this->replay($workflow, [])->commands;

        self::assertSame(['open_condition_wait', 'resolve_condition_wait', 'schedule_activity'], array_column($commands, 'type'));
        self::assertSame(1, $commands[1]['sequence']);
    }

    /** With a time limit of 0 the Server ends the wait at once, unless the condition is already true. */
    public function testATimeLimitOfZeroIsAnOrdinaryLimit(): void
    {
        $workflow = static fn (bool $true): Closure => static fn (WorkflowContext $context): bool =>
            $context->waitCondition(static fn (): bool => $true, 'now', 0);

        self::assertSame(['open_condition_wait'], array_column($this->replay($workflow(false), [])->commands, 'type'));
        self::assertTrue(self::completed($this->replay($workflow(true), [])->commands));

        $open = self::opened(1, $this->replay($workflow(false), [])->commands[0]);
        $timer = [...$open['payload'], 'timer_id' => 't', 'timer_kind' => 'condition_timeout'];
        self::assertFalse(self::completed($this->replay($workflow(false), [$open, self::event('TimerScheduled', $timer),
            self::event('TimerFired', $timer)])->commands));
    }

    public function testOneSignalEndsEveryConditionItMakesTrue(): void
    {
        $approved = static fn (WorkflowContext $context): Closure => static fn (): bool => $context->signals('approve') !== [];
        $workflow = static fn (WorkflowContext $context): array => $context->all([
            $context->deferCondition($approved($context), null, 3600),
            $context->deferCondition(static fn (): bool => $context->signals('pay') !== [], null, 900),
            $context->deferCondition($approved($context), null, 900),
        ]);
        $history = [];
        foreach ($this->replay($workflow, [])->commands as $offset => $command) {
            $history[] = self::opened($offset + 1, $command);
        }
        $history[] = self::signal('approve');
        self::assertSame([['type' => 'resolve_condition_wait', 'sequence' => 1], ['type' => 'resolve_condition_wait', 'sequence' => 3]],
            $this->replay($workflow, $history)->commands);

        $history[] = self::signal('pay');
        self::assertSame([true, true, true], self::completed($this->replay($workflow, $history)->commands));
    }

    /** @return iterable<string, array{list<array<string, mixed>>, ?int, int}> */
    public static function reopenedWaits(): iterable
    {
        yield 'opened once' => [[], null, 1];
        yield 'opened again after a signal' => [[2], null, 2];
        yield 'opened again after two signals' => [[2, 3], null, 3];
        yield 'the limit passed' => [[2], 2, 2];
    }

    /**
     * Up to Server 3.76, a signal that left a condition false ended the wait, and the worker opened it again under the
     * same occurrence. It is one wait, it ends where it opened last, and the next step follows there.
     *
     * @param list<int> $again
     */
    #[DataProvider('reopenedWaits')]
    public function testAWaitThatAnEarlierServerOpenedAgainIsStillOneWait(array $again, ?int $limit, int $last): void
    {
        $workflow = static fn (WorkflowContext $context): array => [
            $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go', 300), $context->activity('next')];
        $open = ['condition_wait_occurrence_id' => 'php:condition-wait:0', ...$this->replay($workflow, [])->commands[0]];
        $history = [self::opened(1, $open)];
        foreach ($again as $sequence) {
            $history[] = self::signal('other');
            $history[] = self::event('ConditionWaitSatisfied', self::opened($sequence - 1, $open)['payload']);
            $history[] = self::opened($sequence, $open);
        }
        if ($limit !== null) {
            $timer = [...self::opened($limit, $open)['payload'], 'timer_id' => 't', 'timer_kind' => 'condition_timeout'];
            $history = [...$history, self::event('TimerScheduled', $timer), self::event('TimerFired', $timer)];
            self::assertSame(['schedule_activity'], array_column($this->replay($workflow, $history)->commands, 'type'));

            return;
        }
        self::assertSame([], $this->replay($workflow, $history)->commands);

        $commands = $this->replay($workflow, [...$history, self::signal('go')])->commands;
        self::assertSame(['resolve_condition_wait', 'schedule_activity'], array_column($commands, 'type'));
        self::assertSame($last, $commands[0]['sequence']);
    }

    private static function votes(int $wanted): Closure
    {
        return static fn (WorkflowContext $context): bool => $context->waitCondition(
            static fn (): bool => count($context->signals('vote')) >= $wanted, 'votes', 120);
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(Closure $workflow, array $history): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue');
    }

    /** @param array<string, mixed> $command
     *  @return array<string, mixed>
     */
    private static function opened(int $sequence, array $command): array
    {
        return self::event('ConditionWaitOpened', [...array_diff_key($command, ['type' => true]),
            'sequence' => $sequence, 'condition_wait_id' => 'wait-'.$sequence]);
    }

    /** @return array<string, mixed> */
    private static function signal(string $name): array
    {
        return self::event('SignalReceived', ['signal_name' => $name, 'arguments' => (new AvroPayloadCodec())->envelope([])]);
    }

    /** @param array<string, mixed> $payload
     *  @return array<string, mixed>
     */
    private static function event(string $type, array $payload): array
    {
        return ['event_type' => $type, 'recorded_at' => '2026-12-23T10:00:00Z', 'payload' => $payload];
    }

    /** @param list<array<string, mixed>> $commands */
    private static function completed(array $commands): mixed
    {
        $last = $commands[array_key_last($commands)] ?? null;
        self::assertSame('complete_workflow', $last['type'] ?? null);

        return (new AvroPayloadCodec())->decodeEnvelope($last['result']);
    }
}
