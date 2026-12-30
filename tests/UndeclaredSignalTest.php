<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\UndeclaredSignal;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

/** The Server refuses a signal that the worker of the run's start didn't declare, so a workflow could wait for it forever (durable-workflow/.github#986). */
final class UndeclaredSignalTest extends TestCase
{
    /** @return iterable<string, array{Closure(WorkflowContext): mixed}> */
    public static function forms(): iterable
    {
        $go = static fn (WorkflowContext $context): Closure => static fn (): bool => $context->signals('go') !== [];
        yield 'a wait' => [static fn (WorkflowContext $context): bool => $context->waitCondition($go($context))];
        yield 'a wait with a time limit' => [static fn (WorkflowContext $context): bool => $context->waitCondition($go($context), timeout: 60)];
        yield 'a wait for one of two signals' => [static fn (WorkflowContext $context): bool => $context->waitCondition(
            static fn (): bool => $context->signals('declared') !== [] || $context->signals('go') !== [],
        )];
        yield 'a race' => [static fn (WorkflowContext $context): mixed => $context->select([$context->deferCondition($go($context)), $context->deferTimer(60)])->key];
        yield 'a group' => [static fn (WorkflowContext $context): mixed => $context->all([$context->deferActivity('step'), $context->deferCondition($go($context))])];
        yield 'a group with a local activity' => [static fn (WorkflowContext $context): mixed => $context->all([
            static fn (): mixed => $context->localActivity('step'), $context->deferCondition($go($context)),
        ])];
        yield 'a shield' => [static fn (WorkflowContext $context): mixed => $context->cancellationShield(static fn (): bool => $context->waitCondition($go($context)))];
        yield 'a wait whose error is caught' => [static function (WorkflowContext $context) use ($go): mixed {
            try {
                return $context->waitCondition($go($context));
            } catch (Throwable) {
                return $context->activity('undo');
            }
        }];
        yield 'a condition that catches every error' => [static fn (WorkflowContext $context): bool => $context->waitCondition(static function () use ($context): bool {
            try {
                return $context->signals('go') !== [];
            } catch (Throwable) {
                return true;
            }
        })];
        yield 'a read before a step' => [static function (WorkflowContext $context): mixed {
            return $context->signals('go') === [] ? $context->localActivity('step') : null;
        }];
        yield 'a read before the end' => [static fn (WorkflowContext $context): int => count($context->signals('go'))];
        yield 'a read before an error' => [static fn (WorkflowContext $context): mixed => $context->signals('go') === [] ? throw new RuntimeException('none') : null];
    }

    /** @param Closure(WorkflowContext): mixed $workflow */
    #[DataProvider('forms')]
    public function testTheTaskFailsAndNoStepIsSent(Closure $workflow): void
    {
        try {
            self::replay($workflow, declared: ['declared' => true]);
            self::fail('The signal was not refused.');
        } catch (UndeclaredSignal $refusal) {
            self::assertSame('undeclared_signal', $refusal->reason);
            self::assertStringContainsString('The workflow "orders" reads the signal "go"', $refusal->getMessage());
            self::assertStringContainsString("#[Signal('go')]", $refusal->getMessage());
        }
    }

    /** @param Closure(WorkflowContext): mixed $workflow */
    #[DataProvider('forms')]
    public function testADeclaredSignalIsNotRefused(Closure $workflow): void
    {
        try {
            $result = self::replay($workflow, declared: ['declared' => true, 'go' => true], local: static fn (): array => ['outcome' => 'completed', 'result' => null, 'attempts' => []]);
            self::assertFalse($result->recordFirst);
        } catch (RuntimeException $error) {
            self::assertSame('none', $error->getMessage()); // The workflow's own.
        }
    }

    public function testAReplayTestHasNoWorkerAndRefusesNothing(): void
    {
        self::assertSame(['open_condition_wait'], self::types(self::replay(self::waits(...), declared: null)));
    }

    public function testARecordedWaitGoesOn(): void
    {
        $wait = self::replay(self::waits(...), declared: null)->commands[0];
        $opened = ['event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 1, 'condition_wait_id' => 'condition:1', 'condition_key' => 'go',
            'condition_definition_fingerprint' => $wait['condition_definition_fingerprint']]];
        self::assertSame([], self::replay(self::waits(...), [$opened], [])->commands);

        $signal = ['event_type' => 'SignalReceived', 'payload' => ['signal_name' => 'go', 'value' => (new AvroPayloadCodec())->envelope(['now'])]];
        self::assertSame(['resolve_condition_wait', 'complete_workflow'], self::types(self::replay(self::waits(...), [$opened, $signal], [])));
    }

    public function testAWaitInARecordedGroupGoesOn(): void
    {
        $workflow = static fn (WorkflowContext $context): mixed => $context->all([
            $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'go'),
            $context->deferCondition(static fn (): bool => $context->signals('go') !== [], 'also'),
        ]);
        $history = [];
        foreach (self::replay($workflow, declared: null)->commands as $index => $command) {
            $history[] = ['event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => $index + 1, 'condition_wait_id' => 'condition:'.($index + 1)]
                + array_diff_key($command, ['type' => true])];
        }
        self::assertSame([], self::replay($workflow, $history, [])->commands);
    }

    public function testACancelledRunGetsItsCancellationAtTheWait(): void
    {
        $history = [['event_type' => 'CooperativeCancellationRequested', 'recorded_at' => '2099-01-01T00:00:00Z', 'payload' => [
            'workflow_run_id' => 'run', 'workflow_command_id' => 'request', 'reason' => 'enough',
            'cleanup_timeout_seconds' => 120, 'cleanup_deadline_at' => '2099-01-01T00:02:00Z',
        ]]];
        $delivery = self::replay(self::waits(...), $history, [])->cancellationDelivery;
        self::assertSame('condition', $delivery?->callKind);

        $history[] = ['event_type' => 'CooperativeCancellationDelivered', 'recorded_at' => '2099-01-01T00:00:01Z', 'payload' => [
            'workflow_run_id' => 'run', 'workflow_command_id' => 'request', 'sequence' => 1, 'sequence_span' => 1, 'call_kind' => 'condition',
        ]];
        $workflow = static function (WorkflowContext $context): mixed {
            try {
                return self::waits($context);
            } catch (WorkflowCancelled) {
                return $context->activity('cleanup');
            }
        };
        self::assertSame(['schedule_activity'], self::types(self::replay($workflow, $history, [])));
    }

    /** @return iterable<string, array{Closure(WorkflowContext): mixed}> */
    public static function ends(): iterable
    {
        yield 'a wait' => [self::waits(...)];
        yield 'a read before the end' => [static fn (WorkflowContext $context): int => count($context->signals('go'))];
        yield 'a read before an error' => [static fn (WorkflowContext $context): mixed => $context->signals('go') === [] ? throw new RuntimeException('none') : null];
    }

    /**
     * Each new try of the task would run it again.
     *
     * @param Closure(WorkflowContext): mixed $next
     */
    #[DataProvider('ends')]
    public function testALocalActivityBeforeTheSignalIsRecordedFirst(Closure $next): void
    {
        $replayer = new Replayer(new AvroPayloadCodec());
        try {
            $replayer->replay(static function (WorkflowContext $context) use ($next): mixed {
                $context->localActivity('charge');

                return $next($context);
            }, [], [], 'orders', ['workflow_type' => 'orders', 'run_id' => 'run'],
                static fn (): array => ['outcome' => 'completed', 'result' => null, 'attempts' => []], declaredSignals: []);
            self::fail('The signal was not refused.');
        } catch (UndeclaredSignal) {
            $result = $replayer->takeUnrecorded();
        }
        self::assertNotNull($result);
        self::assertSame(['record_local_activity'], self::types($result));
        self::assertSame(2, $result->nextSequence);
        self::assertNull($replayer->takeUnrecorded());
    }

    private static function waits(WorkflowContext $context): bool
    {
        $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');

        return $context->signals('go') !== [];
    }

    /** @return list<mixed> */
    private static function types(ReplayResult $result): array
    {
        return array_column($result->commands, 'type');
    }

    /**
     * @param Closure(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     * @param array<string, bool>|null $declared
     */
    private static function replay(Closure $workflow, array $history = [], ?array $declared = null, ?Closure $local = null): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'orders', ['workflow_type' => 'orders', 'run_id' => 'run'],
            $local ?? static fn (): mixed => self::fail('No local activity may run.'), declaredSignals: $declared);
    }
}
