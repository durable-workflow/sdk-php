<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * Workflow code sees a signal and an update from the place in history where the Server applied it. A read shows the
 * same ones each time the workflow is replayed.
 */
final class AppliedMessagesTest extends TestCase
{
    private AvroPayloadCodec $codec;

    protected function setUp(): void
    {
        $this->codec = new AvroPayloadCodec();
    }

    public function testAReadBeforeAStepShowsOnlyWhatWasAppliedBeforeIt(): void
    {
        $history = [
            ...$this->signal('first'),
            ...$this->update('one'),
            ...$this->activity(1, 'work-1-1'),
            ...$this->signal('second'),
            ...$this->update('two'),
        ];

        // The first read shows what it showed when the activity was scheduled. The second read is new.
        $result = $this->replay(self::decision(), $history);
        self::assertSame(['schedule_activity'], array_column($result->commands, 'type'));
        self::assertSame('work-2-2', $result->commands[0]['activity_type']);

        // A signal that is applied later changes neither of them.
        $result = $this->replay(self::decision(), [...$history, ...$this->activity(2, 'work-2-2'), ...$this->signal('third')]);
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame([[['first'], ['second'], ['third']], [['one'], ['two']]], $this->codec->decodeEnvelope($result->commands[0]['result']));
    }

    public function testAMessageThatArrivedButIsNotAppliedStaysHidden(): void
    {
        $history = [$this->received('early'), $this->accepted('early'), ...$this->signal('applied'), ...$this->update('applied'),
            ['event_type' => 'SignalRejected', 'payload' => ['signal_id' => 'signal-early', 'signal_name' => 'approve']]];

        self::assertSame([[['applied']], [['applied']]], $this->returned(self::reading(), $history));
    }

    public function testMessagesAreShownInTheOrderInWhichTheyWereApplied(): void
    {
        $history = [$this->received('a'), $this->received('b'), $this->accepted('a'), $this->accepted('b'),
            $this->applied('b'), $this->updateApplied('b'), $this->applied('a'), $this->updateApplied('a')];

        self::assertSame([[['b'], ['a']], [['b'], ['a']]], $this->returned(self::reading(), $history));
    }

    public function testAnOpenConditionSeesEverythingThatIsApplied(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], key: 'approved', timeout: 300);

            return $context->signals('approve');
        };
        $open = ['event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 1, 'condition_wait_id' => 'wait-1',
            'condition_key' => 'approved', 'timeout_seconds' => 300]];

        self::assertSame([], $this->replay($workflow, [$open, $this->received('go')])->commands);

        $result = $this->replay($workflow, [$open, ...$this->signal('go')]);
        self::assertSame(['resolve_condition_wait', 'complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame([['go']], $this->codec->decodeEnvelope($result->commands[1]['result']));
    }

    /** Until Server 3.78.0: what 3.76.0 and PHP SDK 3.69 recorded. */
    public function testAHistoryFromTheReleaseBeforeShowsItsMessages(): void
    {
        $byItsWait = $this->received('by-its-wait');
        $bySequence = $this->received('by-sequence');
        $bySequence['payload']['workflow_sequence'] = 1;
        $accepted = $this->accepted('accepted');
        $accepted['payload']['ordering_state'] = 'ready';
        $history = [
            ['event_type' => 'VersionMarkerRecorded', 'payload' => ['sequence' => 1, 'version' => 1, 'min_supported' => -1,
                'max_supported' => 1, 'change_id' => 'durable-workflow.sdk-php.signals-applied-only']],
            $bySequence,
            $accepted,
            $byItsWait,
            ['event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => 2, 'condition_wait_id' => 'wait-1', 'condition_key' => 'ready']],
            ['event_type' => 'ConditionWaitSatisfied', 'payload' => ['sequence' => 2, 'condition_wait_id' => 'wait-1',
                'condition_key' => 'ready', 'workflow_signal_id' => 'signal-by-its-wait']],
            $this->updateApplied('accepted'),
        ];
        $workflow = static function (WorkflowContext $context): array {
            $before = [$context->signals('approve'), $context->updates('change')];
            $context->waitCondition(static fn (): bool => count($context->signals('approve')) === 2, key: 'ready');

            return [$before, [$context->signals('approve'), $context->updates('change')]];
        };

        self::assertSame([
            [[['by-sequence']], [['accepted']]],
            [[['by-sequence'], ['by-its-wait']], [['accepted']]],
        ], $this->returned($workflow, $history));
    }

    /**
     * Until Server 3.78.0: 3.76.0 recorded the application when the task ended, so behind the scope that the workflow
     * opened after it had seen the signal. Server 3.77.0 records it when it hands out the task, without the value.
     */
    public function testASignalThatTheReleaseBeforeRecordedBehindAScopeIsSeenBeforeIt(): void
    {
        $workflow = static function (WorkflowContext $context): array {
            $context->activity('book');
            $before = count($context->signals('approve'));
            $context->cancellationScope(static fn (): mixed => $context->activity('charge'));

            return [$before, count($context->signals('approve'))];
        };
        $applied = $this->applied('early');
        foreach ([[true, [1, 1]], [false, [0, 1]]] as [$earlier, $expected]) {
            if ($earlier) {
                $applied['payload']['value'] = $this->codec->envelope(['early']);
            } else {
                unset($applied['payload']['value']);
            }
            $charge = $this->activity(3, 'charge');
            $charge[0]['payload']['cancellation_scope_id'] = $charge[1]['payload']['cancellation_scope_id'] = 'scope-1';
            $history = [['event_type' => 'WorkflowStarted', 'payload' => ['workflow_run_id' => 'run-1']],
                $this->received('early'), ...$this->activity(1, 'book'),
                ['event_type' => 'CancellationScopeOpened', 'payload' => ['schema' => 'durable-workflow.cancellation-scope/v1',
                    'workflow_run_id' => 'run-1', 'sequence' => 2, 'scope_id' => 'scope-1', 'parent_scope_id' => 'root', 'shield_parent' => false]],
                ['event_type' => 'MessageCursorAdvanced', 'payload' => ['previous_position' => 0, 'new_position' => 1]],
                $applied, ...$charge];
            foreach ($history as $index => $event) {
                $history[$index] = ['id' => "event-{$index}", 'sequence' => $index + 1, 'namespace' => 'tenant'] + $event;
            }

            self::assertSame($expected, $this->returned($workflow, $history));
        }
    }

    /** Decoding every message again at each read made a long run too slow to come back after a restart. */
    public function testEachMessageIsDecodedOnce(): void
    {
        $history = [];
        for ($number = 1; $number <= 20; ++$number) {
            array_push($history, ...$this->signal("signal {$number}"), ...$this->update("update {$number}"), ...$this->activity($number, "work-{$number}"));
        }
        $codec = $this->observedCodec(static fn (array $arguments): array => $arguments);
        $workflow = static function (WorkflowContext $context): array {
            for ($number = 1; $number <= 20; ++$number) {
                self::assertCount($number, $context->signals('approve'));
                self::assertCount($number, $context->signals('approve', ActivityResultKind::Text));
                self::assertSame(["update {$number}"], $context->updates('change')[$number - 1]);
                $context->activity("work-{$number}");
            }

            return $context->signals('approve')[19];
        };

        $result = (new Replayer($codec))->replay($workflow, $history, [], 'php-workers', ['workflow_id' => 'workflow-1', 'run_id' => 'run-1']);
        self::assertSame(['signal 20'], $this->codec->decodeEnvelope($result->commands[0]['result']));
        self::assertSame([1], array_values(array_unique($codec->decoded)));
        self::assertCount(40, $codec->decoded);
    }

    public function testAWorkflowMayChangeWhatItReads(): void
    {
        $change = static function (WorkflowContext $context): array {
            foreach (['signals' => 'approve', 'updates' => 'change'] as $read => $name) {
                $first = $context->{$read}($name);
                $first[0][0]['list'][] = 'added';
                foreach ($first as &$arguments) {
                    $arguments = 'replaced';
                }
                unset($arguments);
                if (isset($context->{$read}($name)[0][0]['object'])) {
                    $context->{$read}($name)[0][0]['object']->state = 'changed';
                }
            }
            $second = [$context->signals('approve')[0][0], $context->updates('change')[0][0]];

            return array_map(static fn (array $value): array => [$value['list'], isset($value['object']) ? $value['object']->state : null], $second);
        };
        $history = [...$this->signal('one'), ...$this->update('one')];

        $arrays = $this->observedCodec(static fn (array $arguments): array => [['list' => $arguments]]);
        $objects = $this->observedCodec(static fn (array $arguments): array => [['list' => $arguments, 'object' => (object) ['state' => 'original']]]);
        foreach ([[$arrays, null], [$objects, 'original']] as [$codec, $state]) {
            $result = (new Replayer($codec))->replay($change, $history, [], 'php-workers', ['workflow_id' => 'workflow-1', 'run_id' => 'run-1']);
            self::assertSame([[['one'], $state], [['one'], $state]], $this->codec->decodeEnvelope($result->commands[0]['result']));
        }
    }

    /** The first message that a worker can't read stops the task, also if an earlier read got the ones before it. */
    public function testAMessageThatCannotBeReadStopsTheReadThatMeetsIt(): void
    {
        $broken = $this->received('broken');
        $broken['payload']['arguments'] = ['codec' => 'avro', 'blob' => 'broken'];
        $broken['sequence'] = 5;
        $reads = [];
        $workflow = static function (WorkflowContext $context) use (&$reads): void {
            $reads[] = $context->signals('approve');
            $context->activity('work');
            try {
                $context->signals('approve');
            } catch (\Throwable) {
                $reads[] = 'stopped';
            }
        };

        try {
            $this->replay($workflow, [...$this->signal('good'), ...$this->activity(1, 'work'), $broken, $this->applied('broken')]);
            self::fail('The task went on.');
        } catch (HistoryPayloadTypeMismatch $mismatch) {
            self::assertSame(5, $mismatch->sequence);
        }
        self::assertSame([[['good']], 'stopped'], $reads);
    }

    /** @param \Closure(list<mixed>): list<mixed> $arguments what the codec makes of a message's arguments */
    private function observedCodec(\Closure $arguments): PayloadCodec
    {
        return new class($this->codec, $arguments) implements PayloadCodec {
            /** @var array<string, int> how often each message was decoded */
            public array $decoded = [];

            public function __construct(private readonly PayloadCodec $codec, private readonly \Closure $arguments)
            {
            }

            public function name(): string
            {
                return $this->codec->name();
            }

            public function encode(mixed $value): string
            {
                return $this->codec->encode($value);
            }

            public function decode(string $blob): mixed
            {
                return $this->codec->decode($blob);
            }

            public function envelope(mixed $value): array
            {
                return $this->codec->envelope($value);
            }

            public function decodeEnvelope(array|string|null $envelope): mixed
            {
                $value = $this->codec->decodeEnvelope($envelope);
                if (!is_array($value)) {
                    return $value;
                }
                $this->decoded[$envelope['blob']] = ($this->decoded[$envelope['blob']] ?? 0) + 1;

                return ($this->arguments)($value);
            }
        };
    }

    private static function decision(): \Closure
    {
        return static function (WorkflowContext $context): array {
            for ($step = 1; $step <= 2; ++$step) {
                $context->activity('work-'.count($context->signals('approve')).'-'.count($context->updates('change')));
            }

            return [$context->signals('approve'), $context->updates('change')];
        };
    }

    private static function reading(): \Closure
    {
        return static fn (WorkflowContext $context): array => [$context->signals('approve'), $context->updates('change')];
    }

    /** @return list<array<string, mixed>> */
    private function activity(int $sequence, string $type): array
    {
        return [
            ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => $sequence, 'activity_type' => $type]],
            ['event_type' => 'ActivityCompleted', 'payload' => ['sequence' => $sequence, 'activity_type' => $type,
                'result' => $this->codec->envelope('done')]],
        ];
    }

    /** @return list<array<string, mixed>> */
    private function signal(string $value): array
    {
        return [$this->received($value), $this->applied($value)];
    }

    /** @return list<array<string, mixed>> */
    private function update(string $value): array
    {
        return [$this->accepted($value), $this->updateApplied($value)];
    }

    /** @return array<string, mixed> */
    private function received(string $value): array
    {
        return ['event_type' => 'SignalReceived', 'payload' => ['signal_id' => "signal-{$value}", 'signal_name' => 'approve',
            'arguments' => $this->codec->envelope([$value])]];
    }

    /** @return array<string, mixed> */
    private function applied(string $value): array
    {
        return ['event_type' => 'SignalApplied', 'payload' => ['signal_id' => "signal-{$value}", 'signal_name' => 'approve']];
    }

    /** @return array<string, mixed> */
    private function accepted(string $value): array
    {
        return ['event_type' => 'UpdateAccepted', 'payload' => ['update_id' => "update-{$value}", 'update_name' => 'change',
            'arguments' => $this->codec->envelope([$value])]];
    }

    /** @return array<string, mixed> */
    private function updateApplied(string $value): array
    {
        return ['event_type' => 'UpdateApplied'] + $this->accepted($value);
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(\Closure $workflow, array $history): ReplayResult
    {
        return (new Replayer($this->codec))->replay($workflow, $history, [], 'php-workers',
            ['workflow_id' => 'workflow-1', 'run_id' => 'run-1']);
    }

    /** @param list<array<string, mixed>> $history */
    private function returned(\Closure $workflow, array $history): mixed
    {
        $result = $this->replay($workflow, $history);
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));

        return $this->codec->decodeEnvelope($result->commands[0]['result']);
    }
}
