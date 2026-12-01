<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Worker\ConditionWaitDefinition;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The scalar condition-wait replay clock contract (.github#215).
 *
 * The Server writes ConditionWaitSatisfied, and an ordered-input timeout, when
 * the task that resumes the workflow completes. Code after the wait runs before
 * that time exists, so a satisfied wait keeps the value read before it. A
 * non-ordered timeout reads its condition-timeout TimerFired, which the Server
 * records before the resuming task. Each case runs the first execution, whose
 * echo activity persists what it read, and then replays the completed history.
 */
final class ConditionBusinessReplayClockTest extends TestCase
{
    private const FORMAT = 'Y-m-d\TH:i:s.uP';
    private const STARTED = '2026-11-06T03:59:59.250000Z';
    private const ENTRY = '2026-11-06T03:59:59.250000+00:00';
    private const ANCHOR = '2026-11-06T04:00:00.250000+00:00';
    private const OPENED = '2026-11-06T04:00:00.300000+00:00';
    private const SIGNALLED = '2026-11-06T04:00:01.500000+00:00';
    private const RESOLVED = '2026-11-06T04:00:01.750000+00:00';
    private const FIRED = '2026-11-06T04:00:05.123456+00:00';

    private ?WorkflowContext $current = null;

    /** Rule S: the live first execution and the recorded ConditionWaitSatisfied both keep the prior value. */
    #[DataProvider('priors')]
    public function testASatisfiedWaitKeepsThePriorValueOnFirstRunAndReplay(?string $anchor, bool $carrier, ?string $prior): void
    {
        $predicate = $this->signalled();
        $wait = self::waitSequence($anchor);
        $open = $this->history($anchor, [...self::wait($predicate, $wait, 'wait', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, $wait, 'wait', 5, 'php:condition-wait:0'), self::signal()]);
        $resolved = [...$open, self::timerEnd('TimerCancelled', $predicate, $wait, 'wait', 5, 'php:condition-wait:0', self::RESOLVED),
            self::terminal('ConditionWaitSatisfied', $predicate, $wait, 'wait', 5, 'php:condition-wait:0', self::RESOLVED)];

        $expected = [true, $prior, $prior];
        $handler = $this->workflow($predicate, $anchor, 5);
        self::assertSame($expected, $this->firstRun($handler, $open, $carrier));
        self::assertSame($expected, $this->firstRun($handler, $resolved, $carrier));
        self::assertSame($expected, $this->completed($handler, $resolved, $wait + 1, $expected, $carrier));
    }

    /** Rule S: an immediately true predicate opens no wait and keeps the prior value. */
    #[DataProvider('priors')]
    public function testAnImmediatelyTruePredicateKeepsThePriorValue(?string $anchor, bool $carrier, ?string $prior): void
    {
        $predicate = static fn (): bool => true;
        $expected = [true, $prior, $prior];
        $handler = $this->workflow($predicate, $anchor, 5);
        $history = $this->history($anchor, []);

        self::assertSame($expected, $this->firstRun($handler, $history, $carrier));
        self::assertSame($expected, $this->completed($handler, $history, self::waitSequence($anchor), $expected, $carrier));
    }

    public static function priors(): array
    {
        return [
            'entry carrier' => [null, true, self::ENTRY],
            'activity time' => ['activity', true, self::ANCHOR],
            'timer time' => ['timer', false, self::ANCHOR],
            'unavailable' => [null, false, null],
        ];
    }

    /** The predicate runs outside workflow code and never reads business time. */
    public function testAPredicateCallbackCannotReadTheClock(): void
    {
        $observed = $this->replay(static function (WorkflowContext $context): array {
            $predicateUnavailable = false;
            $result = $context->waitCondition(static function () use ($context, &$predicateUnavailable): bool {
                try { $context->replayNow(); } catch (ReplayClockUnavailable) { $predicateUnavailable = true; }

                return true;
            });

            return [$result, $predicateUnavailable, $context->replayNow()->format(self::FORMAT)];
        }, $this->history(null, []), true);

        self::assertSame([true, true, self::ENTRY], $observed);
    }

    /** Rule K: an authored zero timeout resolves without history and keeps the prior value. */
    public function testAZeroTimeoutKeepsThePriorValue(): void
    {
        $handler = $this->workflow(static fn (): bool => false, 'activity', 0);
        $expected = [false, self::ANCHOR, self::ANCHOR];

        self::assertSame($expected, $this->firstRun($handler, $this->history('activity', []), true));
    }

    /** Rule T: Native records only TimerFired, before the resuming task. Core adds an equal ConditionWaitTimedOut. */
    #[DataProvider('timeouts')]
    public function testANonOrderedTimeoutReadsItsConditionTimeoutTimer(bool $core, ?string $anchor, bool $carrier): void
    {
        $predicate = static fn (): bool => false;
        $wait = self::waitSequence($anchor);
        $history = $this->history($anchor, [...self::wait($predicate, $wait, 'wait', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, $wait, 'wait', 5, 'php:condition-wait:0'),
            self::timerEnd('TimerFired', $predicate, $wait, 'wait', 5, 'php:condition-wait:0', self::FIRED)]);
        if ($core) {
            $history[] = self::terminal('ConditionWaitTimedOut', $predicate, $wait, 'wait', 5, 'php:condition-wait:0', self::FIRED);
        }
        $expected = [false, $anchor === null ? ($carrier ? self::ENTRY : null) : self::ANCHOR, self::FIRED];
        $handler = $this->workflow($predicate, $anchor, 5);

        self::assertSame($expected, $this->firstRun($handler, $history, $carrier));
        self::assertSame($expected, $this->completed($handler, $history, $wait + 1, $expected, $carrier));
    }

    public static function timeouts(): array
    {
        return [
            'native fired-only after entry' => [false, null, true],
            'native fired-only after activity' => [false, 'activity', true],
            'native fired-only without a prior value' => [false, null, false],
            'core equal instants after timer' => [true, 'timer', false],
            'core equal instants after entry' => [true, null, true],
        ];
    }

    /** Rule K: a Core ConditionWaitTimedOut at another instant does not advance the clock. */
    public function testACoreTimeoutAtAnotherInstantKeepsThePriorValue(): void
    {
        $predicate = static fn (): bool => false;
        $history = $this->history('activity', [...self::wait($predicate, 2, 'wait', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, 2, 'wait', 5, 'php:condition-wait:0'),
            self::timerEnd('TimerFired', $predicate, 2, 'wait', 5, 'php:condition-wait:0', self::FIRED),
            self::terminal('ConditionWaitTimedOut', $predicate, 2, 'wait', 5, 'php:condition-wait:0', '2026-11-06T04:00:05.123457+00:00')]);
        $expected = [false, self::ANCHOR, self::ANCHOR];
        $handler = $this->workflow($predicate, 'activity', 5);

        self::assertSame($expected, $this->firstRun($handler, $history, true));
        self::assertSame($expected, $this->completed($handler, $history, 3, $expected, true));
    }

    /** Rule K: the SDK writes an ordered-input timeout at task completion, so it keeps the prior value. */
    public function testAnOrderedInputTimeoutKeepsThePriorValue(): void
    {
        $predicate = static fn (): bool => false;
        $ordered = ['condition_wait_input_order' => 'durable_receipt_order'];
        $opened = self::wait($predicate, 2, 'wait', 5, 'php:condition-wait:0', $ordered);
        $timer = self::timerScheduled($predicate, 2, 'wait', 5, 'php:condition-wait:0', $ordered);
        $history = $this->history('activity', [...$opened, ...$timer,
            self::timerEnd('TimerFired', $predicate, 2, 'wait', 5, 'php:condition-wait:0', self::FIRED, $ordered)]);
        $expected = [false, self::ANCHOR, self::ANCHOR];
        $handler = $this->workflow($predicate, 'activity', 5, ordered: true);

        $first = $this->execute($handler, $history, true, ['condition_wait_pending_input_sequence' => null]);
        self::assertSame(['type' => 'resolve_condition_wait', 'condition_wait_id' => 'wait', 'satisfied' => false],
            array_intersect_key($first->commands[0], array_flip(['type', 'condition_wait_id', 'satisfied'])));
        self::assertSame($expected, self::echoed($first));

        $fired = count($history);
        $history[] = self::terminal('ConditionWaitTimedOut', $predicate, 2, 'wait', 5, 'php:condition-wait:0', '2026-11-06T04:00:05.900000+00:00',
            [...$ordered, 'timer_fired_sequence' => $fired]);
        foreach ($history as $position => &$event) { $event['sequence'] = $position + 1; }
        unset($event);
        self::assertSame($expected, $this->firstRun($handler, $history, true));
        self::assertSame($expected, $this->completed($handler, $history, 3, $expected, true));
    }

    /** Rule S: an ordered-input wait the SDK resolves as satisfied keeps the prior value. */
    public function testAnOrderedInputSatisfiedWaitKeepsThePriorValue(): void
    {
        $predicate = $this->signalled();
        $ordered = ['condition_wait_input_order' => 'durable_receipt_order'];
        $history = $this->history('activity', [...self::wait($predicate, 2, 'wait', 5, 'php:condition-wait:0', $ordered),
            ...self::timerScheduled($predicate, 2, 'wait', 5, 'php:condition-wait:0', $ordered),
            ['event_type' => 'SignalReceived', 'recorded_at' => self::SIGNALLED, 'workflow_command_id' => 'approve-command',
                'payload' => ['signal_name' => 'approve', 'workflow_command_id' => 'approve-command',
                    'arguments' => (new AvroPayloadCodec())->envelope([])]],
            ['event_type' => 'SignalApplied', 'recorded_at' => self::SIGNALLED, 'workflow_command_id' => 'approve-command',
                'payload' => ['signal_name' => 'approve', 'workflow_command_id' => 'approve-command']]]);
        $expected = [true, self::ANCHOR, self::ANCHOR];
        $handler = $this->workflow($predicate, 'activity', 5);

        $first = $this->execute($handler, $history, true, ['condition_wait_pending_input_sequence' => null]);
        self::assertSame(['resolve_condition_wait', true], [$first->commands[0]['type'], $first->commands[0]['satisfied']]);
        self::assertSame($expected, self::echoed($first));

        $history[] = self::terminal('ConditionWaitSatisfied', $predicate, 2, 'wait', 5, 'php:condition-wait:0', self::RESOLVED,
            [...$ordered, 'input_receipt_sequence' => $first->commands[0]['input_receipt_sequence']]);
        foreach ($history as $position => &$event) { $event['sequence'] = $position + 1; }
        unset($event);
        self::assertSame($expected, $this->completed($handler, $history, 3, $expected, true));
    }

    /** Rule T: a reopen chain that times out reads the terminal physical wait's TimerFired. */
    public function testAReopenChainEndingInTimeoutReadsTheTerminalTimer(): void
    {
        $predicate = $this->signalled('go');
        $history = $this->history('activity', [
            ...self::wait($predicate, 2, 'wait-1', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, 2, 'wait-1', 5, 'php:condition-wait:0', timer: 'timer-1'),
            self::signal('noise'),
            self::terminal('ConditionWaitSatisfied', $predicate, 2, 'wait-1', 5, 'php:condition-wait:0', self::SIGNALLED, ['timer_id' => 'timer-1']),
            self::timerEnd('TimerCancelled', $predicate, 2, 'wait-1', 5, 'php:condition-wait:0', self::SIGNALLED, timer: 'timer-1'),
            ...self::wait($predicate, 3, 'wait-2', 3, 'php:condition-wait:0', time: self::RESOLVED),
            ...self::timerScheduled($predicate, 3, 'wait-2', 3, 'php:condition-wait:0', timer: 'timer-2', time: self::RESOLVED),
            self::timerEnd('TimerFired', $predicate, 3, 'wait-2', 3, 'php:condition-wait:0', self::FIRED, timer: 'timer-2'),
        ]);
        $expected = [false, self::ANCHOR, self::FIRED];
        $handler = $this->workflow($predicate, 'activity', 5);

        self::assertSame($expected, $this->firstRun($handler, $history, true));
        self::assertSame($expected, $this->completed($handler, $history, 4, $expected, true));
    }

    /** Rule S: a reopen chain that ends satisfied keeps the prior value. */
    public function testAReopenChainEndingSatisfiedKeepsThePriorValue(): void
    {
        $predicate = $this->signalled('go');
        $history = $this->history('activity', [
            ...self::wait($predicate, 2, 'wait-1', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, 2, 'wait-1', 5, 'php:condition-wait:0', timer: 'timer-1'),
            self::signal('noise'),
            self::terminal('ConditionWaitSatisfied', $predicate, 2, 'wait-1', 5, 'php:condition-wait:0', self::SIGNALLED, ['timer_id' => 'timer-1']),
            self::timerEnd('TimerCancelled', $predicate, 2, 'wait-1', 5, 'php:condition-wait:0', self::SIGNALLED, timer: 'timer-1'),
            ...self::wait($predicate, 3, 'wait-2', 3, 'php:condition-wait:0', time: self::RESOLVED),
            ...self::timerScheduled($predicate, 3, 'wait-2', 3, 'php:condition-wait:0', timer: 'timer-2', time: self::RESOLVED),
            self::signal('go'),
        ]);
        $expected = [true, self::ANCHOR, self::ANCHOR];
        $handler = $this->workflow($predicate, 'activity', 5);
        self::assertSame($expected, $this->firstRun($handler, $history, true));

        $history[] = self::timerEnd('TimerCancelled', $predicate, 3, 'wait-2', 3, 'php:condition-wait:0', self::FIRED, timer: 'timer-2');
        $history[] = self::terminal('ConditionWaitSatisfied', $predicate, 3, 'wait-2', 3, 'php:condition-wait:0', self::FIRED, ['timer_id' => 'timer-2']);
        foreach ($history as $position => &$event) { $event['sequence'] = $position + 1; }
        unset($event);
        self::assertSame($expected, $this->completed($handler, $history, 4, $expected, true));
    }

    public function testAConditionTimeoutCannotInheritPlainTimerRedriveAuthority(): void
    {
        $fixture = json_decode((string) file_get_contents(
            __DIR__.'/fixtures/replay-regressions/business-replay-clock-canonical-redrive.json',
        ), true, flags: JSON_THROW_ON_ERROR);
        $start = $fixture['history'][0];
        $predicate = static fn (): bool => true;
        $history = [...self::wait($predicate, 1, 'wait', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, 1, 'wait', 5, 'php:condition-wait:0'),
            self::timerEnd('TimerFired', $predicate, 1, 'wait', 5, 'php:condition-wait:0', self::FIRED),
            self::terminal('ConditionWaitTimedOut', $predicate, 1, 'wait', 5, 'php:condition-wait:0', self::FIRED)];
        foreach ($history as &$row) { $row['recorded_at'] = $start['recorded_at']; }
        unset($row);
        $history[2]['payload']['reused_from_run_id'] = $start['payload']['continued_from_run_id'];
        $history[2]['payload']['reused_recorded_at'] = $start['payload']['replayed_started_at'];
        array_unshift($history, $start);
        foreach ($history as $index => &$row) { $row['sequence'] = $index + 1; }
        unset($row);

        $this->expectException(ReplayClockUnavailable::class);
        $codec = new AvroPayloadCodec();
        $result = (new Replayer($codec))->replay(static function (WorkflowContext $context) use ($predicate): string {
            self::assertFalse($context->waitCondition($predicate, key: 'clock-condition', timeout: 5));

            return $context->replayNow()->format('c');
        }, $history, [], 'php-workers', $fixture['workflow_tasks'][0]);
        $codec->decodeEnvelope($result->commands[array_key_last($result->commands)]['result']);
    }

    /** Rule U: unproved timeout evidence drops even an available prior value. */
    #[DataProvider('unprovedTimeouts')]
    public function testUnprovedTimeoutEvidencePreservesTheResultAndRefusesTime(string $mutation): void
    {
        $predicate = static fn (): bool => false;
        $timeout = [...self::wait($predicate, 1, 'wait', 5, 'php:condition-wait:0'),
            ...self::timerScheduled($predicate, 1, 'wait', 5, 'php:condition-wait:0'),
            self::timerEnd('TimerFired', $predicate, 1, 'wait', 5, 'php:condition-wait:0', self::FIRED),
            self::terminal('ConditionWaitTimedOut', $predicate, 1, 'wait', 5, 'php:condition-wait:0', self::FIRED)];
        [$opened, $scheduled, $fired, $terminal] = [0, 1, 2, 3];
        switch ($mutation) {
            case 'missing-timer': $timeout = [$timeout[$opened], $timeout[$terminal]]; unset($timeout[1]['payload']['timer_id']); break;
            case 'missing-schedule': unset($timeout[$scheduled]); break;
            case 'missing-id': unset($timeout[$terminal]['payload']['condition_wait_id']); break;
            case 'foreign-id': $timeout[$terminal]['payload']['condition_wait_id'] = 'foreign'; break;
            case 'foreign-key': $timeout[$terminal]['payload']['condition_key'] = 'foreign'; break;
            case 'foreign-definition': $timeout[$terminal]['payload']['condition_definition_fingerprint'] = 'foreign'; break;
            case 'wrong-occurrence': $timeout[$terminal]['payload']['condition_wait_occurrence_id'] = 'other'; break;
            case 'duplicate-terminal': $timeout[] = $timeout[$terminal]; break;
            case 'conflicting-terminal': $timeout[] = [...$timeout[$terminal], 'event_type' => 'ConditionWaitSatisfied']; break;
            case 'coerced-duplicate':
                $duplicate = $timeout[$terminal]; $duplicate['payload']['sequence'] = '1'; $timeout[] = $duplicate; break;
            case 'unknown-row': $timeout[] = [...$timeout[$terminal], 'event_type' => 'ConditionWaitFuture']; break;
            case 'bad-terminal-time': $timeout[$terminal]['recorded_at'] = '2026-02-30T00:00:00Z'; break;
            case 'bad-fired-time': $timeout[$fired]['recorded_at'] = '2026-02-30T00:00:00Z'; break;
            case 'absent-fired-time': unset($timeout[$fired]['recorded_at']); break;
            case 'timer-foreign-resource': $timeout[$fired]['payload']['timer_id'] = 'foreign'; break;
            case 'timer-wrong-delay': $timeout[$scheduled]['payload']['delay_seconds'] = 4; break;
            case 'timer-foreign-definition': $timeout[$fired]['payload']['condition_definition_fingerprint'] = 'foreign'; break;
            case 'timer-duplicate-schedule': array_splice($timeout, 2, 0, [$timeout[$scheduled]]); break;
            case 'timer-duplicate-fire': $timeout[] = $timeout[$fired]; break;
            case 'timer-cancelled-too': $timeout[] = [...$timeout[$fired], 'event_type' => 'TimerCancelled']; break;
            case 'timer-reused': $timeout[$fired]['payload']['reused_recorded_at'] = self::FIRED; break;
            case 'fired-only-foreign-resource':
                unset($timeout[$terminal]); $timeout[$fired]['payload']['timer_id'] = 'foreign'; break;
        }
        $history = $this->history(null, array_values($timeout));

        $this->expectException(ReplayClockUnavailable::class);
        $this->replay(static function (WorkflowContext $context) use ($predicate): string {
            self::assertSame(self::ENTRY, $context->replayNow()->format(self::FORMAT));
            self::assertFalse($context->waitCondition($predicate, key: 'clock-condition', timeout: 5));

            return $context->replayNow()->format('c');
        }, $history, true);
    }

    public static function unprovedTimeouts(): array
    {
        return array_map(static fn (string $mutation): array => [$mutation], array_combine($cases = [
            'missing-timer', 'missing-schedule', 'missing-id', 'foreign-id', 'foreign-key', 'foreign-definition', 'wrong-occurrence',
            'duplicate-terminal', 'conflicting-terminal', 'coerced-duplicate', 'unknown-row', 'bad-terminal-time',
            'bad-fired-time', 'absent-fired-time', 'timer-foreign-resource', 'timer-wrong-delay', 'timer-foreign-definition',
            'timer-duplicate-schedule', 'timer-duplicate-fire', 'timer-cancelled-too', 'timer-reused', 'fired-only-foreign-resource',
        ], $cases));
    }

    /** Scope authority is not scalar: a scoped wait leaves the clock unavailable after the scope. */
    public function testAScopedConditionKeepsTheOrdinaryBoundaryRules(): void
    {
        $history = $this->history(null, [['event_type' => 'CancellationScopeOpened', 'payload' => [
            'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run',
            'sequence' => 1, 'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false,
        ]]]);
        foreach ($history as $position => &$event) { $event += ['id' => 'event-'.$position, 'namespace' => 'default']; }
        unset($event);
        $result = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): array {
            $before = $context->replayNow()->format(self::FORMAT);

            $context->cancellationScope(static fn (): bool => $context->waitCondition(static fn (): bool => true));
            try { $after = $context->replayNow()->format(self::FORMAT); } catch (ReplayClockUnavailable) { $after = null; }

            return [$before, $after];
        }, $history, [], 'php-workers', self::task(true), allowCancellationScopeAuthoring: true);

        self::assertSame([self::ENTRY, null], (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
    }

    private function signalled(string $name = 'approve'): Closure
    {
        $current = &$this->current;

        return static function () use (&$current, $name): bool { return $current->signals($name) !== []; };
    }

    private function workflow(Closure $predicate, ?string $anchor, int $timeout, bool $ordered = false): Closure
    {
        $current = &$this->current;

        return static function (WorkflowContext $context) use (&$current, $predicate, $anchor, $timeout): array {
            $current = $context;
            if ($anchor === 'activity') {
                $context->activity('anchor');
            } elseif ($anchor === 'timer') {
                $context->sleep(2);
            }
            $before = self::read($context);
            $result = $context->waitCondition($predicate, key: 'clock-condition', timeout: $timeout);
            $after = self::read($context);

            $reads = [$result, $before, $after];

            return [$context->activity('echo', $reads), $reads];
        };
    }

    private static function read(WorkflowContext $context): ?string
    {
        try {
            return $context->replayNow()->format(self::FORMAT);
        } catch (ReplayClockUnavailable) {
            return null;
        }
    }

    private static function waitSequence(?string $anchor): int
    {
        return $anchor === null ? 1 : 2;
    }

    /**
     * @param list<array<string, mixed>> $events
     * @return list<array<string, mixed>>
     */
    private function history(?string $anchor, array $events): array
    {
        $history = [['event_type' => 'WorkflowStarted', 'recorded_at' => '2026-11-06T03:59:59.500000+00:00',
            'payload' => ['workflow_instance_id' => 'workflow', 'workflow_run_id' => 'run']]];
        if ($anchor === 'activity') {
            $payload = ['sequence' => 1, 'activity_execution_id' => 'anchor-activity', 'activity_type' => 'anchor'];
            $history[] = ['event_type' => 'ActivityScheduled', 'recorded_at' => '2026-11-06T03:59:59.500000+00:00', 'payload' => $payload];
            $history[] = ['event_type' => 'ActivityCompleted', 'recorded_at' => self::ANCHOR,
                'payload' => [...$payload, 'result' => (new AvroPayloadCodec())->envelope('anchored')]];
        } elseif ($anchor === 'timer') {
            $payload = ['sequence' => 1, 'timer_id' => 'anchor-timer', 'delay_seconds' => 2];
            $history[] = ['event_type' => 'TimerScheduled', 'recorded_at' => '2026-11-06T03:59:58.250000+00:00', 'payload' => $payload];
            $history[] = ['event_type' => 'TimerFired', 'recorded_at' => self::ANCHOR, 'payload' => $payload];
        }
        $history = [...$history, ...$events];
        foreach ($history as $position => &$event) {
            $event['sequence'] = $position + 1;
        }
        unset($event);

        return $history;
    }

    /** @return array<string, mixed> */
    private static function body(Closure $predicate, int $sequence, string $waitId, int $timeout, string $occurrence): array
    {
        return ['sequence' => $sequence, 'condition_wait_id' => $waitId, 'condition_key' => 'clock-condition',
            'condition_definition_fingerprint' => ConditionWaitDefinition::fingerprint($predicate),
            'condition_wait_occurrence_id' => $occurrence, 'timeout_seconds' => $timeout];
    }

    /** @return list<array<string, mixed>> */
    private static function wait(Closure $predicate, int $sequence, string $waitId, int $timeout, string $occurrence,
        array $extra = [], string $time = self::OPENED): array
    {
        return [['event_type' => 'ConditionWaitOpened', 'recorded_at' => $time,
            'payload' => [...self::body($predicate, $sequence, $waitId, $timeout, $occurrence), ...$extra]]];
    }

    /** @return list<array<string, mixed>> */
    private static function timerScheduled(Closure $predicate, int $sequence, string $waitId, int $timeout, string $occurrence,
        array $extra = [], string $timer = 'timer', string $time = self::OPENED): array
    {
        return [['event_type' => 'TimerScheduled', 'recorded_at' => $time,
            'payload' => self::timerBody($predicate, $sequence, $waitId, $timeout, $occurrence, $timer, $extra)]];
    }

    /** @return array<string, mixed> */
    private static function timerEnd(string $type, Closure $predicate, int $sequence, string $waitId, int $timeout, string $occurrence,
        string $time, array $extra = [], string $timer = 'timer'): array
    {
        return ['event_type' => $type, 'recorded_at' => $time,
            'payload' => self::timerBody($predicate, $sequence, $waitId, $timeout, $occurrence, $timer, $extra)];
    }

    /** @return array<string, mixed> */
    private static function timerBody(Closure $predicate, int $sequence, string $waitId, int $timeout, string $occurrence,
        string $timer, array $extra): array
    {
        $body = self::body($predicate, $sequence, $waitId, $timeout, $occurrence);
        unset($body['timeout_seconds']);

        return [...$body, ...$extra, 'timer_id' => $timer, 'timer_kind' => 'condition_timeout', 'delay_seconds' => $timeout];
    }

    /** @return array<string, mixed> */
    private static function terminal(string $type, Closure $predicate, int $sequence, string $waitId, int $timeout, string $occurrence,
        string $time, array $extra = ['timer_id' => 'timer']): array
    {
        return ['event_type' => $type, 'recorded_at' => $time,
            'payload' => [...self::body($predicate, $sequence, $waitId, $timeout, $occurrence), ...$extra]];
    }

    /** @return array<string, mixed> */
    private static function signal(string $name = 'approve'): array
    {
        return ['event_type' => 'SignalReceived', 'recorded_at' => self::SIGNALLED,
            'payload' => ['signal_name' => $name, 'arguments' => (new AvroPayloadCodec())->envelope([])]];
    }

    /** @return array<string, mixed> */
    private static function task(bool $carrier): array
    {
        return ['workflow_id' => 'workflow', 'run_id' => 'run'] + ($carrier ? ['replay_clock' => [
            'schema' => 'durable-workflow.worker-replay-clock/v1', 'workflow_run_id' => 'run',
            'started_at' => self::STARTED, 'source' => 'run_started_at',
        ]] : []);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function execute(callable $handler, array $history, bool $carrier, array $task = []): \DurableWorkflow\Worker\ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($handler, $history, [], 'php-workers', self::task($carrier) + $task);
    }

    /** The first execution's echo activity input: what code after the wait read before any terminal existed. */
    private function firstRun(callable $handler, array $history, bool $carrier): array
    {
        return self::echoed($this->execute($handler, $history, $carrier));
    }

    private static function echoed(\DurableWorkflow\Worker\ReplayResult $result): array
    {
        $commands = array_values(array_filter($result->commands, static fn (array $command): bool => $command['type'] === 'schedule_activity'));
        self::assertCount(1, $commands);
        self::assertSame('echo', $commands[0]['activity_type']);

        return (new AvroPayloadCodec())->decodeEnvelope($commands[0]['arguments']);
    }

    /** Replay the completed history: its echo activity persisted the first execution's reads. */
    private function completed(callable $handler, array $history, int $sequence, array $firstRun, bool $carrier): array
    {
        $payload = ['sequence' => $sequence, 'activity_execution_id' => 'echo-activity', 'activity_type' => 'echo'];
        $history[] = ['event_type' => 'ActivityScheduled', 'recorded_at' => '2026-11-06T04:00:06Z', 'payload' => $payload];
        $history[] = ['event_type' => 'ActivityCompleted', 'recorded_at' => '2026-11-06T04:00:07Z',
            'payload' => [...$payload, 'result' => (new AvroPayloadCodec())->envelope($firstRun)]];
        foreach ($history as $position => &$event) {
            $event['sequence'] = $position + 1;
        }
        unset($event);
        $result = $this->execute($handler, $history, $carrier);
        $commands = array_column($result->commands, null, 'type');
        self::assertArrayHasKey('complete_workflow', $commands);
        [$echoed, $replayed] = (new AvroPayloadCodec())->decodeEnvelope($commands['complete_workflow']['result']);
        self::assertSame($firstRun, $echoed);

        return $replayed;
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(callable $handler, array $history, bool $carrier): mixed
    {
        $result = $this->execute($handler, $history, $carrier);

        return (new AvroPayloadCodec())->decodeEnvelope($result->commands[array_key_last($result->commands)]['result']);
    }
}
