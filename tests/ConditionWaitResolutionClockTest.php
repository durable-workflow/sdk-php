<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\ConditionWaitDefinition;
use DurableWorkflow\Worker\ConditionWaitResolutionClock;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowClaimDeferred;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The condition-wait resolution clock, v1 (server#1424, .github#525).
 *
 * A capable lease authors task_start_v1 on a root condition wait. When a
 * signal-resumed task finds the predicate true, the worker confirms the exact
 * physical wait, and the candidate bound to that wait becomes the portable
 * clock after it. Replay reads the same instant from ConditionWaitSatisfied.
 * Each case runs the first execution, whose echo activity persists what it
 * read, and then replays the completed history.
 */
final class ConditionWaitResolutionClockTest extends TestCase
{
    private const FORMAT = 'Y-m-d\TH:i:s.uP';
    private const STARTED = '2026-11-06T03:59:59.250000Z';
    private const ANCHOR = '2026-11-06T04:00:00.250000+00:00';
    private const OPENED = '2026-11-06T04:00:00.300000+00:00';
    private const SIGNALLED = '2026-11-06T04:00:01.500000+00:00';
    private const CANDIDATE = '2026-11-06T04:00:01.600000Z';
    private const CANDIDATE_READ = '2026-11-06T04:00:01.600000+00:00';
    private const RESOLVED = '2026-11-06T04:00:01.750000+00:00';
    private const MARKED = [ConditionWaitResolutionClock::POLICY_FIELD => ConditionWaitResolutionClock::POLICY];

    private ?WorkflowContext $current = null;

    public function testOnlyACanonicalV1ObjectIsAnInstant(): void
    {
        self::assertSame(self::CANDIDATE_READ, ConditionWaitResolutionClock::read(self::clock())?->format(self::FORMAT));
        foreach ([null, self::CANDIDATE, [], [self::clock()], ['resolved_at' => self::CANDIDATE],
            ['schema' => 'durable-workflow.condition-wait-resolution-clock/v2', 'resolved_at' => self::CANDIDATE],
            self::clock('2026-11-06T04:00:01.6Z'), self::clock('2026-11-06T04:00:01Z'),
            self::clock('2026-11-06T05:00:01.600000+01:00'), self::clock('2026-02-30T04:00:01.600000Z')] as $invalid) {
            self::assertNull(ConditionWaitResolutionClock::read($invalid), json_encode($invalid, JSON_THROW_ON_ERROR));
        }
    }

    /** A new root wait carries the policy only on a lease that allows authoring it. */
    public function testACapableLeaseAuthorsThePolicyOnANewRootWait(): void
    {
        $predicate = static fn (): bool => false;
        $handler = static fn (WorkflowContext $context): bool => $context->waitCondition($predicate, key: 'clock-condition', timeout: 5);
        $history = self::history([], anchored: false);

        $authored = self::execute($handler, $history, self::task());
        self::assertSame('open_condition_wait', $authored->commands[0]['type']);
        self::assertSame(ConditionWaitResolutionClock::POLICY, $authored->commands[0][ConditionWaitResolutionClock::POLICY_FIELD]);
        self::assertSame('php:condition-wait:0', $authored->commands[0]['condition_wait_occurrence_id']);

        $plain = self::execute($handler, $history, self::task([ConditionWaitResolutionClock::AUTHORING => null]));
        self::assertArrayNotHasKey(ConditionWaitResolutionClock::POLICY_FIELD, $plain->commands[0]);
    }

    /** Group members and selections are not v1 waits; the Server refuses the policy on them. */
    public function testGroupedWaitsNeverCarryThePolicy(): void
    {
        $result = self::execute(static function (WorkflowContext $context): array {
            return $context->all([
                $context->deferCondition(static fn (): bool => false, key: 'a', timeout: 30),
                $context->deferCondition(static fn (): bool => false, key: 'b', timeout: 40),
            ]);
        }, self::history([], anchored: false), self::task());

        $opens = array_values(array_filter($result->commands, static fn (array $command): bool => $command['type'] === 'open_condition_wait'));
        self::assertCount(2, $opens);
        foreach ($opens as $open) {
            self::assertArrayNotHasKey(ConditionWaitResolutionClock::POLICY_FIELD, $open);
        }
    }

    /** A wait in a cancellation scope is not a root wait. */
    public function testAScopedWaitNeverCarriesThePolicy(): void
    {
        $history = self::history([['event_type' => 'CancellationScopeOpened', 'payload' => [
            'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run',
            'sequence' => 1, 'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false,
        ]]], anchored: false);
        foreach ($history as $position => &$event) {
            $event += ['id' => 'event-'.$position, 'namespace' => 'default'];
        }
        unset($event);
        $result = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): bool {
            return $context->cancellationScope(static fn (): bool => $context->waitCondition(static fn (): bool => false, timeout: 5));
        }, $history, [], 'php-workers', self::task(), allowCancellationScopeAuthoring: true);

        self::assertSame('open_condition_wait', $result->commands[0]['type']);
        self::assertSame('scope-one', $result->commands[0]['cancellation_scope_id']);
        self::assertArrayNotHasKey(ConditionWaitResolutionClock::POLICY_FIELD, $result->commands[0]);
    }

    /** The bound candidate becomes the clock after the wait, on the first run and on replay. */
    public function testASignalConfirmationAdvancesTheClockToTheBoundCandidate(): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]);

        $first = self::execute($handler, $open, self::signalTask());
        self::assertSame('wait', $first->conditionWaitResolutionClockWaitId);
        $expected = [true, self::ANCHOR, self::CANDIDATE_READ];
        self::assertSame($expected, self::echoed($first));

        $replayed = $this->completed($handler, self::satisfied($open, $predicate, [ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()]), $expected);
        self::assertSame($expected, $replayed['reads']);
        self::assertNull($replayed['result']->conditionWaitResolutionClockWaitId);
    }

    /**
     * A candidate earlier than the wait's opening is invalid evidence. The first
     * run judges it as replay will judge the recorded value, so both make the
     * clock unavailable after the wait, and the wait is still confirmed.
     */
    public function testAnEarlyCandidateIsUnavailableOnTheFirstRunAndOnReplay(): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]);
        $early = self::clock('2026-11-06T04:00:00.299999Z');

        $first = self::execute($handler, $open, [...self::signalTask(), ConditionWaitResolutionClock::CLOCK_FIELD => $early]);
        self::assertSame('wait', $first->conditionWaitResolutionClockWaitId);
        $expected = [true, self::ANCHOR, null];
        self::assertSame($expected, self::echoed($first));
        $recorded = self::satisfied($open, $predicate, [ConditionWaitResolutionClock::CLOCK_FIELD => $early]);
        self::assertSame($expected, $this->completed($handler, $recorded, $expected)['reads']);
    }

    /**
     * A marked wait confirms even when the lease offers no usable candidate.
     * The Server then records the satisfaction without a clock, and both runs
     * keep the prior value.
     */
    #[DataProvider('unusedCandidates')]
    public function testAConfirmationWithoutAUsableCandidateKeepsThePriorValue(array $task): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]);

        $first = self::execute($handler, $open, [...self::signalTask(), ...$task]);
        self::assertSame('wait', $first->conditionWaitResolutionClockWaitId);
        $expected = [true, self::ANCHOR, self::ANCHOR];
        self::assertSame($expected, self::echoed($first));
        self::assertSame($expected, $this->completed($handler, self::satisfied($open, $predicate), $expected)['reads']);
    }

    public static function unusedCandidates(): array
    {
        return [
            'omitted candidate' => [[ConditionWaitResolutionClock::CLOCK_FIELD => null, ConditionWaitResolutionClock::WAIT_FIELD => null]],
            'candidate bound to another wait' => [[ConditionWaitResolutionClock::WAIT_FIELD => 'another-wait']],
            'malformed candidate' => [[ConditionWaitResolutionClock::CLOCK_FIELD => self::clock('2026-11-06T04:00:01Z')]],
            'unknown candidate version' => [[ConditionWaitResolutionClock::CLOCK_FIELD
                => ['schema' => 'durable-workflow.condition-wait-resolution-clock/v2', 'resolved_at' => self::CANDIDATE]]],
        ];
    }

    /**
     * The task that first runs past a marked wait confirms it whatever resumed
     * it (server#1424 rules 2 and 7). A candidate the claim bound to the wait
     * advances the clock; without one the clock keeps its value.
     */
    #[DataProvider('nonSignalWakes')]
    public function testANonSignalTaskThatPassesTheWaitConfirmsIt(string $source, bool $bound): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]);
        $task = [...self::signalTask(), 'resume_source_kind' => $source];
        if (!$bound) {
            unset($task[ConditionWaitResolutionClock::CLOCK_FIELD], $task[ConditionWaitResolutionClock::WAIT_FIELD]);
        }

        $first = self::execute($handler, $open, $task);
        self::assertSame('wait', $first->conditionWaitResolutionClockWaitId);
        $expected = [true, self::ANCHOR, $bound ? self::CANDIDATE_READ : self::ANCHOR];
        self::assertSame($expected, self::echoed($first));
        $recorded = $bound ? [ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()] : [];
        self::assertSame($expected, $this->completed($handler, self::satisfied($open, $predicate, $recorded), $expected)['reads']);
    }

    public static function nonSignalWakes(): array
    {
        return [
            'update task without a candidate' => ['workflow_update', false],
            'timer task without a candidate' => ['timer', false],
            'activity task without a candidate' => ['activity_task_completed', false],
            'task with a bound candidate' => ['timer', true],
        ];
    }

    /**
     * A wait whose continuation already committed in an earlier task is never
     * confirmed late, and its continuation keeps the value it read then
     * (server#1424 rules 3 and 4).
     */
    public function testAWaitWhoseContinuationCommittedIsNeverConfirmedLate(): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]);
        $reads = [true, self::ANCHOR, self::ANCHOR];
        $payload = ['sequence' => 3, 'activity_execution_id' => 'echo-activity', 'activity_type' => 'echo'];
        $history = self::sequenced([...$open,
            ['event_type' => 'ActivityScheduled', 'recorded_at' => '2026-11-06T04:00:06Z', 'payload' => $payload]]);

        $result = self::execute($handler, $history, self::signalTask());
        self::assertNull($result->conditionWaitResolutionClockWaitId);
        self::assertSame([], $result->commands);

        $history[] = ['event_type' => 'ActivityCompleted', 'recorded_at' => '2026-11-06T04:00:07Z',
            'payload' => [...$payload, 'result' => (new AvroPayloadCodec())->envelope($reads)]];
        $completed = self::execute($handler, self::sequenced($history), self::signalTask());
        self::assertNull($completed->conditionWaitResolutionClockWaitId);
        $commands = array_column($completed->commands, null, 'type');
        self::assertSame([$reads, $reads], (new AvroPayloadCodec())->decodeEnvelope($commands['complete_workflow']['result']));
    }

    /** A task that satisfies the wait without new commands sends the bare confirmation (server#1424 rule 1). */
    public function testABareConfirmationCompletesWithEmptyCommands(): void
    {
        $transport = new FakeTransport([['completed' => true]]);
        (new Client('https://server.example', transport: $transport))
            ->completeWorkflowTask('task-1', 'worker-1', 2, [], conditionWaitResolutionClockWaitId: 'wait');

        self::assertCount(1, $transport->requests);
        self::assertSame('https://server.example/api/worker/workflow-tasks/task-1/complete', $transport->requests[0]['uri']);
        self::assertSame(['lease_owner' => 'worker-1', 'workflow_task_attempt' => 2, 'commands' => [],
            ConditionWaitResolutionClock::WAIT_FIELD => 'wait'], $transport->requests[0]['body']);
    }

    /** Until Native accepts it, its validation refusal falls back to the waiting-for-history report (rule 10). */
    public function testARefusedBareConfirmationReportsWaitingForHistory(): void
    {
        $refusal = ['message' => 'The given data was invalid.', 'reason' => 'validation_failed',
            'errors' => ['commands' => ['The commands field must have at least 1 items.']]];
        $transport = new FakeTransport([
            TransportException::fromResponse(422, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR)),
            ['failed' => true],
        ]);
        $response = (new Client('https://server.example', transport: $transport))
            ->completeWorkflowTask('task-1', 'worker-1', 2, [], conditionWaitResolutionClockWaitId: 'wait');

        self::assertSame(['failed' => true], $response);
        self::assertSame('https://server.example/api/worker/workflow-tasks/task-1/fail', $transport->requests[1]['uri']);
        self::assertSame('WorkflowTaskWaitingForHistory', $transport->requests[1]['body']['failure']['type']);
    }

    /** Any other refusal of the bare confirmation is not hidden. */
    public function testAnotherBareConfirmationRefusalPropagates(): void
    {
        $refusal = ['message' => 'Mismatch.', 'reason' => 'condition_wait_resolution_clock_wait_mismatch'];
        $transport = new FakeTransport([TransportException::fromResponse(409, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR))]);

        $this->expectException(ServerException::class);
        (new Client('https://server.example', transport: $transport))
            ->completeWorkflowTask('task-1', 'worker-1', 2, [], conditionWaitResolutionClockWaitId: 'wait');
    }

    /** Only a marked wait on an authoring lease confirms. */
    #[DataProvider('unconfirmedWakes')]
    public function testOtherWakesNeitherConfirmNorAdvance(array $task, bool $marked): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $open = self::history([...self::wait($predicate, $marked ? self::MARKED : []), ...self::timerScheduled($predicate), self::signal()]);

        $first = self::execute($handler, $open, [...self::signalTask(), ...$task]);
        self::assertNull($first->conditionWaitResolutionClockWaitId);
        self::assertSame([true, self::ANCHOR, self::ANCHOR], self::echoed($first));
    }

    public static function unconfirmedWakes(): array
    {
        return [
            'unmarked wait' => [[], false],
            'lease without authoring' => [[ConditionWaitResolutionClock::AUTHORING => null], true],
        ];
    }

    /**
     * Through the real Replayer: a marked wait satisfied inside a shield, then a
     * root cancellation delivered at the following timer. The delivery result
     * carries the confirmation, so the Worker settles the wait before the
     * delivery commits (no late confirmation). A delivery at the wait itself
     * carries none.
     */
    public function testARootCancellationDeliveryAfterAConfirmedWaitCarriesTheConfirmation(): void
    {
        $predicate = $this->signalled();
        $current = &$this->current;
        $request = ['event_type' => 'CooperativeCancellationRequested', 'recorded_at' => '2026-11-06T04:00:01.550000+00:00',
            'payload' => ['workflow_run_id' => 'run', 'workflow_command_id' => 'request-1', 'cleanup_deadline_at' => '2026-11-06T04:01:00Z']];
        $history = self::history([...self::wait($predicate, self::MARKED, 1), ...self::timerScheduled($predicate, [], 1),
            self::signal(), $request], anchored: false);
        $shielded = static function (WorkflowContext $context) use (&$current, $predicate): void {
            $current = $context;
            $context->cancellationShield(static fn (): bool => $context->waitCondition($predicate, key: 'clock-condition', timeout: 5));
            $context->sleep(10);
        };
        $delivered = self::execute($shielded, $history, self::signalTask());
        self::assertSame([], $delivered->commands);
        self::assertSame(['timer', 2], [$delivered->cancellationDelivery?->callKind, $delivered->cancellationDelivery?->sequence]);
        self::assertSame('wait', $delivered->conditionWaitResolutionClockWaitId);

        $atTheWait = self::execute(static function (WorkflowContext $context) use (&$current, $predicate): void {
            $current = $context;
            $context->waitCondition($predicate, key: 'clock-condition', timeout: 5);
            $context->sleep(10);
        }, $history, self::signalTask());
        self::assertSame(['condition', 1], [$atTheWait->cancellationDelivery?->callKind, $atTheWait->cancellationDelivery?->sequence]);
        self::assertNull($atTheWait->conditionWaitResolutionClockWaitId);
    }

    /** A false wake reopens the same occurrence with its recorded policy and confirms nothing. */
    public function testAFalseWakeReopensTheSameOccurrenceWithItsPolicy(): void
    {
        $predicate = $this->signalled('go');
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal('noise')]);

        $result = self::execute($this->workflow($predicate), $open, self::signalTask());
        self::assertNull($result->conditionWaitResolutionClockWaitId);
        self::assertSame(['open_condition_wait'], array_column($result->commands, 'type'));
        self::assertSame('php:condition-wait:0', $result->commands[0]['condition_wait_occurrence_id']);
        self::assertSame(ConditionWaitResolutionClock::POLICY, $result->commands[0][ConditionWaitResolutionClock::POLICY_FIELD]);
    }

    public function testAMarkedChainCannotReopenOnALeaseThatMayNotAuthorIt(): void
    {
        $predicate = $this->signalled('go');
        $open = self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal('noise')]);

        $this->expectException(WorkflowClaimDeferred::class);
        $this->expectExceptionMessage('condition_wait_resolution_clock_authoring_unavailable');
        self::execute($this->workflow($predicate), $open, [...self::signalTask(), ConditionWaitResolutionClock::AUTHORING => null]);
    }

    /** Every physical open of one occurrence keeps the first open's policy. */
    public function testAReopenThatChangesThePolicyIsNotTheSameWait(): void
    {
        $predicate = $this->signalled('go');
        $history = self::history([
            ...self::wait($predicate, waitId: 'wait-1'),
            ...self::timerScheduled($predicate, waitId: 'wait-1', timer: 'timer-1'),
            self::signal('noise'),
            self::terminal('ConditionWaitSatisfied', $predicate, self::SIGNALLED, ['timer_id' => 'timer-1'], waitId: 'wait-1'),
            self::timerEnd('TimerCancelled', $predicate, self::SIGNALLED, waitId: 'wait-1', timer: 'timer-1'),
            ...self::wait($predicate, [], 3, 'wait-2', self::RESOLVED),
        ]);

        $this->expectException(NonDeterministicWorkflow::class);
        $this->expectExceptionMessage('resolution clock policy');
        self::execute($this->workflow($predicate), $history, self::task());
    }

    /** A reopened chain confirms its open physical wait, and its candidate advances the clock. */
    public function testAReopenedChainConfirmsItsOpenPhysicalWait(): void
    {
        $predicate = $this->signalled('go');
        $handler = $this->workflow($predicate);
        $open = self::history([
            ...self::wait($predicate, waitId: 'wait-1'),
            ...self::timerScheduled($predicate, waitId: 'wait-1', timer: 'timer-1'),
            self::signal('noise'),
            ...self::wait($predicate, [...self::MARKED, 'timeout_seconds' => 4], 3, 'wait-2', self::SIGNALLED),
            ...self::timerScheduled($predicate, sequence: 3, waitId: 'wait-2', timer: 'timer-2', time: self::SIGNALLED),
            self::signal('go'),
        ]);

        $first = self::execute($handler, $open, [...self::signalTask(), ConditionWaitResolutionClock::WAIT_FIELD => 'wait-2']);
        self::assertSame('wait-2', $first->conditionWaitResolutionClockWaitId);
        $expected = [true, self::ANCHOR, self::CANDIDATE_READ];
        self::assertSame($expected, self::echoed($first));

        $open[] = self::timerEnd('TimerCancelled', $predicate, self::RESOLVED, sequence: 3, waitId: 'wait-2', timer: 'timer-2');
        $open[] = self::terminal('ConditionWaitSatisfied', $predicate, self::RESOLVED,
            ['timer_id' => 'timer-2', ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()], 3, 'wait-2');
        self::assertSame($expected, $this->completed($handler, self::sequenced($open), $expected, echoSequence: 4)['reads']);
    }

    /** An explicit positive ordered-input resolution records the candidate bound to that wait. */
    public function testAnOrderedPositiveResolutionAdvancesTheClock(): void
    {
        $predicate = $this->signalled();
        $handler = $this->workflow($predicate);
        $ordered = ['condition_wait_input_order' => 'durable_receipt_order'];
        $open = self::history([...self::wait($predicate, [...self::MARKED, ...$ordered]),
            ...self::timerScheduled($predicate, $ordered),
            ['event_type' => 'SignalReceived', 'recorded_at' => self::SIGNALLED, 'workflow_command_id' => 'approve-command',
                'payload' => ['signal_name' => 'approve', 'workflow_command_id' => 'approve-command',
                    'arguments' => (new AvroPayloadCodec())->envelope([])]],
            ['event_type' => 'SignalApplied', 'recorded_at' => self::SIGNALLED, 'workflow_command_id' => 'approve-command',
                'payload' => ['signal_name' => 'approve', 'workflow_command_id' => 'approve-command']]]);
        $task = [...self::signalTask(), 'condition_wait_pending_input_sequence' => null, 'resume_source_kind' => 'workflow_update'];

        $first = self::execute($handler, $open, $task);
        self::assertSame(['resolve_condition_wait', true], [$first->commands[0]['type'], $first->commands[0]['satisfied']]);
        self::assertNull($first->conditionWaitResolutionClockWaitId);
        $expected = [true, self::ANCHOR, self::CANDIDATE_READ];
        self::assertSame($expected, self::echoed($first));

        $open[] = self::terminal('ConditionWaitSatisfied', $predicate, self::RESOLVED, [...$ordered,
            'input_receipt_sequence' => $first->commands[0]['input_receipt_sequence'], ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()]);
        self::assertSame($expected, $this->completed($handler, self::sequenced($open), $expected)['reads']);
    }

    /** Legacy history: an absent clock keeps the prior value even on a marked wait. */
    public function testAnAbsentRecordedClockKeepsThePriorValue(): void
    {
        $predicate = $this->signalled();
        $history = self::satisfied(self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]), $predicate);

        self::assertSame([true, self::ANCHOR, self::ANCHOR], $this->replayReads($this->workflow($predicate), $history));
    }

    /** An embedded import records the clock without a policy on its opening; replay still reads it. */
    public function testARecordedClockAdvancesTheClockWithoutAMarkedOpening(): void
    {
        $predicate = $this->signalled();
        $history = self::satisfied(self::history([...self::wait($predicate, []), ...self::timerScheduled($predicate), self::signal()]),
            $predicate, [ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()]);

        self::assertSame([true, self::ANCHOR, self::CANDIDATE_READ], $this->replayReads($this->workflow($predicate), $history));
    }

    /** Invalid recorded evidence keeps the result and makes portable time unavailable from that point. */
    #[DataProvider('invalidEvidence')]
    public function testInvalidRecordedEvidenceMakesTimeUnavailable(Closure $mutate): void
    {
        $predicate = $this->signalled();
        $history = self::satisfied(self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]),
            $predicate, [ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()]);
        $history = self::sequenced($mutate($history, $predicate));

        self::assertSame([true, self::ANCHOR, null], $this->replayReads($this->workflow($predicate), $history));
    }

    public static function invalidEvidence(): array
    {
        $clock = static fn (mixed $value): Closure => static function (array $history) use ($value): array {
            $history[array_key_last($history)]['payload'][ConditionWaitResolutionClock::CLOCK_FIELD] = $value;

            return $history;
        };
        $opening = 3;

        return [
            'null' => [$clock(null)],
            'not an object' => [$clock(self::CANDIDATE)],
            'a list' => [$clock([self::clock()])],
            'unknown version' => [$clock(['schema' => 'durable-workflow.condition-wait-resolution-clock/v2', 'resolved_at' => self::CANDIDATE])],
            'missing instant' => [$clock(['schema' => ConditionWaitResolutionClock::SCHEMA])],
            'non-canonical instant' => [$clock(self::clock('2026-11-06T04:00:01.6Z'))],
            'offset instant' => [$clock(self::clock('2026-11-06T05:00:01.600000+01:00'))],
            'predates the opening' => [$clock(self::clock('2026-11-06T04:00:00.299999Z'))],
            'wrong wait' => [static function (array $history): array {
                $history[array_key_last($history)]['payload']['condition_wait_id'] = 'another-wait';

                return $history;
            }],
            'duplicate opening' => [static function (array $history) use ($opening): array {
                array_splice($history, $opening + 1, 0, [$history[$opening]]);

                return $history;
            }],
            'reused opening' => [static function (array $history) use ($opening): array {
                $history[$opening]['payload']['reused_from_run_id'] = 'source-run';

                return $history;
            }],
            'reused resolution' => [static function (array $history): array {
                $history[array_key_last($history)]['payload']['reused_recorded_at'] = self::RESOLVED;

                return $history;
            }],
            'ordered input without the policy' => [static function (array $history) use ($opening): array {
                unset($history[$opening]['payload'][ConditionWaitResolutionClock::POLICY_FIELD]);
                foreach ([$opening, $opening + 1, array_key_last($history)] as $index) {
                    $history[$index]['payload']['condition_wait_input_order'] = 'durable_receipt_order';
                }
                $history[array_key_last($history)]['payload']['timer_fired_sequence'] = null;

                return $history;
            }],
            'opening time unreadable' => [static function (array $history) use ($opening): array {
                $history[$opening]['recorded_at'] = '2026-02-30T00:00:00Z';

                return $history;
            }],
        ];
    }

    /** History order is proved by event sequences: a settlement before its opening is not evidence. */
    public function testASettlementBeforeItsOpeningIsInvalidEvidence(): void
    {
        $history = [
            ['sequence' => 1, 'event_type' => 'ConditionWaitOpened', 'recorded_at' => self::OPENED,
                'payload' => ['sequence' => 1, 'condition_wait_id' => 'wait', ...self::MARKED]],
            ['sequence' => 2, 'event_type' => 'ConditionWaitSatisfied', 'recorded_at' => self::RESOLVED,
                'payload' => ['sequence' => 1, 'condition_wait_id' => 'wait', ConditionWaitResolutionClock::CLOCK_FIELD => self::clock()]],
        ];
        self::assertSame(self::CANDIDATE_READ, ConditionWaitResolutionClock::evidence($history, 1)?->format(self::FORMAT));

        $history[0]['sequence'] = 3;
        self::assertNull(ConditionWaitResolutionClock::evidence($history, 1));
        unset($history[0]['sequence']);
        self::assertNull(ConditionWaitResolutionClock::evidence($history, 1));
        unset($history[1]['payload'][ConditionWaitResolutionClock::CLOCK_FIELD]);
        self::assertFalse(ConditionWaitResolutionClock::evidence($history, 1));
    }

    /** Invalid evidence leaves time unavailable from that point until a later boundary supplies it. */
    public function testUnavailableTimeIsRefusedToWorkflowCode(): void
    {
        $predicate = $this->signalled();
        $history = self::satisfied(self::history([...self::wait($predicate), ...self::timerScheduled($predicate), self::signal()]),
            $predicate, [ConditionWaitResolutionClock::CLOCK_FIELD => null]);

        $this->expectException(ReplayClockUnavailable::class);
        $result = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context) use ($predicate): string {
            $context->activity('anchor');
            $context->waitCondition($predicate, key: 'clock-condition', timeout: 5);

            return $context->replayNow()->format('c');
        }, $history, [], 'php-workers', self::task());
        (new AvroPayloadCodec())->decodeEnvelope($result->commands[array_key_last($result->commands)]['result']);
    }

    private function signalled(string $name = 'approve'): Closure
    {
        $current = &$this->current;

        return static function () use (&$current, $name): bool { return $current->signals($name) !== []; };
    }

    private function workflow(Closure $predicate): Closure
    {
        $current = &$this->current;

        return static function (WorkflowContext $context) use (&$current, $predicate): array {
            $current = $context;
            $context->activity('anchor');
            $before = self::read($context);
            $result = $context->waitCondition($predicate, key: 'clock-condition', timeout: 5);
            $reads = [$result, $before, self::read($context)];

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

    /** @return array{schema: string, resolved_at: string} */
    private static function clock(string $at = self::CANDIDATE): array
    {
        return ['schema' => ConditionWaitResolutionClock::SCHEMA, 'resolved_at' => $at];
    }

    /** @return array<string, mixed> */
    private static function task(array $overrides = []): array
    {
        return array_filter([
            'workflow_id' => 'workflow', 'run_id' => 'run',
            'replay_clock' => ['schema' => 'durable-workflow.worker-replay-clock/v1', 'workflow_run_id' => 'run',
                'started_at' => self::STARTED, 'source' => 'run_started_at'],
            ConditionWaitResolutionClock::AUTHORING => true,
            ...$overrides,
        ], static fn (mixed $value): bool => $value !== null);
    }

    /** @return array<string, mixed> */
    private static function signalTask(): array
    {
        return [...self::task(), 'resume_source_kind' => 'workflow_signal',
            ConditionWaitResolutionClock::CLOCK_FIELD => self::clock(), ConditionWaitResolutionClock::WAIT_FIELD => 'wait'];
    }

    /**
     * @param list<array<string, mixed>> $events
     * @return list<array<string, mixed>>
     */
    private static function history(array $events, bool $anchored = true): array
    {
        $history = [['event_type' => 'WorkflowStarted', 'recorded_at' => '2026-11-06T03:59:59.500000+00:00',
            'payload' => ['workflow_instance_id' => 'workflow', 'workflow_run_id' => 'run']]];
        if ($anchored) {
            $payload = ['sequence' => 1, 'activity_execution_id' => 'anchor-activity', 'activity_type' => 'anchor'];
            $history[] = ['event_type' => 'ActivityScheduled', 'recorded_at' => '2026-11-06T03:59:59.500000+00:00', 'payload' => $payload];
            $history[] = ['event_type' => 'ActivityCompleted', 'recorded_at' => self::ANCHOR,
                'payload' => [...$payload, 'result' => (new AvroPayloadCodec())->envelope('anchored')]];
        }

        return self::sequenced([...$history, ...$events]);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function sequenced(array $history): array
    {
        $history = array_values($history);
        foreach ($history as $position => &$event) {
            $event['sequence'] = $position + 1;
        }
        unset($event);

        return $history;
    }

    /** @return array<string, mixed> */
    private static function body(Closure $predicate, int $sequence, string $waitId): array
    {
        return ['sequence' => $sequence, 'condition_wait_id' => $waitId, 'condition_key' => 'clock-condition',
            'condition_definition_fingerprint' => ConditionWaitDefinition::fingerprint($predicate),
            'condition_wait_occurrence_id' => 'php:condition-wait:0', 'timeout_seconds' => 5];
    }

    /** @return list<array<string, mixed>> */
    private static function wait(Closure $predicate, array $extra = self::MARKED, int $sequence = 2, string $waitId = 'wait',
        string $time = self::OPENED): array
    {
        return [['event_type' => 'ConditionWaitOpened', 'recorded_at' => $time,
            'payload' => [...self::body($predicate, $sequence, $waitId), ...$extra]]];
    }

    /** @return list<array<string, mixed>> */
    private static function timerScheduled(Closure $predicate, array $extra = [], int $sequence = 2, string $waitId = 'wait',
        string $timer = 'timer', string $time = self::OPENED): array
    {
        return [['event_type' => 'TimerScheduled', 'recorded_at' => $time,
            'payload' => self::timerBody($predicate, $sequence, $waitId, $timer, $extra)]];
    }

    /** @return array<string, mixed> */
    private static function timerEnd(string $type, Closure $predicate, string $time, int $sequence = 2, string $waitId = 'wait',
        string $timer = 'timer'): array
    {
        return ['event_type' => $type, 'recorded_at' => $time, 'payload' => self::timerBody($predicate, $sequence, $waitId, $timer, [])];
    }

    /** @return array<string, mixed> */
    private static function timerBody(Closure $predicate, int $sequence, string $waitId, string $timer, array $extra): array
    {
        $body = self::body($predicate, $sequence, $waitId);
        unset($body['timeout_seconds']);

        return [...$body, ...$extra, 'timer_id' => $timer, 'timer_kind' => 'condition_timeout', 'delay_seconds' => 5];
    }

    /** @return array<string, mixed> */
    private static function terminal(string $type, Closure $predicate, string $time, array $extra = ['timer_id' => 'timer'],
        int $sequence = 2, string $waitId = 'wait'): array
    {
        return ['event_type' => $type, 'recorded_at' => $time, 'payload' => [...self::body($predicate, $sequence, $waitId), ...$extra]];
    }

    /** @return array<string, mixed> */
    private static function signal(string $name = 'approve'): array
    {
        return ['event_type' => 'SignalReceived', 'recorded_at' => self::SIGNALLED,
            'payload' => ['signal_name' => $name, 'arguments' => (new AvroPayloadCodec())->envelope([])]];
    }

    /**
     * The Server's settlement of the open wait: its timer is cancelled and the satisfaction recorded.
     *
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function satisfied(array $history, Closure $predicate, array $extra = []): array
    {
        $history[] = self::timerEnd('TimerCancelled', $predicate, self::RESOLVED);
        $history[] = self::terminal('ConditionWaitSatisfied', $predicate, self::RESOLVED, ['timer_id' => 'timer', ...$extra]);

        return self::sequenced($history);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private static function execute(callable $handler, array $history, array $task): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($handler, $history, [], 'php-workers', $task);
    }

    private static function echoed(ReplayResult $result): array
    {
        $commands = array_values(array_filter($result->commands, static fn (array $command): bool => $command['type'] === 'schedule_activity'));
        self::assertCount(1, $commands);
        self::assertSame('echo', $commands[0]['activity_type']);

        return (new AvroPayloadCodec())->decodeEnvelope($commands[0]['arguments']);
    }

    /**
     * Replay the completed history on a fresh, non-signal lease: its echo activity persisted the first execution's reads.
     *
     * @param list<array<string, mixed>> $history
     * @return array{reads: array, result: ReplayResult}
     */
    private function completed(callable $handler, array $history, array $firstRun, int $echoSequence = 3): array
    {
        $payload = ['sequence' => $echoSequence, 'activity_execution_id' => 'echo-activity', 'activity_type' => 'echo'];
        $history[] = ['event_type' => 'ActivityScheduled', 'recorded_at' => '2026-11-06T04:00:06Z', 'payload' => $payload];
        $history[] = ['event_type' => 'ActivityCompleted', 'recorded_at' => '2026-11-06T04:00:07Z',
            'payload' => [...$payload, 'result' => (new AvroPayloadCodec())->envelope($firstRun)]];
        $result = self::execute($handler, self::sequenced($history), self::task());
        $commands = array_column($result->commands, null, 'type');
        self::assertArrayHasKey('complete_workflow', $commands);
        [$echoed, $replayed] = (new AvroPayloadCodec())->decodeEnvelope($commands['complete_workflow']['result']);
        self::assertSame($firstRun, $echoed);

        return ['reads' => $replayed, 'result' => $result];
    }

    /** @param list<array<string, mixed>> $history */
    private function replayReads(callable $handler, array $history): array
    {
        $result = self::execute($handler, $history, self::task());
        $commands = array_values(array_filter($result->commands, static fn (array $command): bool => $command['type'] === 'schedule_activity'));

        return (new AvroPayloadCodec())->decodeEnvelope($commands[0]['arguments']);
    }
}
