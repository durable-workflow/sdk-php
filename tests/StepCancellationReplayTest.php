<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Tests\Support\StepCancellationWorkflows;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Runs recorded on a real Server, each cancelled at one kind of step. Where a step has a `gated`
 * activity, it finished while the cancellation was being delivered, so history lists its outcome
 * first (durable-workflow/.github#886).
 */
final class StepCancellationReplayTest extends TestCase
{
    private const DELIVERED = ['CooperativeCancellationDelivered', 'CancellationScopeDelivered'];
    private const COMMANDS = ['ActivityScheduled' => 'schedule_activity', 'TimerScheduled' => 'start_timer'];

    /** @return iterable<string, array{string, string, list<array<string, mixed>>}> */
    public static function recordedRuns(): iterable
    {
        $fixture = json_decode((string) file_get_contents(__DIR__.'/fixtures/step-cancellation/runs.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($fixture['runs'] as $type => $run) {
            yield $type => [$type, $run['run_id'], $run['history']];
        }
    }

    public function testEveryWorkflowIsRecorded(): void
    {
        self::assertSame(array_keys(StepCancellationWorkflows::all()), array_keys(iterator_to_array(self::recordedRuns())));
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('recordedRuns')]
    public function testTheWorkflowSeesTheCancellationAndCleansUpOnce(string $type, string $runId, array $history): void
    {
        self::assertContains(array_pop($history)['event_type'], ['WorkflowCompleted', 'WorkflowCancelled']);
        $result = $this->replay($type, $runId, $history);
        // An abandoned activity in a scope keeps an outcome that history lists before the delivery.
        $seen = $type === 'scope-activity-abandon' ? 'finished' : 'cancelled';

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame([$seen, 'first', 'second'], (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
    }

    /** A closed run replays whatever the Server says about its end, also with values that this SDK doesn't know. */
    #[DataProvider('ends')]
    public function testAClosedRunReplaysWhateverItsEndSays(string $closedReason, string $outcome): void
    {
        foreach (self::recordedRuns() as [$type, $runId, $history]) {
            $last = array_key_last($history);
            if ($history[$last]['event_type'] !== 'WorkflowCancelled') {
                continue;
            }
            $before = $this->replay($type, $runId, $history);
            $history[$last]['payload']['closed_reason'] = $closedReason;
            $history[$last]['payload']['cancellation_cleanup'] = ['outcome' => $outcome, 'something_new' => ['a' => 1]];
            $after = $this->replay($type, $runId, $history);

            self::assertSame(['complete_workflow'], array_column($after->commands, 'type'), $type);
            self::assertEquals($before->commands, $after->commands, $type);
        }
    }

    /** The time for the cleanup was over during its last activity. The Server cancelled that and closed the run. */
    public function testARunWhoseCleanupTookTooLongReplays(): void
    {
        foreach (self::recordedRuns() as [$type, $runId, $history]) {
            $end = array_pop($history);
            $last = max(array_keys(array_column($history, 'event_type'), 'ActivityScheduled', true));
            $history = array_slice($history, 0, $last + 1);
            $next = $history[$last]['sequence'] + 1;
            $history[] = ['id' => 'at-the-close', 'sequence' => $next, 'event_type' => 'ActivityCancelled'] + $history[$last];
            $history[] = ['sequence' => $next + 1, 'event_type' => 'WorkflowCancelled', 'payload' => ['closed_reason' => 'cleanup_timed_out']] + $end;

            try {
                $this->replay($type, $runId, $history);
                self::fail("$type ignored the end of its last activity.");
            } catch (ActivityFailed $ended) {
                self::assertSame('ActivityCancelled', $ended->historyEventType, $type);
            }
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function ends(): iterable
    {
        yield 'the cleanup failed' => ['cleanup_failed', 'failed'];
        yield 'the time for the cleanup is over' => ['cleanup_timed_out', 'timed_out'];
        yield 'invented' => ['reason_of_a_later_server', 'outcome_of_a_later_server'];
    }

    /**
     * A new worker has only history. From every point after the delivery, it decides what the original did.
     *
     * @param list<array<string, mixed>> $history
     */
    #[DataProvider('recordedRuns')]
    public function testAColdReplayTakesEachRecordedStepAgain(string $type, string $runId, array $history): void
    {
        $delivered = false;
        $steps = 0;
        foreach ($history as $index => $event) {
            if ($delivered && isset(self::COMMANDS[$event['event_type']])) {
                $commands = $this->replay($type, $runId, array_slice($history, 0, $index))->commands;
                self::assertSame([self::COMMANDS[$event['event_type']]], array_column($commands, 'type'));
                self::assertSame($event['payload']['activity_type'] ?? null, $commands[0]['activity_type'] ?? null);
                ++$steps;
            }
            $delivered = $delivered || in_array($event['event_type'], self::DELIVERED, true);
        }
        self::assertSame(3, $steps, 'An activity, a timer and an activity clean up.');
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('recordedRuns')]
    public function testTheCancellationIsRequestedAtItsRecordedCall(string $type, string $runId, array $history): void
    {
        $index = array_search(true, array_map(static fn (array $event): bool => in_array($event['event_type'], self::DELIVERED, true), $history), true);
        self::assertIsInt($index);
        $delivery = $history[$index]['payload'];
        $result = $this->replay($type, $runId, array_slice($history, 0, $index));
        $boundary = $result->cancellationDelivery ?? $result->cancellationScopeDelivery?->boundary;

        self::assertNotNull($boundary);
        self::assertSame([], $result->commands);
        self::assertSame(
            [$delivery['sequence'], $delivery['call_kind'], $delivery['sequence_span'] ?? 1, $delivery['operation_sequence'] ?? null],
            [$boundary->sequence, $boundary->callKind, $boundary->sequenceSpan, $boundary->operationSequence],
        );
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(string $type, string $runId, array $history): ReplayResult
    {
        $replayer = new Replayer(new AvroPayloadCodec());

        return $replayer->replay(StepCancellationWorkflows::all()[$type], $history, [], 'workflows', [
            'workflow_id' => $type, 'workflow_type' => $type, 'run_id' => $runId,
        ]);
    }
}
