<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\StickySignalSequenceScenario as Scenario;
use DurableWorkflow\Worker\StickyWorkflowCache;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * sdk-php#737 / server#1878: a worker's `SignalReceived` gains `workflow_sequence` once the
 * view holds the signal's application, but a sticky suffix starts after the events the worker
 * already caches. A cached receipt must be brought up to date, or a sticky replay observes a
 * different `signals()` list from a cold replay of the same history.
 */
final class StickySignalSequenceTest extends TestCase
{
    private AvroPayloadCodec $codec;

    protected function setUp(): void
    {
        $this->codec = new AvroPayloadCodec();
    }

    /**
     * An undeclared signal consumed by a condition wait: Native records `ConditionWaitSatisfied`
     * naming it and no `SignalApplied`. The cached receipt predates that application.
     */
    public function testAStickyWorkerObservesTheSignalsAColdWorkerObserves(): void
    {
        $observed = Scenario::run();

        self::assertSame([['type' => 'complete_workflow', 'result' => ['nudges' => [['go']]]]], $observed['cold_commands']);
        self::assertSame($observed['cold_commands'], $observed['commands']);
        self::assertSame(0, $observed['authoritative_fetches'], 'The sticky worker replays from its cache.');
    }

    public function testTheCachedReceiptIsFilledFromTheApplyingConditionWait(): void
    {
        $cache = $this->cacheWith($this->history(1, 3, false));

        $history = $cache->history('wf', 'run', 'build', $this->history(4, 7, true), 'sticky_hit_expected', 3, 7);

        self::assertSame($this->history(1, 7, true), $history);
        self::assertSame(1, $cache->metrics()['hit']);
    }

    /**
     * Each case: the events after a cached receipt of signal-1 (command-1), and the
     * `workflow_sequence` a full read of the same history shows on it.
     *
     * @return iterable<string, array{list<array{string, array<string, mixed>}>, ?int}>
     */
    public static function applications(): iterable
    {
        $satisfied = static fn (int $sequence, string $signal = 'signal-1'): array => ['ConditionWaitSatisfied',
            ['sequence' => $sequence, 'condition_wait_id' => "wait-{$sequence}", 'workflow_signal_id' => $signal]];
        $applied = static fn (array $payload): array => ['SignalApplied', $payload + ['signal_name' => 'nudge']];
        yield 'SignalApplied by signal ID' => [[$applied(['signal_id' => 'signal-1', 'sequence' => 4])], 4];
        yield 'SignalApplied by command ID' => [[$applied(['workflow_command_id' => 'command-1', 'sequence' => 4])], 4];
        // A declared signal applied with no wait records no sequence, also when a condition wait consumes it.
        yield 'SignalApplied without a sequence' => [[$applied(['signal_id' => 'signal-1']), $satisfied(5)], null];
        yield 'SignalApplied before a condition wait' => [[$applied(['signal_id' => 'signal-1', 'sequence' => 4]), $satisfied(5)], 4];
        // An all-group wake: the Server keeps the latest woken wait's sequence.
        yield 'a woken all group' => [[$satisfied(5), $satisfied(7), $satisfied(6)], 7];
        yield 'another signal' => [[$satisfied(5, 'signal-2'), $applied(['signal_id' => 'signal-2', 'sequence' => 6])], null];
        yield 'a condition wait naming no signal' => [[['ConditionWaitSatisfied', ['sequence' => 5]]], null];
    }

    /** @param list<array{string, array<string, mixed>}> $applying */
    #[DataProvider('applications')]
    public function testAReceiptTakesTheSequenceAFullReadShows(array $applying, ?int $expected): void
    {
        $cached = [$this->event(1, 'WorkflowStarted', []), $this->event(2, 'SignalReceived',
            ['signal_id' => 'signal-1', 'workflow_command_id' => 'command-1', 'signal_name' => 'nudge'])];
        $events = [];
        foreach ($applying as $index => [$type, $payload]) {
            $events[] = $this->event($index + 3, $type, $payload);
        }
        $current = $cached;
        if ($expected !== null) {
            $current[1]['payload']['workflow_sequence'] = $expected;
        }

        self::assertSame($current, StickyWorkflowCache::withAppliedSignalSequences($cached, $events));
        self::assertSame([...$current, ...$events], $this->cacheWith($cached)
            ->history('wf', 'run', 'build', $events, 'sticky_hit_expected', 2, count($events) + 2));
    }

    public function testAPresentSequenceNeverChanges(): void
    {
        $cached = [$this->event(1, 'WorkflowStarted', []),
            $this->event(2, 'SignalReceived', ['signal_id' => 'signal-1', 'workflow_sequence' => 1])];

        self::assertSame($cached, StickyWorkflowCache::withAppliedSignalSequences($cached,
            [$this->event(3, 'ConditionWaitSatisfied', ['sequence' => 9, 'workflow_signal_id' => 'signal-1'])]));
    }

    public function testAFullAnswerIsReplayedAsTheServerSentIt(): void
    {
        // Only a cached prefix is brought up to date; a full read is already current.
        $cache = $this->cacheWith($this->history(1, 3, false));

        self::assertSame($this->history(1, 7, false),
            $cache->history('wf', 'run', 'build', $this->history(1, 7, false), 'cold_replay', 0, 7));
    }

    public function testAContinuationTailUpdatesTheCachedReceipt(): void
    {
        $cache = $this->cacheWith($this->history(1, 3, false));

        self::assertTrue($cache->appendTail('wf', 'run', 'build', 3, 7, $this->history(4, 7, true)));
        self::assertSame($this->history(1, 7, true), $cache->cachedHistory('wf', 'run', 'build'));
    }

    /**
     * A condition wait that keeps its input order consumes the delivered signal without an event
     * naming it, yet a full read shows the receipt with the wait's sequence. The cached receipt
     * cannot be brought up to date, so the worker reads authoritative history.
     */
    public function testAnApplicationNoEventNamesForcesAnAuthoritativeRead(): void
    {
        $delivered = Scenario::signalTask();
        $events = [$this->history(4, 4, true)[0], $this->event(5, 'ActivityScheduled',
            ['sequence' => 2, 'activity_type' => 'work', 'activity_execution_id' => 'a1'])];
        $cache = $this->cacheWith($this->history(1, 3, false), $delivered);

        self::assertNull($cache->history('wf', 'run', 'build', $events, 'sticky_hit_expected', 3, 5));
        self::assertSame(1, $cache->metrics()['forced_cold_replay']);
        self::assertFalse($this->cacheWith($this->history(1, 3, false), $delivered)
            ->appendTail('wf', 'run', 'build', 3, 5, $events));

        // A cursor that did not move, or a cache that did not deliver the signal, keeps the hit.
        self::assertNotNull($this->cacheWith($this->history(1, 3, false), $delivered)
            ->history('wf', 'run', 'build', [$this->event(4, 'TimerFired', [])], 'sticky_hit_expected', 3, 4));
        self::assertNotNull($this->cacheWith($this->history(1, 3, false))
            ->history('wf', 'run', 'build', $events, 'sticky_hit_expected', 3, 5));
        // A receipt the events name is current, and so is one a SignalApplied applies.
        self::assertNotNull($this->cacheWith($this->history(1, 3, false), $delivered)
            ->history('wf', 'run', 'build', $this->history(4, 7, true), 'sticky_hit_expected', 3, 7));
        self::assertNotNull($this->cacheWith($this->history(1, 3, false), $delivered)->history('wf', 'run', 'build',
            [...$events, $this->event(6, 'SignalApplied', ['workflow_command_id' => 'command-1'])], 'sticky_hit_expected', 3, 6));
    }

    public function testAStickyWorkerReadsAuthoritativeHistoryForAnUnnamedApplication(): void
    {
        // No ConditionWaitSatisfied names the signal its application consumed.
        $full = [...$this->history(1, 4, true),
            $this->event(5, 'ActivityScheduled', ['sequence' => 2, 'activity_type' => 'work', 'activity_execution_id' => 'a1']),
            $this->event(6, 'ActivityCompleted', ['sequence' => 2, 'activity_type' => 'work', 'activity_execution_id' => 'a1',
                'result' => $this->codec->envelope('done')])];
        $sticky = $this->runWorker([
            Scenario::task('first', 'cold_replay', 0, 1, $this->history(1, 1, false)),
            Scenario::task('second', 'sticky_hit_expected', 1, 3, $this->history(2, 3, false), Scenario::signalTask()),
            Scenario::task('third', 'sticky_hit_expected', 3, 6, array_slice($full, 3)),
        ], $full);
        $cold = $this->runWorker([Scenario::task('third', 'cold_replay', 0, 6, $full)]);

        self::assertSame($cold['third'], $sticky['third']);
        self::assertSame(1, $sticky['fetches']);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task the workflow task the history was read for
     */
    private function cacheWith(array $history, array $task = []): StickyWorkflowCache
    {
        $cache = new StickyWorkflowCache(clock: static fn (): float => 0.0);
        $cache->remember('wf', 'run', 'build', $history, $task);

        return $cache;
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private function event(int $sequence, string $type, array $payload): array
    {
        return Scenario::event($sequence, $type, $payload);
    }

    /** @return list<array<string, mixed>> */
    private function history(int $from, int $to, bool $applied): array
    {
        return Scenario::history($this->codec, $from, $to, $applied);
    }

    /**
     * @param list<array<string, mixed>> $tasks
     * @param list<array<string, mixed>>|null $authoritative
     * @return array<string, mixed>
     */
    private function runWorker(array $tasks, ?array $authoritative = null): array
    {
        return Scenario::runWorker($this->codec, $tasks, $authoritative);
    }
}
