<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * Bounded process-local cache keyed by exact workflow/run/build identity.
 *
 * Values are complete durable histories, never correctness state. A miss,
 * expiry, eviction, worker replacement, or build mismatch therefore falls
 * back to the history supplied by the runtime and a full replay.
 */
final class StickyWorkflowCache
{
    public const MAX_TTL_SECONDS = 3600;

    /** @var array<string, array{history: list<array<string, mixed>>, expires_at: float, touched_at: float, context?: array<string, mixed>, delivered_signal?: list<string>}> */
    private array $entries = [];

    /** @var array{hit: int, miss: int, eviction: int, forced_cold_replay: int} */
    private array $metrics = ['hit' => 0, 'miss' => 0, 'eviction' => 0, 'forced_cold_replay' => 0];

    /** @var \Closure(): float */
    private readonly \Closure $clock;

    public function __construct(
        private readonly int $capacity = 100,
        private readonly int $ttlSeconds = 300,
        ?\Closure $clock = null,
    ) {
        if ($capacity < 1 || $ttlSeconds < 1) {
            throw new \InvalidArgumentException('Sticky cache capacity and TTL must be positive integers.');
        }
        if ($ttlSeconds > self::MAX_TTL_SECONDS) {
            throw new \InvalidArgumentException('Sticky cache TTL must not exceed 3600 seconds.');
        }

        $this->clock = $clock ?? static fn (): float => microtime(true);
    }

    /**
     * @param list<array<string, mixed>> $durableHistory
     * @param array<string, mixed> $task the workflow task this history was read for: the signal it
     *        delivers is applied by its completion, which the next suffix shows
     */
    public function remember(string $workflowId, string $runId, string $buildId, array $durableHistory, array $task = []): void
    {
        $now = ($this->clock)();
        $key = self::key($workflowId, $runId, $buildId);
        $context = $this->entries[$key]['context'] ?? null;
        $this->entries[$key] = [
            'history' => $durableHistory,
            'expires_at' => $now + $this->ttlSeconds,
            'touched_at' => $now,
        ];
        if (($task['resume_source_kind'] ?? null) === 'workflow_signal'
            && ($delivered = self::signalKeys(['payload' => [
                'signal_id' => $task['workflow_signal_id'] ?? $task['resume_source_id'] ?? null,
                'workflow_command_id' => $task['workflow_command_id'] ?? null,
            ]])) !== []) {
            $this->entries[$key]['delivered_signal'] = $delivered;
        }
        if ($context !== null) {
            $this->entries[$key]['context'] = $context;
        }
        $this->evictExpired($now);
        while (count($this->entries) > $this->capacity) {
            uasort($this->entries, static fn (array $left, array $right): int => $left['touched_at'] <=> $right['touched_at']);
            array_shift($this->entries);
            ++$this->metrics['eviction'];
        }
    }

    /**
     * $afterSequence and $lastSequence are the poll answer's sticky_history_suffix v1 fields:
     * 0 marks full history, N > 0 marks events after sequence N only.
     *
     * @param list<array<string, mixed>> $runtimeHistory
     * @return list<array<string, mixed>>|null Null when authoritative cold history is required.
     */
    public function history(
        string $workflowId,
        string $runId,
        string $buildId,
        array $runtimeHistory,
        ?string $replayMode,
        ?int $afterSequence = null,
        ?int $lastSequence = null,
    ): ?array {
        $now = ($this->clock)();
        $this->evictExpired($now);
        $key = self::key($workflowId, $runId, $buildId);
        $entry = $this->entries[$key] ?? null;
        $stickyHitExpected = $replayMode === 'sticky_hit_expected';
        $forcedColdReplay = $replayMode === 'forced_cold_replay';
        $runtimeHistoryIsComplete = self::startsWithWorkflowStart($runtimeHistory) && ($afterSequence ?? 0) === 0;
        $cachedHistoryIsComplete = $entry !== null && self::startsWithWorkflowStart($entry['history']);
        if ($forcedColdReplay || ! $stickyHitExpected || ! $cachedHistoryIsComplete || $runtimeHistoryIsComplete) {
            ++$this->metrics['miss'];
            if ($forcedColdReplay || $stickyHitExpected) {
                ++$this->metrics['forced_cold_replay'];
            }

            // A runtime suffix is only replayable with a validated cached
            // prefix. Tell the worker to fetch authoritative history instead
            // of treating the suffix as a complete durable history.
            if (! $runtimeHistoryIsComplete && ($stickyHitExpected || $forcedColdReplay || ($afterSequence ?? 0) > 0)) {
                return null;
            }

            return $runtimeHistory;
        }

        // A suffix must continue the cached prefix exactly: it starts right after the
        // cached last sequence, has no gaps, and ends where the answer says it does.
        // Anything else would replay a history the Server never recorded.
        $cachedLast = self::sequenceOf($entry['history'][array_key_last($entry['history'])]);
        $rejected = $afterSequence !== null
            // sticky_history_suffix v1: the Server named the boundary, so it must match exactly.
            ? $cachedLast !== $afterSequence || !self::continues($runtimeHistory, $afterSequence, $lastSequence)
            // Older answers carry no boundary. Refuse only a suffix whose own sequences contradict the cache.
            : $runtimeHistory !== [] && $cachedLast !== null && !self::continues($runtimeHistory, $cachedLast, null);
        if ($rejected) {
            ++$this->metrics['miss'];
            ++$this->metrics['forced_cold_replay'];
            unset($this->entries[$key]);

            return null;
        }

        $cached = self::withLateSignalSequences($entry, $runtimeHistory);
        if ($cached === null) {
            ++$this->metrics['miss'];
            ++$this->metrics['forced_cold_replay'];
            unset($this->entries[$key]);

            return null;
        }

        ++$this->metrics['hit'];
        $this->entries[$key]['touched_at'] = $now;

        return array_merge($cached, $runtimeHistory);
    }

    /**
     * @internal Activity workflow continuation v2 (Server #1181): append a history tail the
     * Server returned after exactly $afterSequence. The tail must continue the cached history
     * with the rule a sticky_history_suffix v1 suffix follows. Anything else evicts the entry,
     * because the Server has already moved its sticky boundary past the cached one.
     *
     * @param list<array<string, mixed>> $events
     */
    public function appendTail(string $workflowId, string $runId, string $buildId, int $afterSequence, int $lastSequence, array $events): bool
    {
        $now = ($this->clock)();
        $this->evictExpired($now);
        $key = self::key($workflowId, $runId, $buildId);
        $entry = $this->entries[$key] ?? null;
        if ($entry === null) {
            return false;
        }
        $history = $entry['history'];
        $cachedLast = $history === [] ? null : self::sequenceOf($history[array_key_last($history)]);
        // An empty tail at the cached boundary (a completion that recorded no events) continues it.
        $empty = $events === [] && $lastSequence === $afterSequence;
        if ($cachedLast !== $afterSequence || !self::startsWithWorkflowStart($history)
            || (!$empty && !self::continues($events, $afterSequence, $lastSequence))
            || ($history = self::withLateSignalSequences($entry, $events)) === null) {
            unset($this->entries[$key]);
            ++$this->metrics['eviction'];

            return false;
        }
        $this->entries[$key]['history'] = array_merge($history, $events);
        // The tail holds whatever the delivering task's completion recorded.
        unset($this->entries[$key]['delivered_signal']);
        // The tail is the run's latest workflow task, so the entry lives as long as remember() keeps it.
        $this->entries[$key]['expires_at'] = $now + $this->ttlSeconds;
        $this->entries[$key]['touched_at'] = $now;

        return true;
    }

    /**
     * @internal The cached history for this run, without counting a hit or a miss.
     *
     * @return list<array<string, mixed>>|null
     */
    public function cachedHistory(string $workflowId, string $runId, string $buildId): ?array
    {
        $this->evictExpired(($this->clock)());

        return $this->entries[self::key($workflowId, $runId, $buildId)]['history'] ?? null;
    }

    /**
     * @internal What a replay of this run needs besides its history (its workflow type and
     * input), kept with the entry and evicted with it.
     *
     * @param array<string, mixed> $context
     */
    public function rememberContext(string $workflowId, string $runId, string $buildId, array $context): void
    {
        $key = self::key($workflowId, $runId, $buildId);
        if (isset($this->entries[$key])) {
            $this->entries[$key]['context'] = $context;
        }
    }

    /**
     * @internal
     * @return array<string, mixed>|null
     */
    public function context(string $workflowId, string $runId, string $buildId): ?array
    {
        return $this->entries[self::key($workflowId, $runId, $buildId)]['context'] ?? null;
    }

    /** @internal Drop this run's entry, for example when the Server says the cache no longer matches. */
    public function forget(string $workflowId, string $runId, string $buildId): void
    {
        $key = self::key($workflowId, $runId, $buildId);
        if (isset($this->entries[$key])) {
            unset($this->entries[$key]);
            ++$this->metrics['eviction'];
        }
    }

    /**
     * @internal Server #1878 (`docs/contracts/signal-received-late-sequence.md`): the history a
     * worker reads adds `workflow_sequence` to a `SignalReceived` once the view holds the
     * signal's application, but events after a cached prefix never resend the receipt. Fill in
     * each cached receipt the new events apply, as a full read of the same history shows it:
     *
     * - the `SignalApplied` naming the signal gives its `sequence`, and a `SignalApplied`
     *   without one gives none (the Server records none for that signal either);
     * - otherwise a `ConditionWaitSatisfied` whose `workflow_signal_id` is the signal gives its
     *   `sequence`. An all-group wake records one for each woken wait; the Server keeps the
     *   latest wait's sequence, the highest.
     *
     * A present `workflow_sequence` never changes, and nothing else in a cached event does.
     *
     * @param list<array<string, mixed>> $cached
     * @param list<array<string, mixed>> $events the events that continue $cached
     * @return list<array<string, mixed>>
     */
    public static function withAppliedSignalSequences(array $cached, array $events): array
    {
        $applied = [];
        $consumed = [];
        foreach ($events as $event) {
            $type = self::kind($event);
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $sequence = $payload['sequence'] ?? null;
            $sequence = is_int($sequence) && $sequence > 0 ? $sequence : null;
            if ($type === 'SignalApplied') {
                foreach (self::signalKeys($event) as $signalKey) {
                    $applied[$signalKey] = $sequence;
                }
            } elseif ($type === 'ConditionWaitSatisfied' && $sequence !== null
                && ($signalId = self::identity($payload['workflow_signal_id'] ?? null)) !== null) {
                $consumed[$signalId] = max($sequence, $consumed[$signalId] ?? 0);
            }
        }
        if ($applied === [] && $consumed === []) {
            return $cached;
        }
        foreach ($cached as $index => $event) {
            if (self::kind($event) !== 'SignalReceived' || !is_array($event['payload'] ?? null)
                || ($event['payload']['workflow_sequence'] ?? null) !== null) {
                continue;
            }
            $sequence = null;
            $keys = self::signalKeys($event);
            $applying = array_values(array_intersect($keys, array_keys($applied)));
            if ($applying !== []) {
                $sequence = $applied[$applying[0]];
            } elseif (isset($keys[0]) && str_starts_with($keys[0], 'signal:')) {
                $sequence = $consumed[substr($keys[0], 7)] ?? null;
            }
            if ($sequence !== null) {
                $cached[$index]['payload']['workflow_sequence'] = $sequence;
            }
        }

        return $cached;
    }

    /**
     * Bring cached receipts up to date for events that continue them, or null when they cannot
     * be. Applying a signal always advances the run's message cursor (`MessageCursorAdvanced`),
     * but it records no event naming the signal when a condition wait keeps its input order or
     * awaits its resolution clock's confirmation. A full read can then show the receipt of the
     * signal the cached task delivered with a `workflow_sequence` these events cannot supply,
     * so that receipt needs authoritative history.
     *
     * @param array{history: list<array<string, mixed>>, delivered_signal?: list<string>} $entry
     * @param list<array<string, mixed>> $events
     * @return list<array<string, mixed>>|null
     */
    private static function withLateSignalSequences(array $entry, array $events): ?array
    {
        $cached = self::withAppliedSignalSequences($entry['history'], $events);
        $delivered = $entry['delivered_signal'] ?? [];
        if ($delivered === [] || !in_array('MessageCursorAdvanced', array_map(self::kind(...), $events), true)) {
            return $cached;
        }
        foreach ([...$cached, ...$events] as $event) {
            if (self::kind($event) === 'SignalApplied' && array_intersect(self::signalKeys($event), $delivered) !== []) {
                return $cached;
            }
        }
        foreach ($cached as $event) {
            if (self::kind($event) === 'SignalReceived' && array_intersect(self::signalKeys($event), $delivered) !== []
                && (!is_array($event['payload'] ?? null) || ($event['payload']['workflow_sequence'] ?? null) === null)) {
                return null;
            }
        }

        return $cached;
    }

    /** @param array<string, mixed> $event */
    private static function kind(array $event): mixed
    {
        return $event['event_type'] ?? $event['type'] ?? null;
    }

    /**
     * A signal event's identities: its signal ID first, then its command ID.
     *
     * @param array<string, mixed> $event
     * @return list<string>
     */
    private static function signalKeys(array $event): array
    {
        $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
        $keys = [];
        if (($signalId = self::identity($payload['signal_id'] ?? null)) !== null) {
            $keys[] = 'signal:'.$signalId;
        }
        if (($commandId = self::identity($payload['workflow_command_id'] ?? $event['workflow_command_id'] ?? null)) !== null) {
            $keys[] = 'command:'.$commandId;
        }

        return $keys;
    }

    private static function identity(mixed $value): ?string
    {
        return (is_string($value) && $value !== '') || is_int($value) ? (string) $value : null;
    }

    /** @param list<array<string, mixed>> $suffix */
    private static function continues(array $suffix, int $after, ?int $last): bool
    {
        if ($suffix === []) {
            return false;
        }
        $expected = $after + 1;
        foreach ($suffix as $event) {
            if (self::sequenceOf($event) !== $expected) {
                return false;
            }
            ++$expected;
        }

        return $last === null || $last === $expected - 1;
    }

    /** @param array<string, mixed> $event */
    private static function sequenceOf(array $event): ?int
    {
        $sequence = $event['sequence'] ?? null;

        return is_int($sequence) && $sequence > 0 ? $sequence : null;
    }

    /** The last sequence of the cached history for this run, or null when none is cached or it has no sequences. */
    public function lastSequence(string $workflowId, string $runId, string $buildId): ?int
    {
        $history = $this->entries[self::key($workflowId, $runId, $buildId)]['history'] ?? [];

        return $history === [] ? null : self::sequenceOf($history[array_key_last($history)]);
    }

    /** @return array{hit: int, miss: int, eviction: int, forced_cold_replay: int} */
    public function metrics(): array
    {
        return $this->metrics;
    }

    public function ttlSeconds(): int
    {
        return $this->ttlSeconds;
    }

    public function clear(): void
    {
        $this->entries = [];
    }

    private function evictExpired(float $now): void
    {
        foreach ($this->entries as $key => $entry) {
            if ($entry['expires_at'] <= $now) {
                unset($this->entries[$key]);
                ++$this->metrics['eviction'];
            }
        }
    }

    /** @internal
     *  @param list<array<string, mixed>> $history
     */
    public static function startsWithWorkflowStart(array $history): bool
    {
        $first = $history[0] ?? null;
        if (!is_array($first)) {
            return false;
        }
        $kind = $first['event_type'] ?? $first['type'] ?? null;
        if ($kind === 'WorkflowStarted') {
            return true;
        }
        // New runs retain the accepted start command before the start event.
        $second = $history[1] ?? null;
        return $kind === 'StartAccepted' && is_array($second)
            && ($second['event_type'] ?? $second['type'] ?? null) === 'WorkflowStarted';
    }

    private static function key(string $workflowId, string $runId, string $buildId): string
    {
        if ($workflowId === '' || $runId === '' || $buildId === '') {
            throw new \InvalidArgumentException('Sticky cache keys require workflow, run, and build identities.');
        }

        return hash('sha256', $workflowId."\0".$runId."\0".$buildId);
    }
}
