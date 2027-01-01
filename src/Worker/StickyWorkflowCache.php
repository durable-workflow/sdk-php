<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/**
 * Bounded process-local cache keyed by exact workflow/run/build identity.
 *
 * Values are complete durable histories, never correctness state. A miss,
 * expiry, eviction, worker replacement, or build mismatch therefore falls
 * back to the history supplied by the runtime and a full replay.
 *
 * The histories are in a static property, and only the one that is needed is ever touched. In an object, PHP's cycle
 * collector would walk all of them each time the worker frees a workflow ({@see HeldFiber}).
 */
final class StickyWorkflowCache
{
    public const MAX_TTL_SECONDS = 3600;

    /** @var array<string, array{history: list<array<string, mixed>>, context?: array<string, mixed>}> for all caches of this process */
    private static array $histories = [];

    /** @var array<string, array{expires_at: float, touched_at: float}> */
    private array $entries = [];

    /** @var array{hit: int, miss: int, eviction: int, forced_cold_replay: int} */
    private array $metrics = ['hit' => 0, 'miss' => 0, 'eviction' => 0, 'forced_cold_replay' => 0];

    /** @var \Closure(): float */
    private readonly \Closure $clock;

    public function __construct(
        private readonly int $capacity = 100,
        public readonly int $ttlSeconds = 300,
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

    public function __destruct()
    {
        $this->clear();
    }

    /**
     * @param list<array<string, mixed>> $durableHistory
     */
    public function remember(string $workflowId, string $runId, string $buildId, array $durableHistory): void
    {
        $now = ($this->clock)();
        $key = $this->key($workflowId, $runId, $buildId);
        self::$histories[$key]['history'] = $durableHistory;
        $this->entries[$key] = ['expires_at' => $now + $this->ttlSeconds, 'touched_at' => $now];
        $this->evictExpired($now);
        while (count($this->entries) > $this->capacity) {
            $this->dropOldest();
        }
    }

    /** Whether there was one to drop. */
    public function dropOldest(): bool
    {
        if ($this->entries === []) {
            return false;
        }
        uasort($this->entries, static fn (array $left, array $right): int => $left['touched_at'] <=> $right['touched_at']);
        $key = (string) array_key_first($this->entries);
        unset($this->entries[$key], self::$histories[$key]);
        ++$this->metrics['eviction'];

        return true;
    }

    /**
     * The history that a workflow task replays: the kept events and the new ones after event $after. If they don't fit together,
     * the entry goes, and the worker has to read the whole history.
     *
     * @param list<array<string, mixed>> $suffix
     * @return list<array<string, mixed>>|null
     */
    public function history(string $workflowId, string $runId, string $buildId, array $suffix, int $after, ?int $last): ?array
    {
        $history = $this->continued($workflowId, $runId, $buildId, $suffix, $after, $last);
        $key = $this->key($workflowId, $runId, $buildId);
        if ($history === null) {
            unset($this->entries[$key], self::$histories[$key]);
            $this->missed(true);

            return null;
        }
        ++$this->metrics['hit'];
        $this->entries[$key]['touched_at'] = ($this->clock)();

        return $history;
    }

    /** Count a workflow task that read the whole history. */
    public function missed(bool $forced): void
    {
        ++$this->metrics['miss'];
        $this->metrics['forced_cold_replay'] += (int) $forced;
    }

    /**
     * The kept events and those after event $after, or null if they don't fit together. The entry stays as it is.
     *
     * @param list<array<string, mixed>> $suffix
     * @return list<array<string, mixed>>|null
     */
    public function continued(string $workflowId, string $runId, string $buildId, array $suffix, int $after, ?int $last): ?array
    {
        $kept = $this->cachedHistory($workflowId, $runId, $buildId);

        // Anything but an exact continuation would replay a history that the Server never recorded.
        return $kept !== null && self::startsWithWorkflowStart($kept) && self::sequenceOf($kept[array_key_last($kept)]) === $after
            && self::continues($suffix, $after, $last) ? array_merge($kept, $suffix) : null;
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
        $key = $this->key($workflowId, $runId, $buildId);
        $history = self::$histories[$key]['history'] ?? null;
        if ($history === null) {
            return false;
        }
        $cachedLast = $history === [] ? null : self::sequenceOf($history[array_key_last($history)]);
        if ($cachedLast !== $afterSequence || !self::startsWithWorkflowStart($history)
            || !self::continues($events, $afterSequence, $lastSequence)) {
            unset($this->entries[$key], self::$histories[$key]);
            ++$this->metrics['eviction'];

            return false;
        }
        self::$histories[$key]['history'] = array_merge($history, $events);
        // The tail is the run's latest workflow task, so the entry lives as long as remember() keeps it.
        $this->entries[$key] = ['expires_at' => $now + $this->ttlSeconds, 'touched_at' => $now];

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

        return self::$histories[$this->key($workflowId, $runId, $buildId)]['history'] ?? null;
    }

    /**
     * @internal What a replay of this run needs besides its history (its workflow type and
     * input), kept with the entry and evicted with it.
     *
     * @param array<string, mixed> $context
     */
    public function rememberContext(string $workflowId, string $runId, string $buildId, array $context): void
    {
        $key = $this->key($workflowId, $runId, $buildId);
        if (isset($this->entries[$key])) {
            self::$histories[$key]['context'] = $context;
        }
    }

    /**
     * @internal
     * @return array<string, mixed>|null
     */
    public function context(string $workflowId, string $runId, string $buildId): ?array
    {
        return self::$histories[$this->key($workflowId, $runId, $buildId)]['context'] ?? null;
    }

    /** @internal Drop this run's entry, for example when the Server says the cache no longer matches. */
    public function forget(string $workflowId, string $runId, string $buildId): void
    {
        $key = $this->key($workflowId, $runId, $buildId);
        if (isset($this->entries[$key])) {
            unset($this->entries[$key], self::$histories[$key]);
            ++$this->metrics['eviction'];
        }
    }

    /**
     * Whether these are exactly the events after $after, up to $last. There may be none.
     *
     * @param list<array<string, mixed>> $suffix
     */
    private static function continues(array $suffix, int $after, ?int $last): bool
    {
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
        $history = self::$histories[$this->key($workflowId, $runId, $buildId)]['history'] ?? [];

        return $history === [] ? null : self::sequenceOf($history[array_key_last($history)]);
    }

    /** @return array{hit: int, miss: int, eviction: int, forced_cold_replay: int} */
    public function metrics(): array
    {
        return $this->metrics;
    }

    public function clear(): void
    {
        foreach (array_keys($this->entries) as $key) {
            unset(self::$histories[$key]);
        }
        $this->entries = [];
    }

    private function evictExpired(float $now): void
    {
        foreach ($this->entries as $key => $entry) {
            if ($entry['expires_at'] <= $now) {
                unset($this->entries[$key], self::$histories[$key]);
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

    private function key(string $workflowId, string $runId, string $buildId): string
    {
        if ($workflowId === '' || $runId === '' || $buildId === '') {
            throw new \InvalidArgumentException('Sticky cache keys require workflow, run, and build identities.');
        }

        return spl_object_id($this).' '.hash('sha256', $workflowId."\0".$runId."\0".$buildId);
    }
}
