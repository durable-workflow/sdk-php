<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

/** @internal The pages of a run's history. */
final class HistoryPages
{
    /**
     * Everything from the page of $token on. Without a token, that is from the run's first event.
     *
     * @param \Closure(?string): array<string, mixed> $page the Server's answer for a token
     * @param ?int $end the last event to read. Without it, the first page says where the history ends. A later page may name a
     *     later end, because the run goes on.
     * @return list<array<string, mixed>>
     */
    public static function from(\Closure $page, ?string $token = null, ?int $end = null): array
    {
        $first = $page($token);
        $last = $first['last_history_sequence'] ?? null;
        $end ??= is_int($last) ? $last : null;
        $events = self::after(self::events($first), $page, self::nextToken($first), $end);
        self::assertWhole($events, $end);

        return $events;
    }

    /**
     * The events of a page, and of those that follow it.
     *
     * @param list<array<string, mixed>> $events
     * @param \Closure(?string): array<string, mixed> $page
     * @return list<array<string, mixed>>
     */
    public static function after(array $events, \Closure $page, ?string $token, ?int $end = null): array
    {
        $seen = [];
        while ($token !== null && ($end === null || self::last($events) < $end)) {
            if (isset($seen[$token])) {
                throw new \RuntimeException('The Server sent the same page of the history twice.');
            }
            $seen[$token] = true;
            $next = $page($token);
            array_push($events, ...self::events($next));
            $token = self::nextToken($next);
        }
        while ($end !== null && self::last($events) > $end) {
            array_pop($events);
        }

        return $events;
    }

    /**
     * Refuses a history that ends too early or has a gap. A replay of it could give a wrong answer.
     *
     * @param list<array<string, mixed>> $events
     */
    public static function assertWhole(array $events, ?int $end): void
    {
        if ($end === null) {
            return;
        }
        foreach ($events as $index => $event) {
            if (($event['sequence'] ?? null) !== $index + 1) {
                throw new \RuntimeException(sprintf('The history of this run has a gap: event %d is missing.', $index + 1));
            }
        }
        if (count($events) < $end) {
            throw new \RuntimeException(sprintf('The history of this run is incomplete: it ends with event %d instead of %d.', count($events), $end));
        }
    }

    /** @param array<string, mixed> $page */
    public static function nextToken(array $page): ?string
    {
        $token = $page['next_history_page_token'] ?? null;
        if ($token !== null && (!is_string($token) || trim($token) === '')) {
            throw new \RuntimeException('A page of the history has a malformed token.');
        }

        return $token;
    }

    /**
     * @param array<string, mixed> $page
     * @return list<array<string, mixed>>
     */
    private static function events(array $page): array
    {
        $events = $page['history_events'] ?? null;
        if (!is_array($events) || !array_is_list($events)
            || array_filter($events, static fn (mixed $event): bool => !is_array($event) || array_is_list($event)) !== []) {
            throw new \RuntimeException('A page of the history has no list of events.');
        }

        return $events;
    }

    /** @param list<array<string, mixed>> $events */
    private static function last(array $events): int
    {
        $sequence = $events === [] ? null : $events[array_key_last($events)]['sequence'] ?? null;

        return is_int($sequence) ? $sequence : 0;
    }
}
