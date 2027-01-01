<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DateTimeZone;

/**
 * @internal The time in the workflow: when its last wait ended, as history has it, so every replay reads the same.
 * A call that waits for nothing leaves the time as it is, and it never goes back.
 */
final class BusinessReplayClock
{
    private ?DateTimeImmutable $time;
    private bool $active = false;

    /** @param mixed $startedAt when the run started, as the Server says it with the task */
    public function __construct(mixed $startedAt)
    {
        $this->time = self::instant($startedAt);
    }

    /** Null if the Server has not said it yet: a replay ahead of the task predicts an event that has no time. */
    public function time(): ?DateTimeImmutable
    {
        return $this->time;
    }

    /** @param array<string, mixed>|null $event the event that ended a wait */
    public function waitEnded(?array $event): void
    {
        // The code after a local activity has run already when the Server records the activity.
        if (($event['payload']['execution_mode'] ?? null) !== 'local') {
            $this->advanceTo(self::timeOf($event));
        }
    }

    /** @param mixed $at when the task began that found the condition of a wait true */
    public function waitEndedInTask(mixed $at): void
    {
        $this->advanceTo(self::instant($at));
    }

    /** @param array<string, mixed>|null $event */
    public static function timeOf(?array $event): ?DateTimeImmutable
    {
        return self::instant($event['payload']['reused_recorded_at'] // A redriven run took the step over from an earlier one.
            ?? $event['payload']['resolved_at'] // The condition was found true when this task began.
            ?? $event['timestamp'] ?? $event['recorded_at'] ?? null);
    }

    /** Whether the workflow runs now, and not just its `finally` blocks because the replay has ended. */
    public function runs(): bool
    {
        return $this->active;
    }

    /**
     * @template TResult
     * @param callable(): TResult $callback
     * @return TResult
     */
    public function invoke(callable $callback): mixed
    {
        $this->active = true;
        try {
            return $callback();
        } finally {
            $this->active = false;
        }
    }

    private function advanceTo(?DateTimeImmutable $time): void
    {
        $this->time = $time === null ? null : max($time, $this->time);
    }

    private static function instant(mixed $value): ?DateTimeImmutable
    {
        return is_string($value) ? (new DateTimeImmutable($value))->setTimezone(new DateTimeZone('UTC')) : null;
    }
}
