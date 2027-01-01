<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;

/** @internal The time for a cancellation's remaining(). Unlike the workflow's time, it also counts a local activity of the cleanup. */
final class CancellationReplayClock
{
    private ?DateTimeImmutable $time = null;

    /** @param array<string, mixed>|null $event */
    public function observe(?array $event): void
    {
        $time = BusinessReplayClock::timeOf($event);
        $this->time = $time === null ? null : max($time, $this->time);
    }

    public function time(): ?DateTimeImmutable
    {
        return $this->time;
    }
}
