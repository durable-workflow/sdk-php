<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use LogicException;

/** @internal Advances only when replay consumes a committed blocking boundary. */
final class CancellationReplayClock
{
    private ?DateTimeImmutable $time = null;

    /** @param array<string, mixed>|null $event */
    public function observe(?array $event): void
    {
        $time = BusinessReplayClock::timeOf($event);
        $this->time = $time === null ? null : max($time, $this->time);
    }

    public function time(): DateTimeImmutable
    {
        return $this->time ?? throw new LogicException('Cancellation remaining() requires a valid timestamp at the replayed boundary.');
    }
}
