<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;

/**
 * @internal The Server's time: what its last answer said, plus the time since that answer arrived. This machine's own date plays no part,
 * because it can be ahead or behind.
 */
final class ServerClock
{
    /** The Server's Unix time at the zero point of this machine's monotonic clock. */
    private ?float $zero = null;

    /** @param array<string, mixed> $answer */
    public function observe(array $answer): void
    {
        $time = self::seconds($answer['server_time'] ?? $answer['task']['server_time'] ?? null);
        if ($time !== null) {
            $this->zero = $time - hrtime(true) / 1e9;
        }
    }

    /** Null before the first answer with a time. */
    public function now(): ?DateTimeImmutable
    {
        return $this->zero === null ? null : new DateTimeImmutable(sprintf('@%.6F', $this->zero + hrtime(true) / 1e9));
    }

    /** How long it is until a time that the Server named. Null before the first answer with a time. */
    public function secondsUntil(string $time): ?float
    {
        $time = self::seconds($time);

        return $time === null || $this->zero === null ? null : $time - $this->zero - hrtime(true) / 1e9;
    }

    private static function seconds(mixed $time): ?float
    {
        $date = is_string($time) ? date_create_immutable($time) : false;

        return $date === false ? null : (float) $date->format('U.u');
    }
}
