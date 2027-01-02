<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;

/**
 * @internal The Server's time: what its last answer said, plus the time since that answer arrived. This machine's own date plays no part,
 * because it can be ahead or behind. Nor does another Server's: the end of a lease or of a cleanup counts from the answer that named it first.
 */
final class ServerClock
{
    /** The Server's Unix time at the zero point of this machine's monotonic clock. */
    private ?float $zero = null;
    /** @var array<string, float> what the last answers named, in monotonic seconds */
    private array $ends = [];

    /** @param array<string, mixed> $answer */
    public function observe(array $answer): void
    {
        $task = is_array($answer['task'] ?? null) ? $answer['task'] : [];
        $time = self::seconds($answer['server_time'] ?? $task['server_time'] ?? null);
        if ($time !== null) {
            $this->zero = $time - hrtime(true) / 1e9;
        }
        foreach ([$task['lease_expires_at'] ?? null, $task['cancellation_request']['cleanup_deadline_at'] ?? null,
            $answer['cancellation_request']['cleanup_deadline_at'] ?? null] as $named) {
            $end = self::seconds($named);
            if ($end !== null && $this->zero !== null && !isset($this->ends[$named])) {
                $this->ends = array_slice([...$this->ends, $named => $end - $this->zero], -4);
            }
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
        $end = $this->ends[$time] ?? null;
        $seconds = self::seconds($time);
        if ($end === null && $seconds !== null && $this->zero !== null) {
            $end = $seconds - $this->zero;
        }

        return $end === null ? null : $end - hrtime(true) / 1e9;
    }

    private static function seconds(mixed $time): ?float
    {
        $date = is_string($time) ? date_create_immutable($time) : false;

        return $date === false ? null : (float) $date->format('U.u');
    }
}
