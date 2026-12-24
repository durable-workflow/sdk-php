<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

use DurableWorkflow\Exception\TransportException;
use DateTimeImmutable;

/** @internal A monotonic budget shared by the requests of one operation. */
final class RequestBudget
{
    private float $deadline;
    private readonly float $monotonicStart;
    private readonly float $wallStart;

    public function __construct(int $seconds, private ?float $authorityDeadline = null)
    {
        if ($seconds < 1 || $seconds > 65) {
            throw new \InvalidArgumentException('A worker request budget must be from 1 through 65 seconds.');
        }
        if ($authorityDeadline !== null && !is_finite($authorityDeadline)) {
            throw new \InvalidArgumentException('An authority deadline must be a finite monotonic timestamp.');
        }
        $this->monotonicStart = hrtime(true) / 1e9;
        $this->wallStart = (float) (new DateTimeImmutable())->format('U.u');
        $this->deadline = min($this->monotonicStart + $seconds, $authorityDeadline ?? INF);
    }

    /** Retain this budget's original clock while accepting a stricter authority ceiling. */
    public function restrictAuthorityDeadline(float $deadline): void
    {
        if (!is_finite($deadline)) {
            throw new \InvalidArgumentException('An authority deadline must be a finite monotonic timestamp.');
        }
        $this->authorityDeadline = min($deadline, $this->authorityDeadline ?? INF);
        $this->deadline = min($this->deadline, $this->authorityDeadline);
    }

    /** Cap a sub-operation without replacing the caller's original I/O or authority clock. */
    public function restrictRequestDuration(int $seconds): void
    {
        if ($seconds < 1 || $seconds > 65) {
            throw new \InvalidArgumentException('A worker request budget must be from 1 through 65 seconds.');
        }
        $this->deadline = min($this->deadline, hrtime(true) / 1e9 + $seconds);
    }

    /** Use the original clock mapping, including for authority learned during I/O. */
    public function restrictWallAuthorityDeadline(DateTimeImmutable $deadline): void
    {
        $this->restrictAuthorityDeadline($this->monotonicStart + (float) $deadline->format('U.u') - $this->wallStart);
    }

    /** More time for a repeated request, under the same authority. */
    public function renewed(int $seconds): self
    {
        return new self($seconds, $this->authorityDeadline);
    }

    public function remainingSeconds(): int
    {
        $remaining = $this->deadline - hrtime(true) / 1e9;
        if ($remaining <= 0 || ($this->authorityDeadline !== null && $remaining < 1)) {
            // Idle I/O can retry with backoff. A task or cleanup authority
            // ceiling must remain terminal for this original budget.
            throw new TransportException('The request time budget expired.',
                transientConnectionFailure: $this->authorityDeadline === null);
        }

        // Transport timeouts use whole seconds. A final budget check rejects
        // replies that arrive during the last rounded-up fraction of a second.
        return (int) ($this->authorityDeadline === null ? ceil($remaining) : floor($remaining));
    }

    /** Whether only the time for the requests ran out, while the authority they act under still stands. */
    public function endedBeforeItsAuthority(): bool
    {
        $now = hrtime(true) / 1e9;

        return $this->deadline - $now < 1 && ($this->authorityDeadline ?? INF) - $now >= 1;
    }
}
