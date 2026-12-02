<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/** An activity reached a terminal timeout. */
final class ActivityTimedOut extends ActivityFailed
{
    /** Older histories may omit the timeout kind. */
    public readonly ?ActivityTimeoutKind $timeoutKind;

    /** @param array<string, mixed>|null $failure */
    public function __construct(
        string $message,
        ?string $activityType = null,
        ?string $failureType = null,
        bool $nonRetryable = false,
        ?array $failure = null,
        ?string $historyEventType = 'ActivityTimedOut',
    ) {
        parent::__construct($message, $activityType, $failureType, $nonRetryable, $failure, $historyEventType);

        $kind = $failure['timeout_kind'] ?? null;
        $this->timeoutKind = is_string($kind) ? ActivityTimeoutKind::tryFrom($kind) : null;
    }
}
