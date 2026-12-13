<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * A recorded SDK behaviour flag that this SDK version does not know is
 * effective in the history being replayed. Raised before any workflow code
 * runs for the first affected logical turn.
 */
final class UnsupportedSdkBehaviorFlag extends DurableWorkflowException
{
    public const REASON = 'unsupported_sdk_behavior_flag';

    public readonly string $reason;

    public function __construct(
        public readonly string $flagId,
        public readonly int $turnSequence,
    ) {
        $this->reason = self::REASON;
        parent::__construct(sprintf(
            'replay failed: %s %s is effective from logical turn %d, and this PHP SDK does not know it.',
            self::REASON, json_encode($flagId, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE) ?: $flagId, $turnSequence,
        ));
    }
}
