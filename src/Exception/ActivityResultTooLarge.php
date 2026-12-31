<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * An activity's result exceeds what the Server accepts, even after the Worker
 * read the Server's current payload policy again. The attempt is reported as a
 * non-retryable failure: running it again would compute the same result.
 */
final class ActivityResultTooLarge extends ActivityFailure
{
    /** `failure.type` on the wire, the same in every SDK. */
    public const FAILURE_TYPE = 'ActivityResultTooLarge';

    public function __construct(string $why)
    {
        parent::__construct(self::FAILURE_TYPE, "The activity's result is too large: ".$why, nonRetryable: true);
    }

    /** A size refusal of an activity result: the Server's 413, or an encoding the policy cannot carry. */
    public static function matches(\Throwable $error): bool
    {
        return $error instanceof ServerException && ($error->details['limit_kind'] ?? null) !== 'workflow_task_completion_bytes'
            && $error->status === 413 && in_array($error->reason, ['payload_too_large', 'external_payload_oversized'], true);
    }

    /** @internal */
    public static function refused(ServerException $refusal): self
    {
        return new self(preg_replace('/^The value is too large: /', '', $refusal->getMessage()) ?? $refusal->getMessage());
    }
}
