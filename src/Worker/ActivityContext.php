<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\ActivityCodecError;
use DurableWorkflow\Exception\ActivityHeartbeatResumeUnavailable;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Transport\JsonMaps;
use Closure;
use Throwable;

/** Activity attempt metadata and heartbeat/cancellation support. */
final class ActivityContext
{
    /** How deep the details of a heartbeat may nest, the same in every SDK. The details themselves are the first level. */
    public const MAX_HEARTBEAT_DEPTH = 16;

    public readonly ActivityRetryInfo $retryInfo;
    /** Original workflow_id from the public claim, or known parent local task. */
    public readonly ?string $workflowId;
    /** Original run_id from the public claim; unavailable legacy identity stays null. */
    public readonly ?string $runId;
    /** Logical execution from the claim, never inferred from task/attempt identity. */
    public readonly ?string $activityExecutionId;
    private readonly ActivityHeartbeatResume $heartbeatResume;

    /**
     * @param (Closure(array<array-key, mixed>): array<string, mixed>)|null $heartbeatRequest
     * @param array<string, mixed> $taskMetadata Received claim metadata; omitted for Server-free tests.
     * @param ActivityHeartbeatResume|null $heartbeatResume @internal Negotiated claim state; null is unavailable.
     */
    public function __construct(
        private readonly Client $client,
        public readonly string $taskId,
        public readonly string $activityAttemptId,
        public readonly string $leaseOwner,
        public readonly string $activityType,
        public readonly int $attemptNumber,
        private readonly ?Closure $localHeartbeat = null,
        private readonly ?Closure $heartbeatRequest = null,
        array $taskMetadata = [],
        ?ActivityHeartbeatResume $heartbeatResume = null,
    ) {
        $this->retryInfo = ActivityRetryInfo::fromTask($attemptNumber, $taskMetadata);
        $this->heartbeatResume = $heartbeatResume ?? ActivityHeartbeatResume::unavailable();
        // Public claim keys take precedence, including explicit null. Retain the
        // internal-name aliases used by local parents and 3.6.0 constructor callers.
        $this->workflowId = self::receivedIdentity(array_key_exists('workflow_id', $taskMetadata)
            ? $taskMetadata['workflow_id'] : ($taskMetadata['workflow_instance_id'] ?? null));
        $this->runId = self::receivedIdentity(array_key_exists('run_id', $taskMetadata)
            ? $taskMetadata['run_id'] : ($taskMetadata['workflow_run_id'] ?? null));
        $this->activityExecutionId = self::receivedIdentity($taskMetadata['activity_execution_id'] ?? null);
    }

    /** The negotiated heartbeat-resume contract version, or null when unavailable. Not a write sequence. */
    public function heartbeatResumeVersion(): ?int
    {
        return $this->heartbeatResume->available ? 1 : null;
    }

    /**
     * The acknowledged checkpoint received with this claim, or null when the
     * supported claim has none.
     *
     * Throws for an older or nonparticipating Server, local activities and
     * Server-free tests, which never invent an empty checkpoint. Heartbeats
     * sent by this attempt never change the received snapshot.
     *
     * @throws ActivityHeartbeatResumeUnavailable
     */
    public function lastHeartbeatCheckpoint(): ?ActivityHeartbeatCheckpoint
    {
        return $this->heartbeatResume->checkpoint();
    }

    /**
     * The acknowledged details from {@see lastHeartbeatCheckpoint()}, or null without a checkpoint.
     *
     * @throws ActivityHeartbeatResumeUnavailable
     */
    public function lastHeartbeatDetails(): mixed
    {
        return $this->lastHeartbeatCheckpoint()?->details();
    }

    /**
     * The original RFC 3339 acknowledgement time, or null without a checkpoint.
     *
     * @throws ActivityHeartbeatResumeUnavailable
     */
    public function lastHeartbeatAt(): ?string
    {
        return $this->lastHeartbeatCheckpoint()?->acknowledgedAt;
    }

    private static function receivedIdentity(mixed $value): ?string
    {
        return is_string($value) && $value !== '' ? $value : null;
    }

    /**
     * @param array<array-key, mixed> $details
     * @throws ActivityCodecError if the details can't be encoded, nest too deep or are refused by the Server for good; nothing is recorded then
     */
    public function heartbeat(array $details = []): void
    {
        try {
            $this->client->payloadCodec()->encode($details);
            $json = JsonDocument::encode(JsonMaps::encodable($details));
        } catch (Throwable $error) {
            throw new ActivityCodecError(UnencodableStep::ofHeartbeat($error));
        }
        json_decode($json, false, self::MAX_HEARTBEAT_DEPTH + 1); // PHP counts the value inside the last level, too.
        if (json_last_error() === JSON_ERROR_DEPTH) {
            throw new ActivityCodecError(sprintf("The heartbeat's details can't be sent, because they nest more than %d levels deep.", self::MAX_HEARTBEAT_DEPTH));
        }
        if ($this->localHeartbeat !== null) {
            self::assertDetailsAccepted(($this->localHeartbeat)($details));

            return;
        }

        try {
            $response = $this->heartbeatRequest !== null
                ? ($this->heartbeatRequest)($details)
                : $this->client->heartbeatActivityTask(
                    $this->taskId,
                    $this->activityAttemptId,
                    $this->leaseOwner,
                    $details,
                );
        } catch (WorkflowClaimRevoked $error) {
            if ($error->reason === ActivityLeaseAuthority::CANCELLED) {
                throw new ActivityCancelled('The server requested activity cancellation.', previous: $error);
            }
            throw $error;
        }
        self::assertDetailsAccepted($response);
        if (($response['cancel_requested'] ?? false) === true || ($response['can_continue'] ?? true) === false) {
            throw new ActivityCancelled('The server requested activity cancellation.');
        }
    }

    /**
     * @internal What `heartbeat()` gets in place of an answer if the Server refuses the details for good. As a value it
     * also reaches an activity in a process of its own. Null if the refusal isn't about the details.
     *
     * @param array<array-key, mixed> $details
     * @return array{details_refused: string}|null
     */
    public static function detailsRefused(ServerException $error, array $details): ?array
    {
        return $details !== [] && in_array($error->status, [413, 422], true) ? ['details_refused' => $error->getMessage()] : null;
    }

    private static function assertDetailsAccepted(mixed $response): void
    {
        if (is_array($response) && is_string($response['details_refused'] ?? null)) {
            throw new ActivityCodecError("The Server refuses the heartbeat's details: ".$response['details_refused']);
        }
    }
}
