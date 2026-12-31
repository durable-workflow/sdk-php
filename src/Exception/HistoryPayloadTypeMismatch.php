<?php

declare(strict_types=1);

namespace DurableWorkflow\Exception;

/**
 * A committed history payload cannot be read by this worker: a signal or update
 * input, an activity, child-workflow or side-effect result whose bytes do not
 * decode, whose value does not match the declared kind, or whose external
 * object does not match its recorded SHA-256.
 *
 * The workflow task faults with reason payload_type_mismatch at the event's
 * history sequence, without blocking replay or failing the workflow, so a
 * compatible worker or a restored external object can continue the same run.
 * Workflow code cannot catch it. The message and the codec error are fixed and
 * never name the workflow, the message or its value.
 *
 * A new signal that doesn't fit is an {@see InvalidSignalArguments} instead.
 */
class HistoryPayloadTypeMismatch extends DurableWorkflowException
{
    public const REASON = 'payload_type_mismatch';

    /** A valid value whose kind differs from the kind the workflow declared. */
    public const VALUE_KIND_MISMATCH = 'value_kind_mismatch';

    /** An external payload whose bytes differ from the SHA-256 recorded in history. */
    public const EXTERNAL_PAYLOAD_SHA256_MISMATCH = 'external_payload_sha256_mismatch';

    /** Bytes this worker cannot decode or open, such as another codec or a missing protection key. */
    public const PAYLOAD_DECODE_FAILED = 'payload_decode_failed';

    public readonly string $codecError;

    public function __construct(
        public readonly string $event,
        public readonly ?int $sequence,
        string $codecError = self::PAYLOAD_DECODE_FAILED,
    ) {
        $this->codecError = self::normalizeCodecError($codecError) ?? self::PAYLOAD_DECODE_FAILED;
        parent::__construct(sprintf(
            '%s payload at history sequence %s could not be decoded by this worker.',
            $event,
            $sequence === null ? 'unknown' : (string) $sequence,
        ));
    }

    /** @internal A recorded value whose external object couldn't be read, for the reason the marker in history gives. */
    public static function external(string $reason, string $event, ?int $sequence): self
    {
        return $reason === self::EXTERNAL_PAYLOAD_SHA256_MISMATCH ? new self($event, $sequence, $reason)
            : new HistoryPayloadMissing($event, $sequence, $reason);
    }

    /** @internal Only portable, value-free codes may appear in task failure reports. */
    public static function normalizeCodecError(?string $codecError): ?string
    {
        return match ($codecError) {
            self::VALUE_KIND_MISMATCH, self::EXTERNAL_PAYLOAD_SHA256_MISMATCH, self::PAYLOAD_DECODE_FAILED => $codecError,
            default => null,
        };
    }
}
