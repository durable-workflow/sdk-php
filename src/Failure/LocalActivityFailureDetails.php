<?php

declare(strict_types=1);

namespace DurableWorkflow\Failure;

use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Transport\JsonDocument;
use JsonException;

/** @internal Negotiate and bound the inline envelope before workflow code observes it. */
final class LocalActivityFailureDetails
{
    public static function limit(mixed $serverCapabilities): ?int
    {
        $capability = is_array($serverCapabilities)
            ? ($serverCapabilities['local_activities']['command']['failure_details'] ?? null)
            : null;
        $maximum = is_array($capability) && ($capability['version'] ?? null) === 1
            ? ($capability['max_envelope_bytes'] ?? null)
            : null;

        return is_int($maximum) && $maximum > 0 ? min($maximum, FailureReportLimits::METADATA_BYTES) : null;
    }

    /**
     * @param array<array-key, mixed>|null $details
     * @return array{codec: 'avro', blob: string}|null
     */
    public static function encode(PayloadCodec $codec, ?array $details, int $maximum): ?array
    {
        if ($details === null || $codec->name() !== 'avro') {
            return null;
        }
        try {
            $envelope = $codec->envelope($details);
        } catch (CodecException) {
            return null;
        }

        return self::fits($envelope, $maximum) ? $envelope : null;
    }

    /** @phpstan-assert-if-true array{codec: 'avro', blob: string} $envelope */
    public static function fits(mixed $envelope, int $maximum): bool
    {
        if (!is_array($envelope) || count($envelope) !== 2 || ($envelope['codec'] ?? null) !== 'avro'
            || !is_string($envelope['blob'] ?? null)) {
            return false;
        }
        try {
            return JsonDocument::size($envelope) <= $maximum;
        } catch (JsonException) {
            return false;
        }
    }
}
