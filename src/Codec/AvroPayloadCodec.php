<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use DurableWorkflow\Exception\CodecException;
use InvalidArgumentException;
use Throwable;

/**
 * Fixed durable_workflow.protocol.Value codec using Avro single-object encoding.
 *
 * A payload is bounded, with the same defaults in every Durable Workflow SDK.
 * One payload may decode to at most `$maxValues` values (1,048,576 by
 * default): the top-level value, every array item, every map value and every
 * map key each count once. A payload over the limit is refused with
 * `avro_value_limit_exceeded`. Arrays and maps may nest at most `$maxDepth`
 * levels (1,024 by default, the most allowed); a deeper payload is refused
 * with `invalid_payload_framing`. An array or map block that declares more
 * items than the bytes left in the payload is refused with
 * `avro_block_count_exceeds_input` before anything is allocated. Every
 * refusal is a CodecException whose message starts with its code.
 *
 * Encoding keeps the same two limits, so a worker never sends a value that it
 * can't read back from history. That refusal starts with
 * `avro_value_encode_failed`, like every other value that can't be encoded.
 */
final class AvroPayloadCodec implements PayloadCodec
{
    /** The default limit on the values one payload decodes to. */
    public const DEFAULT_MAX_VALUES = 1_048_576;

    /** The default, and highest, nesting limit for arrays and maps. */
    public const MAX_DEPTH = 1024;

    public const SINGLE_OBJECT_MAGIC = "\xC3\x01";
    public const VALUE_SCHEMA_FINGERPRINT_HEX = 'e2a33dff55802237';
    public const VALUE_SCHEMA_FINGERPRINT = "\xE2\xA3\x3D\xFF\x55\x80\x22\x37";
    public const VALUE_SCHEMA_JSON = '{"type":"record","name":"Value","namespace":"durable_workflow.protocol","fields":[{"name":"value","type":["null",{"type":"record","name":"BooleanValue","fields":[{"name":"boolean","type":"boolean"}]},{"type":"record","name":"LongValue","fields":[{"name":"long","type":"long"}]},{"type":"record","name":"DoubleValue","fields":[{"name":"double","type":"double"}]},{"type":"record","name":"BytesValue","fields":[{"name":"bytes","type":"bytes"}]},{"type":"record","name":"StringValue","fields":[{"name":"string","type":"string"}]},{"type":"record","name":"ArrayValue","fields":[{"name":"items","type":{"type":"array","items":"Value"}}]},{"type":"record","name":"MapValue","fields":[{"name":"entries","type":{"type":"map","values":"Value"}}]}]}]}';

    /**
     * @param int $maxValues The most values one payload may hold. Raise it
     *     for payloads with larger arrays or maps.
     * @param int $maxDepth The deepest nesting of arrays and maps a payload may
     *     have, from 1 to 1,024. Setting 64 matches the Server's Avro JSON bound.
     *     Lowering either limit also refuses payloads already recorded in
     *     workflow histories, so check what your workflows have stored first.
     */
    public function __construct(
        public readonly int $maxValues = self::DEFAULT_MAX_VALUES,
        public readonly int $maxDepth = self::MAX_DEPTH,
    ) {
        if ($maxValues < 1) {
            throw new InvalidArgumentException('The Avro value limit must be at least 1.');
        }
        if ($maxDepth < 1 || $maxDepth > self::MAX_DEPTH) {
            throw new InvalidArgumentException(sprintf(
                'The Avro depth limit must be between 1 and %d.',
                self::MAX_DEPTH,
            ));
        }
    }

    public function name(): string
    {
        return 'avro';
    }

    public function encode(mixed $value): string
    {
        return self::write($value, $this->maxValues, $this->maxDepth);
    }

    public function decode(string $blob): mixed
    {
        return self::read($blob, $this->maxValues, $this->maxDepth);
    }

    /** @internal One base64 single-object frame of the value. */
    public static function write(mixed $value, int $maxValues = PHP_INT_MAX, int $maxDepth = PHP_INT_MAX): string
    {
        try {
            $writer = new ValueWriter($maxValues, $maxDepth);
            $writer->value($value);

            return base64_encode(self::SINGLE_OBJECT_MAGIC . self::VALUE_SCHEMA_FINGERPRINT . $writer->written());
        } catch (Throwable $exception) {
            throw new CodecException('avro_value_encode_failed: ' . $exception->getMessage(), $exception);
        }
    }

    /**
     * @internal The value of one base64 single-object frame.
     *
     * @throws CodecException for a frame that is not exactly one plain Value,
     *     or one over the decode limits
     */
    public static function read(string $blob, int $maxValues = self::DEFAULT_MAX_VALUES, int $maxDepth = self::MAX_DEPTH): mixed
    {
        $bytes = base64_decode($blob, true);
        if ($bytes !== false && self::looksLikeJsonDocument($bytes)) {
            throw new CodecException(
                'unsupported_payload_codec: raw JSON workflow payloads are not supported by Durable Workflow 2.0; use codec="avro" with the fixed Avro Value schema and single-object framing. JSON remains the HTTP document transport, not a workflow payload codec.',
            );
        }
        // Strict base64_decode() still skips whitespace, accepts missing padding
        // and ignores padding bits; a blob is only the canonical text of its bytes.
        if ($bytes === false || base64_encode($bytes) !== $blob
            || strlen($bytes) < 10 || ! str_starts_with($bytes, self::SINGLE_OBJECT_MAGIC)) {
            throw new CodecException(
                'invalid_payload_framing: expected strict base64 Avro single-object bytes beginning c301.',
            );
        }

        $fingerprint = substr($bytes, 2, 8);
        if ($fingerprint !== self::VALUE_SCHEMA_FINGERPRINT) {
            throw new CodecException(sprintf(
                'unsupported_payload_schema: unknown CRC-64-AVRO fingerprint %s.',
                bin2hex($fingerprint),
            ));
        }

        return (new ValueReader(substr($bytes, 10), $maxValues, $maxDepth))->read();
    }

    /**
     * @internal Re-encode one frame with every map's entries in UTF-8 key order.
     *
     * Avro maps carry no order. Native 3.53.0 to 3.56.0 store a payload they
     * received as Avro JSON with canonical (sorted) map entries, while this
     * codec writes PHP insertion order (later Servers keep the writer's order,
     * server#1794). Replay compares two encodings of the same value through
     * this form, so map order never reads as a change.
     *
     * The blob is always the SDK's own encoding of a value it already holds,
     * so it is read without the decode limits.
     */
    public static function canonicalize(string $blob): string
    {
        return self::write(self::inKeyOrder(self::read($blob, PHP_INT_MAX, PHP_INT_MAX)));
    }

    private static function inKeyOrder(mixed $value): mixed
    {
        if (! is_array($value) && ! $value instanceof AvroMapValue) {
            return $value;
        }
        if (is_array($value) && array_is_list($value)) {
            return array_map(self::inKeyOrder(...), $value);
        }
        $pairs = [];
        foreach ($value as $key => $item) {
            $pairs[] = [(string) $key, self::inKeyOrder($item)];
        }
        usort($pairs, static fn (array $left, array $right): int => strcmp($left[0], $right[0]));

        return AvroMapValue::fromPairs($pairs);
    }

    private static function looksLikeJsonDocument(string $bytes): bool
    {
        $document = trim($bytes);
        if ($document === '') {
            return false;
        }

        try {
            json_decode($document, true, flags: JSON_THROW_ON_ERROR);

            return true;
        } catch (Throwable) {
            return false;
        }
    }

    /** @return array{codec: string, blob: string} */
    public function envelope(mixed $value): array
    {
        return ['codec' => $this->name(), 'blob' => $this->encode($value)];
    }

    /** @param array{codec?: mixed, blob?: mixed}|string|null $envelope */
    public function decodeEnvelope(array|string|null $envelope): mixed
    {
        if ($envelope === null) {
            return null;
        }
        if (is_string($envelope)) {
            return $this->decode($envelope);
        }
        if (($envelope['codec'] ?? $this->name()) !== $this->name()) {
            throw new CodecException(
                'unsupported_payload_codec: Durable Workflow 2.0 accepts only codec="avro" with the fixed Avro Value schema and single-object framing. JSON remains the HTTP document transport, not a workflow payload codec.',
            );
        }
        if (! isset($envelope['blob']) || ! is_string($envelope['blob'])) {
            throw new CodecException('Avro payload envelope is missing its string blob field.');
        }

        return $this->decode($envelope['blob']);
    }
}
