<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use DurableWorkflow\Exception\CodecException;
use JsonException;

/**
 * @internal Avro JSON form of the fixed durable_workflow.protocol.Value schema (server#1598).
 *
 * Binary single-object Avro stays the SDK's payload codec. A Client built with
 * `avroJson: true` may send a payload as `{"codec": "avro-json", "value": <datum>}`
 * where the Server advertises it, and may receive one. This class converts one
 * payload between the two forms:
 *
 * - {@see self::blobToDatum()} turns a base64 binary frame into an Avro JSON datum;
 * - {@see self::transcode()} reads Avro JSON text the way the Server does and
 *   returns its base64 frame;
 * - {@see self::datumToBlob()} does the same for a datum `json_decode()` already parsed.
 *
 * Map order is kept both ways (server#1794): a frame's map entries become
 * Avro JSON members in entry order, and Avro JSON members become map entries
 * in the order they arrived, at every depth. So a frame converted to Avro JSON
 * and back is the same frame, and an Avro JSON answer converts to the bytes the
 * Server stored. The frame writes an exact signed 64-bit `long`, a finite
 * `double` that keeps `-0.0`, and `bytes` as code points U+0000 to U+00FF. The
 * double/long choice always follows the union branch, never PHP's number type.
 * The conversions are checked against the Server's shared vectors
 * (`avro-json-value-v2.json`).
 */
final class AvroJsonCodec
{
    public const CODEC = 'avro-json';
    public const BINARY_CODEC = 'avro';
    public const MAX_DEPTH = 64;
    public const MAX_VALUES = 16_384;

    private const NAMESPACE = 'durable_workflow.protocol.';
    /** Union branch name => its record's only field. */
    private const BRANCHES = [
        'durable_workflow.protocol.BooleanValue' => 'boolean',
        'durable_workflow.protocol.LongValue' => 'long',
        'durable_workflow.protocol.DoubleValue' => 'double',
        'durable_workflow.protocol.BytesValue' => 'bytes',
        'durable_workflow.protocol.StringValue' => 'string',
        'durable_workflow.protocol.ArrayValue' => 'items',
        'durable_workflow.protocol.MapValue' => 'entries',
    ];
    private const FIELD_BRANCHES = [
        'boolean' => 'BooleanValue',
        'long' => 'LongValue',
        'double' => 'DoubleValue',
        'bytes' => 'BytesValue',
        'string' => 'StringValue',
        'items' => 'ArrayValue',
        'entries' => 'MapValue',
    ];
    private const WHITESPACE = " \t\n\r";
    private const NUMBER_CHARACTERS = '0123456789+-.eE';
    private const JSON_NUMBER = '/\A-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\z/';
    private const LONG = '/\A-?(?:0|[1-9][0-9]*)\z/';

    private string $text = '';
    private int $position = 0;
    private int $valuesLeft = self::MAX_VALUES;

    private function __construct()
    {
    }

    /** Whether `$value` is exactly an inline `{"codec": "avro", "blob": string}` envelope. */
    public static function isBinaryEnvelope(mixed $value): bool
    {
        return is_array($value) && count($value) === 2
            && ($value['codec'] ?? null) === self::BINARY_CODEC && is_string($value['blob'] ?? null);
    }

    // Binary -> Avro JSON ------------------------------------------------------

    /**
     * Return the Avro JSON datum of one base64 binary Value frame.
     *
     * Maps are `stdClass` objects with their members in the frame's entry
     * order, so `json_encode()` writes them as JSON objects, in that order,
     * even when empty or numeric.
     * Throws for a frame that is not one complete plain Value (including a
     * protected frame), a non-finite double, or a Value over the Server's depth
     * or count bounds. A caller then keeps the binary envelope.
     *
     * @return array{value: mixed}
     * @throws AvroJsonException|CodecException
     */
    public static function blobToDatum(string $blob): array
    {
        $remaining = self::MAX_VALUES;

        return self::jsonDatum(AvroPayloadCodec::decodeValueDatum($blob), 0, $remaining);
    }

    /** @return array{value: mixed} */
    private static function jsonDatum(mixed $datum, int $depth, int &$remaining): array
    {
        if ($depth > self::MAX_DEPTH) {
            throw new AvroJsonException('depth_limit');
        }
        if (--$remaining < 0) {
            throw new AvroJsonException('value_limit');
        }
        if (!is_array($datum) || !array_key_exists('value', $datum)) {
            throw new AvroJsonException('invalid_datum');
        }
        $branch = $datum['value'];
        if ($branch === null) {
            return ['value' => null];
        }
        if (!is_array($branch) || count($branch) !== 1) {
            throw new AvroJsonException('invalid_datum');
        }
        $field = array_key_first($branch);
        $value = $branch[$field];
        $converted = match ($field) {
            'boolean' => is_bool($value) ? $value : throw new AvroJsonException('invalid_datum'),
            'long' => is_int($value) ? $value : throw new AvroJsonException('invalid_long'),
            'double' => is_float($value) && is_finite($value) ? $value : throw new AvroJsonException('invalid_double'),
            'bytes' => is_string($value) ? self::bytesToCodePoints($value) : throw new AvroJsonException('invalid_datum'),
            'string' => is_string($value) && preg_match('//u', $value) === 1
                ? $value : throw new AvroJsonException('invalid_datum'),
            'items' => self::jsonItems($value, $depth + 1, $remaining),
            'entries' => self::jsonMap($value, $depth + 1, $remaining),
            default => throw new AvroJsonException('invalid_datum'),
        };

        return ['value' => [self::NAMESPACE.self::FIELD_BRANCHES[$field] => [$field => $converted]]];
    }

    /** @return list<array{value: mixed}> */
    private static function jsonItems(mixed $items, int $depth, int &$remaining): array
    {
        if (!is_array($items) || !array_is_list($items)) {
            throw new AvroJsonException('invalid_datum');
        }
        $converted = [];
        foreach ($items as $item) {
            $converted[] = self::jsonDatum($item, $depth, $remaining);
        }

        return $converted;
    }

    private static function jsonMap(mixed $entries, int $depth, int &$remaining): \stdClass
    {
        if (!is_array($entries)) {
            throw new AvroJsonException('invalid_datum');
        }
        $object = new \stdClass();
        foreach ($entries as $key => $item) {
            // A decimal key such as "7" is an integer array key; it is still the string key.
            $key = (string) $key;
            // PHP objects cannot hold a member name that starts with NUL; keep such a map binary.
            if (str_starts_with($key, "\0") || preg_match('//u', $key) !== 1) {
                throw new AvroJsonException('invalid_datum');
            }
            $object->{$key} = self::jsonDatum($item, $depth, $remaining);
        }

        return $object;
    }

    /** Avro JSON writes each byte as the code point with that number, U+0000 to U+00FF. */
    private static function bytesToCodePoints(string $bytes): string
    {
        return (string) preg_replace_callback('/[\x80-\xFF]/',
            static fn (array $byte): string => chr(0xC0 | (ord($byte[0]) >> 6)).chr(0x80 | (ord($byte[0]) & 0x3F)),
            $bytes);
    }

    // Avro JSON text -> binary -------------------------------------------------

    /**
     * Read one Avro JSON Value datum and return its base64 frame, maps in member order.
     *
     * This follows the Server's reader: one fixed-shape datum, JSON whitespace
     * only, duplicate names refused, an exact decimal `long`, a finite `double`
     * and `bytes` code points up to U+00FF.
     *
     * @throws AvroJsonException
     */
    public static function transcode(string $text, ?int $maxPayloadBytes = null): string
    {
        if ($maxPayloadBytes !== null && strlen($text) > $maxPayloadBytes) {
            throw new AvroJsonException('input_size');
        }
        if (preg_match('//u', $text) !== 1) {
            throw new AvroJsonException('invalid_datum');
        }
        $reader = new self();
        $reader->text = $text;
        $datum = $reader->value(0);
        if ($reader->peek() !== null) {
            throw new AvroJsonException('invalid_datum');
        }

        return self::encode($datum, $maxPayloadBytes);
    }

    /** @param array{value: mixed} $datum */
    private static function encode(array $datum, ?int $maxPayloadBytes): string
    {
        $blob = AvroPayloadCodec::encodeValueDatum($datum);
        if ($maxPayloadBytes !== null && strlen($blob) > $maxPayloadBytes) {
            throw new AvroJsonException('output_size');
        }

        return $blob;
    }

    /** @return array{value: mixed} */
    private function value(int $depth): array
    {
        if ($depth > self::MAX_DEPTH) {
            throw new AvroJsonException('depth_limit');
        }
        if ($this->valuesLeft === 0) {
            throw new AvroJsonException('value_limit');
        }
        --$this->valuesLeft;
        $this->expect('{');
        $this->field('value');
        if ($this->literal('null')) {
            $branch = null;
        } else {
            $branch = $this->branch($depth);
            $this->expect('}');
        }
        $this->expect('}');

        return ['value' => $branch];
    }

    /** @return array<string, mixed> */
    private function branch(int $depth): array
    {
        $this->expect('{');
        $field = self::BRANCHES[$this->string()] ?? null;
        if ($field === null) {
            throw new AvroJsonException('invalid_datum');
        }
        $this->expect(':');
        $this->expect('{');
        $this->field($field);
        $value = match ($field) {
            'boolean' => $this->literal('true') ? true
                : ($this->literal('false') ? false : throw new AvroJsonException('invalid_datum')),
            'long' => self::long($this->number()),
            'double' => self::double($this->number()),
            'bytes' => self::codePointsToBytes($this->string()),
            'string' => $this->string(),
            'items' => $this->items($depth + 1),
            default => $this->entries($depth + 1),
        };
        $this->expect('}');

        return [$field => $value];
    }

    /** @return list<array{value: mixed}> */
    private function items(int $depth): array
    {
        $this->expect('[');
        $items = [];
        if (!$this->take(']')) {
            while (true) {
                $items[] = $this->value($depth);
                if ($this->take(']')) {
                    break;
                }
                $this->expect(',');
            }
        }

        return $items;
    }

    private function entries(int $depth): AvroMapValue
    {
        $this->expect('{');
        $pairs = [];
        $seen = [];
        if (!$this->take('}')) {
            while (true) {
                $key = $this->string();
                if (isset($seen["\0".$key])) {
                    throw new AvroJsonException('duplicate_map_key');
                }
                $seen["\0".$key] = true;
                $this->expect(':');
                $pairs[] = [$key, $this->value($depth)];
                if ($this->take('}')) {
                    break;
                }
                $this->expect(',');
            }
        }

        return AvroMapValue::fromPairs($pairs);
    }

    private function field(string $expected): void
    {
        if ($this->string() !== $expected) {
            throw new AvroJsonException('invalid_datum');
        }
        $this->expect(':');
    }

    private function string(): string
    {
        if ($this->peek() !== '"') {
            throw new AvroJsonException('invalid_datum');
        }
        $length = strlen($this->text);
        $index = $this->position + 1;
        while (true) {
            $index += strcspn($this->text, '"\\', $index);
            if ($index >= $length) {
                throw new AvroJsonException('invalid_datum');
            }
            if ($this->text[$index] === '\\') {
                $index += 2;
                continue;
            }
            break;
        }
        $token = substr($this->text, $this->position, $index + 1 - $this->position);
        $this->position = $index + 1;
        try {
            $decoded = json_decode($token, false, 1, JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            throw new AvroJsonException('invalid_datum');
        }
        if (!is_string($decoded) || preg_match('//u', $decoded) !== 1) {
            throw new AvroJsonException('invalid_datum');
        }

        return $decoded;
    }

    private function number(): string
    {
        $this->skipWhitespace();
        $start = $this->position;
        $this->position += strspn($this->text, self::NUMBER_CHARACTERS, $start);

        return substr($this->text, $start, $this->position - $start);
    }

    private function skipWhitespace(): void
    {
        $this->position += strspn($this->text, self::WHITESPACE, $this->position);
    }

    private function peek(): ?string
    {
        $this->skipWhitespace();

        return $this->position < strlen($this->text) ? $this->text[$this->position] : null;
    }

    private function literal(string $literal): bool
    {
        $this->skipWhitespace();
        if (substr_compare($this->text, $literal, $this->position, strlen($literal)) === 0) {
            $this->position += strlen($literal);

            return true;
        }

        return false;
    }

    private function take(string $character): bool
    {
        if ($this->peek() === $character) {
            ++$this->position;

            return true;
        }

        return false;
    }

    private function expect(string $character): void
    {
        if (!$this->take($character)) {
            throw new AvroJsonException('invalid_datum');
        }
    }

    /** An exact decimal signed 64-bit integer, without a fraction, exponent or leading zero. */
    private static function long(string $token): int
    {
        if (preg_match(self::LONG, $token) !== 1) {
            throw new AvroJsonException('invalid_long');
        }
        $negative = $token[0] === '-';
        $digits = ltrim($negative ? substr($token, 1) : $token, '0');
        $limit = $negative ? '9223372036854775808' : '9223372036854775807';
        if (strlen($digits) > strlen($limit) || (strlen($digits) === strlen($limit) && strcmp($digits, $limit) > 0)) {
            throw new AvroJsonException('invalid_long');
        }

        return $negative && $digits === '9223372036854775808' ? PHP_INT_MIN : (int) $token;
    }

    private static function double(string $token): float
    {
        if (preg_match(self::JSON_NUMBER, $token) !== 1) {
            throw new AvroJsonException('invalid_double');
        }
        $value = (float) $token;
        if (!is_finite($value)) {
            throw new AvroJsonException('invalid_double');
        }

        return $value;
    }

    /** Avro JSON `bytes`: each code point U+0000 to U+00FF is one byte. */
    private static function codePointsToBytes(string $text): string
    {
        if (preg_match('//u', $text) !== 1) {
            throw new AvroJsonException('invalid_datum');
        }
        if (preg_match('/[^\x{0}-\x{FF}]/u', $text) === 1) {
            throw new AvroJsonException('invalid_bytes');
        }

        return (string) preg_replace_callback('/[\xC2\xC3][\x80-\xBF]/',
            static fn (array $pair): string => chr(((ord($pair[0][0]) & 0x1F) << 6) | (ord($pair[0][1]) & 0x3F)),
            $text);
    }

    // Parsed Avro JSON -> binary -----------------------------------------------

    /**
     * Return the base64 frame of a datum `json_decode()` already parsed, maps in member order.
     *
     * The response normalizer uses this on Server answers, which the transport
     * has already decoded: duplicate names and number spellings are no longer
     * visible, and associative decoding cannot tell an empty JSON object from
     * an empty list, so the shape, types and ranges are checked instead. Both
     * decodings keep member order, which is the order the entries are written.
     *
     * @throws AvroJsonException
     */
    public static function datumToBlob(mixed $datum, ?int $maxPayloadBytes = null): string
    {
        $remaining = self::MAX_VALUES;

        return self::encode(self::parsedDatum($datum, 0, $remaining), $maxPayloadBytes);
    }

    /** @return array{value: mixed} */
    private static function parsedDatum(mixed $datum, int $depth, int &$remaining): array
    {
        if ($depth > self::MAX_DEPTH) {
            throw new AvroJsonException('depth_limit');
        }
        if (--$remaining < 0) {
            throw new AvroJsonException('value_limit');
        }
        $datum = $datum instanceof \stdClass ? get_object_vars($datum) : $datum;
        if (!is_array($datum) || count($datum) !== 1 || !array_key_exists('value', $datum)) {
            throw new AvroJsonException('invalid_datum');
        }
        $union = $datum['value'] instanceof \stdClass ? get_object_vars($datum['value']) : $datum['value'];
        if ($union === null) {
            return ['value' => null];
        }
        if (!is_array($union) || count($union) !== 1) {
            throw new AvroJsonException('invalid_datum');
        }
        $name = array_key_first($union);
        $field = self::BRANCHES[$name] ?? null;
        $record = $union[$name] instanceof \stdClass ? get_object_vars($union[$name]) : $union[$name];
        if ($field === null || !is_array($record) || count($record) !== 1 || !array_key_exists($field, $record)) {
            throw new AvroJsonException('invalid_datum');
        }
        $value = $record[$field];
        $converted = match ($field) {
            'boolean' => is_bool($value) ? $value : throw new AvroJsonException('invalid_datum'),
            'long' => is_int($value) ? $value : throw new AvroJsonException('invalid_long'),
            'double' => self::parsedDouble($value),
            'bytes' => is_string($value) ? self::codePointsToBytes($value) : throw new AvroJsonException('invalid_datum'),
            'string' => is_string($value) && preg_match('//u', $value) === 1
                ? $value : throw new AvroJsonException('invalid_datum'),
            'items' => self::parsedItems($value, $depth + 1, $remaining),
            default => self::parsedMap($value, $depth + 1, $remaining),
        };

        return ['value' => [$field => $converted]];
    }

    /** @return list<array{value: mixed}> */
    private static function parsedItems(mixed $items, int $depth, int &$remaining): array
    {
        if (!is_array($items) || !array_is_list($items)) {
            throw new AvroJsonException('invalid_datum');
        }
        $converted = [];
        foreach ($items as $item) {
            $converted[] = self::parsedDatum($item, $depth, $remaining);
        }

        return $converted;
    }

    private static function parsedDouble(mixed $value): float
    {
        // A JSON number without a fraction decodes as a PHP int; the branch says it is a double.
        $value = is_int($value) ? (float) $value : $value;
        if (!is_float($value) || !is_finite($value)) {
            throw new AvroJsonException('invalid_double');
        }

        return $value;
    }

    private static function parsedMap(mixed $entries, int $depth, int &$remaining): AvroMapValue
    {
        $entries = $entries instanceof \stdClass ? get_object_vars($entries) : $entries;
        if (!is_array($entries)) {
            throw new AvroJsonException('invalid_datum');
        }
        $pairs = [];
        foreach ($entries as $key => $item) {
            // Associative decoding turns a decimal key such as "7" into an integer key.
            $key = (string) $key;
            if (preg_match('//u', $key) !== 1) {
                throw new AvroJsonException('invalid_datum');
            }
            $pairs[] = [$key, self::parsedDatum($item, $depth, $remaining)];
        }

        return AvroMapValue::fromPairs($pairs);
    }
}
