<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use InvalidArgumentException;

/**
 * Writes PHP values as the fixed durable_workflow.protocol.Value schema in one pass, within the limits that
 * {@see ValueReader} reads.
 *
 * @internal
 */
final class ValueWriter
{
    private string $bytes = '';

    private int $values = 0;

    private int $depth = 0;

    public function __construct(
        private readonly int $maxValues = AvroPayloadCodec::DEFAULT_MAX_VALUES,
        private readonly int $maxDepth = AvroPayloadCodec::MAX_DEPTH,
    ) {
    }

    /** What was written so far. */
    public function written(): string
    {
        return $this->bytes;
    }

    public function long(int $value): void
    {
        $value = ($value << 1) ^ ($value >> 63);
        while (($value & ~0x7F) !== 0) {
            $this->bytes .= chr(($value & 0x7F) | 0x80);
            $value = ($value >> 7) & (PHP_INT_MAX >> 6);
        }
        $this->bytes .= chr($value);
    }

    public function bytes(string $bytes): void
    {
        $this->long(strlen($bytes));
        $this->bytes .= $bytes;
    }

    public function value(mixed $value): void
    {
        if (++$this->values > $this->maxValues) {
            throw new InvalidArgumentException(sprintf('avro_value_limit_exceeded: a payload may hold at most %d values.', $this->maxValues));
        }
        if ($value === null) {
            $this->bytes .= "\x00";
        } elseif (is_string($value)) {
            if (preg_match('//u', $value) !== 1) {
                throw new InvalidArgumentException(
                    'invalid_utf8_string: wrap binary strings with AvroBinaryValue::fromBytes().',
                );
            }
            $this->bytes .= "\x0A";
            $this->bytes($value);
        } elseif (is_int($value)) {
            $this->bytes .= "\x04";
            $this->long($value);
        } elseif (is_bool($value)) {
            $this->bytes .= $value ? "\x02\x01" : "\x02\x00";
        } elseif (is_float($value)) {
            if (! is_finite($value)) {
                throw new InvalidArgumentException('non_finite_float: Avro Value doubles must be finite.');
            }
            $this->bytes .= "\x06" . pack('e', $value);
        } elseif ($value instanceof AvroBinaryValue) {
            $this->bytes .= "\x08";
            $this->bytes($value->bytes);
        } elseif (is_array($value) || $value instanceof AvroMapValue) {
            $this->collection($value);
        } else {
            throw new InvalidArgumentException(sprintf(
                'unsupported_value_type: adapt %s before Avro encoding.',
                get_debug_type($value),
            ));
        }
    }

    /** @param array<array-key, mixed>|AvroMapValue $value */
    private function collection(array|AvroMapValue $value): void
    {
        if (++$this->depth > $this->maxDepth) {
            throw new InvalidArgumentException(sprintf('nesting_limit_exceeded: arrays and maps may nest at most %d levels.', $this->maxDepth));
        }
        $isList = is_array($value) && array_is_list($value);
        $this->bytes .= $isList ? "\x0C" : "\x0E";
        if (count($value) > 0) {
            $this->long(count($value));
        }
        foreach ($value as $key => $item) {
            if (! $isList) {
                if (! is_string($key)) {
                    throw new InvalidArgumentException(
                        'invalid_map_key: Avro Value maps require string keys; keys are never stringified.',
                    );
                }
                if (preg_match('//u', $key) !== 1) {
                    throw new InvalidArgumentException('invalid_map_key: Avro Value map keys must be valid UTF-8.');
                }
                $this->values++;
                $this->bytes($key);
            }
            $this->value($item);
        }
        $this->bytes .= "\x00";
        $this->depth--;
    }
}
