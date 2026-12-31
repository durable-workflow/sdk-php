<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use DurableWorkflow\Exception\CodecException;

/**
 * Reads the fixed durable_workflow.protocol.Value schema in one pass, from the bytes to PHP values.
 *
 * One read decodes at most `$maxValues` values: the top-level value, every array item, every map value and every map
 * key each count once. Arrays and maps nest at most `$maxDepth` deep. A length or a block count that goes past the
 * input is refused before anything is read for it, because every item takes at least one byte.
 *
 * @internal
 */
final class ValueReader
{
    private int $position = 0;

    private readonly int $end;

    private int $values = 0;

    private int $depth = 0;

    public function __construct(
        private readonly string $bytes,
        private readonly int $maxValues = AvroPayloadCodec::DEFAULT_MAX_VALUES,
        private readonly int $maxDepth = AvroPayloadCodec::MAX_DEPTH,
    ) {
        $this->end = strlen($bytes);
    }

    /** The one value that the bytes hold. */
    public function read(): mixed
    {
        $value = $this->value();
        if (! $this->isAtEnd()) {
            throw new CodecException('invalid_payload_framing: trailing bytes after Avro Value datum.');
        }

        return $value;
    }

    public function isAtEnd(): bool
    {
        return $this->position === $this->end;
    }

    public function long(): int
    {
        // Almost every length, count and branch takes one byte.
        if ($this->position < $this->end && ($byte = ord($this->bytes[$this->position])) < 0x80) {
            $this->position++;

            return ($byte >> 1) ^ -($byte & 1);
        }
        $value = 0;
        for ($shift = 0; ; $shift += 7) {
            if ($this->position >= $this->end) {
                throw self::truncated();
            }
            $byte = ord($this->bytes[$this->position++]);
            if ($shift === 63 && $byte > 1) {
                throw self::malformed('Avro long exceeds signed 64-bit range.');
            }
            $value |= ($byte & 0x7F) << $shift;
            if ($byte < 0x80) {
                return (($value >> 1) & PHP_INT_MAX) ^ -($value & 1);
            }
        }
    }

    /** A length and that many bytes, at most `$most`. */
    public function bytes(int $most = PHP_INT_MAX): string
    {
        $length = $this->long();
        if ($length > $most) {
            throw self::malformed(sprintf('%d bytes where at most %d are allowed.', $length, $most));
        }

        return $this->take($length);
    }

    private function take(int $length): string
    {
        if ($length < 0 || $length > $this->end - $this->position) {
            throw self::truncated();
        }
        $bytes = substr($this->bytes, $this->position, $length);
        $this->position += $length;

        return $bytes;
    }

    private function string(): string
    {
        $length = $this->long();
        if ($length < 0 || $length > $this->end - $this->position) {
            throw self::truncated();
        }
        $text = substr($this->bytes, $this->position, $length);
        $this->position += $length;
        if (preg_match('//u', $text) !== 1) {
            throw self::malformed('Avro Value strings must contain valid UTF-8.');
        }

        return $text;
    }

    private function value(): mixed
    {
        if (++$this->values > $this->maxValues) {
            throw $this->tooManyValues();
        }
        $branch = $this->long();

        return match ($branch) {
            0 => null,
            1 => $this->boolean(),
            2 => $this->long(),
            3 => $this->double(),
            4 => AvroBinaryValue::fromBytes($this->bytes()),
            5 => $this->string(),
            6 => $this->items(),
            7 => $this->entries(),
            default => throw self::malformed(sprintf('Unknown Value branch %d.', $branch)),
        };
    }

    private function boolean(): bool
    {
        return match ($this->take(1)) {
            "\x00" => false,
            "\x01" => true,
            default => throw self::malformed('Invalid Avro boolean encoding.'),
        };
    }

    private function double(): float
    {
        /** @var array{1: float} $value */
        $value = unpack('e', $this->take(8));
        if (! is_finite($value[1])) {
            throw self::malformed('Avro Value doubles must be finite.');
        }

        return $value[1];
    }

    /** @return list<mixed> */
    private function items(): array
    {
        $this->enterCollection();
        $items = [];
        while (([$count, $blockEnd] = $this->block())[0] > 0) {
            for (; $count > 0; $count--) {
                $items[] = $this->value();
            }
            $this->endBlock($blockEnd);
        }
        $this->depth--;

        return $items;
    }

    /**
     * A repeated key keeps its first position and its last value. An empty map, and one with a key that PHP would turn
     * into an integer, is an AvroMapValue: a PHP array can't tell them from a list.
     *
     * @return array<string, mixed>|AvroMapValue
     */
    private function entries(): array|AvroMapValue
    {
        $this->enterCollection();
        /** @var array<array-key, mixed> $entries PHP turns a key such as "7" into an integer. */
        $entries = [];
        while (([$count, $blockEnd] = $this->block())[0] > 0) {
            for (; $count > 0; $count--) {
                if (++$this->values > $this->maxValues) {
                    throw $this->tooManyValues();
                }
                $key = $this->string();
                $entries[$key] = $this->value();
            }
            $this->endBlock($blockEnd);
        }
        $this->depth--;
        $isArray = $entries !== [];
        foreach ($entries as $key => $_) {
            $isArray = $isArray && is_string($key);
        }
        if ($isArray) {
            /** @var array<string, mixed> $entries */
            return $entries;
        }

        return AvroMapValue::fromPairs(array_map(
            static fn (int|string $key, mixed $value): array => [(string) $key, $value],
            array_keys($entries),
            $entries,
        ));
    }

    /** @return array{int, ?int} the count of items, and where the block ends if it says so */
    private function block(): array
    {
        $count = $this->long();
        $blockEnd = null;
        if ($count < 0) {
            if ($count === PHP_INT_MIN) {
                throw self::malformed('Invalid Avro block count.');
            }
            $count = -$count;
            $size = $this->long();
            if ($size < 0 || $size > $this->end - $this->position) {
                throw self::malformed(sprintf('Avro block size %d with %d bytes left.', $size, $this->end - $this->position));
            }
            $blockEnd = $this->position + $size;
        }
        if ($count > $this->end - $this->position) {
            throw new CodecException(sprintf(
                'avro_block_count_exceeds_input: Avro block count %d exceeds the %d remaining bytes.',
                $count,
                $this->end - $this->position,
            ));
        }

        return [$count, $blockEnd];
    }

    private function endBlock(?int $blockEnd): void
    {
        if ($blockEnd !== null && $this->position !== $blockEnd) {
            throw self::malformed('An Avro block has another size than it declared.');
        }
    }

    private function enterCollection(): void
    {
        if (++$this->depth > $this->maxDepth) {
            throw self::malformed(sprintf('Avro Value nesting exceeds %d levels.', $this->maxDepth));
        }
    }

    private function tooManyValues(): CodecException
    {
        return new CodecException(sprintf(
            'avro_value_limit_exceeded: Avro Value datum holds more than %d values.',
            $this->maxValues,
        ));
    }

    private static function truncated(): CodecException
    {
        return new CodecException('invalid_payload_framing: truncated Avro Value datum.');
    }

    private static function malformed(string $reason): CodecException
    {
        return new CodecException('invalid_payload_framing: malformed Avro Value datum: ' . $reason);
    }
}
