<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use ArrayAccess;
use Countable;
use InvalidArgumentException;
use IteratorAggregate;
use LogicException;
use Traversable;

/**
 * Explicit adapter for Avro maps that PHP arrays cannot represent faithfully.
 *
 * @implements ArrayAccess<int|string, mixed>
 * @implements IteratorAggregate<string, mixed>
 * @phpstan-type Entry array{0: string, 1: mixed}
 */
final class AvroMapValue implements ArrayAccess, Countable, IteratorAggregate
{
    /**
     * @param list<Entry> $pairs
     * @param array<int|string, mixed> $values
     */
    private function __construct(public readonly array $pairs, private readonly array $values)
    {
    }

    /**
     * @param iterable<array{0: mixed, 1: mixed}> $pairs
     */
    public static function fromPairs(iterable $pairs): self
    {
        $validated = [];
        $values = [];
        foreach ($pairs as $pair) {
            $key = $pair[0];
            if (! is_string($key)) {
                throw new InvalidArgumentException(
                    'invalid_map_key: Avro Value maps require string keys; keys are never stringified.',
                );
            }
            if (array_key_exists($key, $values)) {
                throw new InvalidArgumentException(
                    'duplicate_map_key: Avro Value maps require unique string keys.',
                );
            }

            $values[$key] = $pair[1];
            $validated[] = [$key, $pair[1]];
        }

        return new self($validated, $values);
    }

    /**
     * Return a shallow PHP array. PHP applies its usual integer key conversion.
     *
     * @return array<int|string, mixed>
     */
    public function toArray(): array
    {
        return $this->values;
    }

    public function count(): int
    {
        return count($this->pairs);
    }

    /** @return Traversable<string, mixed> */
    public function getIterator(): Traversable
    {
        foreach ($this->pairs as [$key, $value]) {
            yield $key => $value;
        }
    }

    public function offsetExists(mixed $offset): bool
    {
        return (is_int($offset) || is_string($offset)) && isset($this->values[$offset]);
    }

    public function offsetGet(mixed $offset): mixed
    {
        return is_int($offset) || is_string($offset) ? $this->values[$offset] ?? null : null;
    }

    public function offsetSet(mixed $offset, mixed $value): never
    {
        throw new LogicException('Avro map values are read-only.');
    }

    public function offsetUnset(mixed $offset): never
    {
        throw new LogicException('Avro map values are read-only.');
    }
}
