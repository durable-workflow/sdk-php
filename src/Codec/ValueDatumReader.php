<?php

declare(strict_types=1);

namespace DurableWorkflow\Codec;

use Apache\Avro\Datum\AvroIODatumReader;
use Apache\Avro\Datum\AvroIOBinaryDecoder;
use Apache\Avro\Datum\AvroIOSchemaMatchException;
use Apache\Avro\Schema\AvroArraySchema;
use Apache\Avro\Schema\AvroMapSchema;
use Apache\Avro\Schema\AvroNamedSchema;
use Apache\Avro\Schema\AvroSchema;
use Apache\Avro\Schema\AvroUnionSchema;
use DurableWorkflow\Exception\CodecException;
use InvalidArgumentException;
use UnexpectedValueException;

/**
 * Apache PHP adapter for warning-free recursive named-union resolution that
 * bounds the work of decoding one datum.
 *
 * One read may decode at most `$maxValues` values: the top-level value, every
 * array item, every map value and every map key each count once. Arrays and
 * maps may nest at most `$maxDepth` deep. A block may not declare more items
 * than the bytes left in the input, because every item of the Value schema
 * takes at least one byte; such a block is refused before any item is read.
 */
final class ValueDatumReader extends AvroIODatumReader
{
    private int $values = 0;

    private int $depth = 0;

    public function __construct(
        AvroSchema $writersSchema,
        AvroSchema $readersSchema,
        private readonly int $maxValues = AvroPayloadCodec::DEFAULT_MAX_VALUES,
        private readonly int $maxDepth = AvroPayloadCodec::MAX_DEPTH,
    ) {
        parent::__construct($writersSchema, $readersSchema);
    }

    /**
     * @param AvroIOBinaryDecoder $decoder
     */
    public function read($decoder): mixed
    {
        if (! $decoder instanceof ValueDatumDecoder) {
            throw new InvalidArgumentException('ValueDatumReader reads only from a ValueDatumDecoder.');
        }
        $this->values = 0;
        $this->depth = 0;
        $this->countValue();

        return parent::read($decoder);
    }

    /**
     * @param AvroSchema $writersSchema
     * @param AvroSchema $readersSchema
     * @param AvroIOBinaryDecoder $decoder
     */
    public function readData($writersSchema, $readersSchema, $decoder): mixed
    {
        if (
            $readersSchema instanceof AvroUnionSchema
            && ! $writersSchema instanceof AvroUnionSchema
        ) {
            foreach ($readersSchema->schemas() as $candidate) {
                if ($this->matches($writersSchema, $candidate)) {
                    return parent::readData($writersSchema, $candidate, $decoder);
                }
            }

            throw new AvroIOSchemaMatchException($writersSchema, $readersSchema);
        }

        return parent::readData($writersSchema, $readersSchema, $decoder);
    }

    /**
     * @param AvroArraySchema $writers_schema
     * @param AvroArraySchema $readers_schema
     * @param ValueDatumDecoder $decoder
     * @return list<mixed>
     */
    public function readArray($writers_schema, $readers_schema, $decoder): array
    {
        $this->enterCollection();
        $writerItems = $writers_schema->items();
        $readerItems = $readers_schema->items();
        $items = [];
        while (true) {
            [$count, $size] = $this->blockCount($decoder);
            if ($count === 0) {
                break;
            }
            $start = $decoder->position();
            for ($index = 0; $index < $count; $index++) {
                $this->countValue();
                $items[] = $this->readData($writerItems, $readerItems, $decoder);
            }
            self::endBlock($decoder, $start, $size);
        }
        $this->depth--;

        return $items;
    }

    /**
     * A repeated key keeps its first position and its last value, as before.
     *
     * @param AvroMapSchema $writers_schema
     * @param AvroMapSchema $readers_schema
     * @param ValueDatumDecoder $decoder
     * @return array<array-key, mixed>
     */
    public function readMap($writers_schema, $readers_schema, $decoder): array
    {
        $this->enterCollection();
        $writerValues = $writers_schema->values();
        $readerValues = $readers_schema->values();
        $items = [];
        while (true) {
            [$count, $size] = $this->blockCount($decoder);
            if ($count === 0) {
                break;
            }
            $start = $decoder->position();
            for ($index = 0; $index < $count; $index++) {
                $this->countValue();
                $key = $decoder->readString();
                $this->countValue();
                $items[$key] = $this->readData($writerValues, $readerValues, $decoder);
            }
            self::endBlock($decoder, $start, $size);
        }
        $this->depth--;

        return $items;
    }

    private function enterCollection(): void
    {
        if ($this->depth >= $this->maxDepth) {
            throw new UnexpectedValueException(sprintf('Avro Value nesting exceeds %d levels.', $this->maxDepth));
        }
        $this->depth++;
    }

    private function countValue(): void
    {
        if (++$this->values > $this->maxValues) {
            throw new CodecException(sprintf(
                'avro_value_limit_exceeded: Avro Value datum holds more than %d values.',
                $this->maxValues,
            ));
        }
    }

    /**
     * Read one array or map block header. A negative count is followed by the
     * block's byte size; the returned size is that size, or -1 without one.
     *
     * @return array{int, int}
     */
    private function blockCount(ValueDatumDecoder $decoder): array
    {
        $count = $decoder->readLong();
        $size = -1;
        if ($count < 0) {
            if ($count === PHP_INT_MIN) {
                throw new UnexpectedValueException('Invalid Avro block count.');
            }
            $count = -$count;
            $size = $decoder->readLong();
            if ($size < 0) {
                throw new UnexpectedValueException(sprintf('Negative Avro block size %d.', $size));
            }
            if ($size > $decoder->remaining()) {
                throw new UnexpectedValueException(sprintf(
                    'Avro block size %d exceeds the %d remaining bytes.',
                    $size,
                    $decoder->remaining(),
                ));
            }
        }
        if ($count > $decoder->remaining()) {
            throw new CodecException(sprintf(
                'avro_block_count_exceeds_input: Avro block count %d exceeds the %d remaining bytes.',
                $count,
                $decoder->remaining(),
            ));
        }

        return [$count, $size];
    }

    /** A block with a declared byte size must consume exactly that many bytes. */
    private static function endBlock(ValueDatumDecoder $decoder, int $start, int $size): void
    {
        if ($size >= 0 && $decoder->position() - $start !== $size) {
            throw new UnexpectedValueException(sprintf(
                'Avro block declared %d bytes but its items used %d.',
                $size,
                $decoder->position() - $start,
            ));
        }
    }

    private function matches(AvroSchema $writer, AvroSchema $reader): bool
    {
        if ($writer->type() !== $reader->type()) {
            return false;
        }
        if ($writer instanceof AvroNamedSchema && $reader instanceof AvroNamedSchema) {
            $aliases = $reader->getAliases();

            return $writer->fullname() === $reader->fullname()
                || (is_array($aliases) && in_array($writer->fullname(), $aliases, true));
        }

        return true;
    }
}
