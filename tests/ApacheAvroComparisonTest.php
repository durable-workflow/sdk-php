<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Apache\Avro\Datum\AvroIOBinaryDecoder;
use Apache\Avro\Datum\AvroIOBinaryEncoder;
use Apache\Avro\Datum\AvroIODatumReader;
use Apache\Avro\Datum\AvroIODatumWriter;
use Apache\Avro\IO\AvroStringIO;
use Apache\Avro\Schema\AvroSchema;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\CodecException;
use PHPUnit\Framework\TestCase;

/** The SDK reads and writes payloads itself. Apache's library, which reads the published schema, has to agree. */
final class ApacheAvroComparisonTest extends TestCase
{
    private const KEYS = ['a', 'name', 'ü', '漢字', '😀', "line\n", ' '];

    private static ?AvroSchema $schema = null;

    /** Apache reads what the SDK writes, and the SDK reads what Apache writes. */
    public function testRandomValuesAreTheSameForApache(): void
    {
        for ($seed = 0; $seed < 400; ++$seed) {
            mt_srand($seed);
            $value = self::randomValue(0);
            $bytes = self::bytes((new AvroPayloadCodec())->encode($value));
            $datum = self::datum($value);

            self::assertEquals($datum, self::readByApache($bytes), "seed {$seed}");
            self::assertSame($bytes, self::writtenByApache($datum), "seed {$seed}");
            self::assertEquals($value, (new AvroPayloadCodec())->decode(self::blob($bytes)), "seed {$seed}");
        }
    }

    /** A cut payload is refused at every length, and no broken byte leads to anything but a value or a refusal. */
    public function testBrokenBytesAreRefusedOrReadAsAnotherValue(): void
    {
        for ($seed = 0; $seed < 60; ++$seed) {
            mt_srand($seed);
            $bytes = self::bytes((new AvroPayloadCodec())->encode(self::randomValue(0)));
            for ($length = 0; $length < min(strlen($bytes), 200); ++$length) {
                self::assertNull(self::readOrRefusal(substr($bytes, 0, $length)), "seed {$seed}, {$length} bytes");
            }
            for ($change = 0; $change < 50; ++$change) {
                $broken = $bytes;
                $broken[mt_rand(0, strlen($bytes) - 1)] = chr(mt_rand(0, 255));
                $read = self::readOrRefusal($broken);
                if ($read !== null) {
                    self::assertEquals(self::datum($read[0]), self::readByApache($broken), "seed {$seed}, change {$change}");
                }
            }
        }
    }

    /** @return array{mixed}|null null for a refusal */
    private static function readOrRefusal(string $bytes): ?array
    {
        try {
            return [(new AvroPayloadCodec())->decode(self::blob($bytes))];
        } catch (CodecException) {
            return null;
        }
    }

    private static function randomValue(int $depth): mixed
    {
        $kind = mt_rand(0, $depth < 5 ? 11 : 7);
        if ($kind >= 8) {
            $items = [];
            for ($count = mt_rand(0, 6); $count > 0; --$count) {
                $items[self::KEYS[mt_rand(0, count(self::KEYS) - 1)].$count] = self::randomValue($depth + 1);
            }

            return match (true) {
                $kind < 10 => array_values($items),
                $items === [] => AvroMapValue::fromPairs([]),
                default => $items,
            };
        }

        return match ($kind) {
            0 => null,
            1 => mt_rand(0, 1) === 1,
            2 => mt_rand(-200, 200),
            3 => (mt_rand() << 33 | mt_rand() << 2) * (mt_rand(0, 1) * 2 - 1),
            4 => [PHP_INT_MIN, PHP_INT_MAX, 63, 64, -64, -65][mt_rand(0, 5)],
            5 => [0.0, -0.0, 1.5, -1e300, 5e-324, PHP_FLOAT_MAX][mt_rand(0, 5)],
            6 => str_repeat(self::KEYS[mt_rand(0, count(self::KEYS) - 1)], mt_rand(0, 40)),
            default => AvroBinaryValue::fromBytes(chr(mt_rand(0, 255)).str_repeat("\xFF\x00", mt_rand(0, 40))),
        };
    }

    /** The form in which Apache's library holds a value. */
    private static function datum(mixed $value): mixed
    {
        return ['value' => match (true) {
            $value === null => null,
            is_bool($value) => ['boolean' => $value],
            is_int($value) => ['long' => $value],
            is_float($value) => ['double' => $value],
            is_string($value) => ['string' => $value],
            $value instanceof AvroBinaryValue => ['bytes' => $value->bytes],
            $value instanceof AvroMapValue => ['entries' => array_map(self::datum(...), $value->toArray())],
            is_array($value) => [array_is_list($value) ? 'items' : 'entries' => array_map(self::datum(...), $value)],
            default => self::fail('A payload has no such value: '.get_debug_type($value)),
        }];
    }

    private static function readByApache(string $bytes): mixed
    {
        return self::quietly(static fn (): mixed => (new AvroIODatumReader(self::$schema, self::$schema))
            ->read(new AvroIOBinaryDecoder(new AvroStringIO($bytes))));
    }

    private static function writtenByApache(mixed $datum): string
    {
        return self::quietly(static function () use ($datum): string {
            $io = new AvroStringIO();
            (new AvroIODatumWriter(self::$schema))->write($datum, new AvroIOBinaryEncoder($io));

            return $io->string();
        });
    }

    /** Apache's library 1.12 uses casts that PHP 8.5 calls deprecated. */
    private static function quietly(\Closure $call): mixed
    {
        set_error_handler(static fn (): bool => true, E_DEPRECATED);
        try {
            self::$schema ??= AvroSchema::parse(AvroPayloadCodec::VALUE_SCHEMA_JSON);

            return $call();
        } finally {
            restore_error_handler();
        }
    }

    /** The bytes after the ten that name the format. */
    private static function bytes(string $blob): string
    {
        return substr((string) base64_decode($blob, true), 10);
    }

    private static function blob(string $bytes): string
    {
        return base64_encode(AvroPayloadCodec::SINGLE_OBJECT_MAGIC.AvroPayloadCodec::VALUE_SCHEMA_FINGERPRINT.$bytes);
    }
}
