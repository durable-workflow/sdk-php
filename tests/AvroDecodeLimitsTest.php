<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\PayloadProtection;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Binary Avro decode limits shared by every Durable Workflow SDK (sdk-php#730). */
final class AvroDecodeLimitsTest extends TestCase
{
    public function testDefaultsAreSharedAcrossSdks(): void
    {
        self::assertSame(1_048_576, AvroPayloadCodec::DEFAULT_MAX_VALUES);
        self::assertSame(1024, AvroPayloadCodec::MAX_DEPTH);
        $codec = new AvroPayloadCodec();
        self::assertSame(AvroPayloadCodec::DEFAULT_MAX_VALUES, $codec->maxValues);
        self::assertSame(AvroPayloadCodec::MAX_DEPTH, $codec->maxDepth);

        $lowest = new AvroPayloadCodec(maxValues: 1, maxDepth: 1);
        self::assertSame([1, 1], [$lowest->maxValues, $lowest->maxDepth]);
    }

    /** @return iterable<string, array{int, int}> */
    public static function invalidOptions(): iterable
    {
        yield 'zero values' => [0, 1024];
        yield 'negative values' => [-1, 1024];
        yield 'zero depth' => [1, 0];
        yield 'negative depth' => [1, -1];
        yield 'depth above the encoder' => [1, 1025];
    }

    #[DataProvider('invalidOptions')]
    public function testRefusesOptionsOutsideTheirRange(int $maxValues, int $maxDepth): void
    {
        $this->expectException(InvalidArgumentException::class);
        new AvroPayloadCodec($maxValues, $maxDepth);
    }

    /** @return iterable<string, array{mixed, int}> */
    public static function countedValues(): iterable
    {
        yield 'scalar' => [7, 1];
        yield 'empty array' => [[], 1];
        yield 'array' => [[null, true, 's'], 4];
        yield 'map' => [['a' => null, 'b' => 1], 5];
        yield 'nested' => [[['k' => [null]], AvroBinaryValue::fromBytes('')], 6];
        yield 'empty map' => [AvroMapValue::fromPairs([]), 1];
        yield 'map of arrays' => [['a' => [], 'b' => [1, 2]], 7];
    }

    /** Each value counts once, whatever its kind, and so does each map key. */
    #[DataProvider('countedValues')]
    public function testValueLimitCountsValuesAndKeys(mixed $value, int $count): void
    {
        $blob = (new AvroPayloadCodec())->encode($value);
        $atLimit = new AvroPayloadCodec(maxValues: $count);
        self::assertSame($blob, $atLimit->encode($atLimit->decode($blob)));
        if ($count === 1) {
            return;
        }

        $below = new AvroPayloadCodec(maxValues: $count - 1);
        self::assertCodecError('avro_value_limit_exceeded', static fn () => $below->decode($blob));
        self::assertCodecError('avro_value_encode_failed: avro_value_limit_exceeded', static fn () => $below->encode($value));
    }

    /** What a worker can't read back from history, it never sends. */
    public function testEncodingKeepsTheDepthLimit(): void
    {
        foreach ([new AvroPayloadCodec(), new AvroPayloadCodec(maxDepth: 64)] as $codec) {
            foreach (['array', 'map', 'explicit map'] as $kind) {
                $deepest = self::nested($codec->maxDepth, $kind);
                self::assertSame($codec->encode($deepest), $codec->encode($codec->decode($codec->encode($deepest))));
                self::assertCodecError('avro_value_encode_failed: nesting_limit_exceeded',
                    static fn () => $codec->encode(self::nested($codec->maxDepth + 1, $kind)));
            }
        }
        self::assertCodecError('avro_value_encode_failed: nesting_limit_exceeded', static fn () => (new AvroPayloadCodec())->encode(self::nested(200_000)));
    }

    /** A null inside `$levels` arrays or maps. */
    public static function nested(int $levels, string $kind = 'array'): mixed
    {
        for ($value = null; $levels > 0; $levels--) {
            $value = match ($kind) {
                'array' => [$value],
                'map' => ['k' => $value],
                default => AvroMapValue::fromPairs([['k', $value]]),
            };
        }

        return $value;
    }

    /** A repeated map key still counts each decoded key and value. */
    public function testValueLimitCountsRepeatedMapKeys(): void
    {
        $blob = self::frame("\x0e\x04\x02k\x04\x02\x02k\x04\x04\x00");
        self::assertSame(['k' => 2], (new AvroPayloadCodec(maxValues: 5))->decode($blob));
        self::assertCodecError('avro_value_limit_exceeded', static fn () => (new AvroPayloadCodec(maxValues: 4))->decode($blob));
    }

    /** Arrays up to the default limit still decode; one more value is refused. */
    public function testDefaultValueLimit(): void
    {
        // A million decoded values take about 400 MB in PHP.
        $limit = ini_get('memory_limit');
        if ($limit !== '-1') {
            ini_set('memory_limit', '2G');
        }
        try {
            $codec = new AvroPayloadCodec();
            // The array itself is one value, so it may hold one item fewer.
            $largest = $codec->decode(self::nullArrayFrame(AvroPayloadCodec::DEFAULT_MAX_VALUES - 1));
            self::assertIsArray($largest);
            self::assertCount(AvroPayloadCodec::DEFAULT_MAX_VALUES - 1, $largest);
            unset($largest);

            $over = self::nullArrayFrame(AvroPayloadCodec::DEFAULT_MAX_VALUES);
            self::assertCodecError('avro_value_limit_exceeded', static fn () => $codec->decode($over));
            self::assertCodecError('avro_value_limit_exceeded', static fn () => $codec->decodeEnvelope(['codec' => 'avro', 'blob' => $over]));
            self::assertCodecError('avro_value_limit_exceeded', static fn () => AvroPayloadCodec::decodeValueDatum($over));
            // Raising the limit admits the larger payload.
            self::assertCount(
                AvroPayloadCodec::DEFAULT_MAX_VALUES,
                (new AvroPayloadCodec(maxValues: AvroPayloadCodec::DEFAULT_MAX_VALUES + 1))->decode($over),
            );
        } finally {
            unset($largest, $over);
            gc_collect_cycles();
            gc_mem_caches();
            ini_set('memory_limit', (string) $limit);
        }
    }

    /** Large legitimate payloads under the limit decode unchanged. */
    public function testLargePayloadsUnderTheLimitDecode(): void
    {
        $codec = new AvroPayloadCodec();
        $longs = range(0, 99_999);
        self::assertSame($longs, $codec->decode($codec->encode($longs)));
        $map = [];
        for ($index = 0; $index < 20_000; $index++) {
            $map['key-' . $index] = 'value-' . $index;
        }
        self::assertSame($map, $codec->decode($codec->encode($map)));
    }

    /**
     * A small payload cannot declare millions of items: each needs a byte, so
     * the block count check refuses it before any item is decoded, and the
     * value limit stops a payload that spends a byte on every item.
     */
    public function testRefusesManyCheapItems(): void
    {
        $codec = new AvroPayloadCodec();
        // 1,000,000 nulls declared, one present.
        self::assertCodecError('avro_block_count_exceeds_input', static fn () => $codec->decode(self::frame("\x0c\x80\x89\x7a\x00\x00")));

        // Many small blocks of nulls, each honest, add up past the limit.
        $blob = self::frame("\x0c" . str_repeat("\x02\x00", 64) . "\x00");
        self::assertCodecError('avro_value_limit_exceeded', static fn () => (new AvroPayloadCodec(maxValues: 64))->decode($blob));
        self::assertCount(64, (new AvroPayloadCodec(maxValues: 65))->decode($blob));
    }

    /** The value count belongs to one decode call, not to the codec or the process. */
    public function testValueLimitIsPerCall(): void
    {
        $codec = new AvroPayloadCodec(maxValues: 4);
        $blob = self::nullArrayFrame(3);
        for ($call = 0; $call < 3; $call++) {
            self::assertSame([null, null, null], $codec->decode($blob));
        }
    }

    /** @return iterable<string, array{string}> */
    public static function blockCountsBeyondInput(): iterable
    {
        yield 'array count past end' => ["\x0c\xfe\xff\xff\xff\x0f"];
        yield 'array count one past end' => ["\x0c\x06\x00\x00"];
        yield 'map count past end' => ["\x0e\x80\x89\x7a\x00\x00\x00"];
        yield 'max int64 array count' => ["\x0c\xfe\xff\xff\xff\xff\xff\xff\xff\xff\x01"];
        yield 'negative count past declared bytes' => ["\x0c\xff\xff\xff\xff\x0f\x00\x00"];
        yield 'second block count past end' => ["\x0c\x02\x00\x80\x89\x7a\x00"];
        yield 'nested count past end' => ["\x0c\x02\x0c\x80\x89\x7a\x00\x00"];
        yield 'negative max int64 with size in end' => ["\x0c\xfd\xff\xff\xff\xff\xff\xff\xff\xff\x01\x02\x00\x00"];
    }

    #[DataProvider('blockCountsBeyondInput')]
    public function testRefusesBlockCountBeyondInput(string $datum): void
    {
        self::assertCodecError('avro_block_count_exceeds_input', static fn () => (new AvroPayloadCodec())->decode(self::frame($datum)));
    }

    /** @return iterable<string, array{string}> */
    public static function invalidBlockHeaders(): iterable
    {
        yield 'min int64 array count' => ["\x0c\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01"];
        yield 'min int64 map count' => ["\x0e\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01"];
        yield 'count over 64 bits' => ["\x0c\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02"];
        yield 'count over 10 bytes' => ["\x0c\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x00"];
        yield 'block size over 64 bits' => ["\x0c\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02"];
        yield 'max int64 block size' => ["\x0c\x01\xfe\xff\xff\xff\xff\xff\xff\xff\xff\x01\x00\x00"];
        yield 'negative block size' => ["\x0c\x01\x01\x00\x00"];
        yield 'truncated count' => ["\x0c\x80"];
        yield 'block size past remaining' => ["\x0c\x01\x14\x00\x00"];
        yield 'block size larger than its items' => ["\x0c\x01\x04\x00\x00\x00"];
        yield 'block size smaller than its items' => ["\x0c\x03\x02\x00\x00\x00"];
    }

    /** Headers that cannot be read as a block are framing errors. */
    #[DataProvider('invalidBlockHeaders')]
    public function testRefusesInvalidBlockHeaders(string $datum): void
    {
        self::assertCodecError('invalid_payload_framing', static fn () => (new AvroPayloadCodec())->decode(self::frame($datum)));
    }

    /** A block with an honest byte size decodes as before. */
    public function testDecodesSizedBlocks(): void
    {
        $codec = new AvroPayloadCodec();
        self::assertSame([null, null], $codec->decode(self::frame("\x0c\x03\x04\x00\x00\x00")));
        self::assertSame(['k' => null], $codec->decode(self::frame("\x0e\x01\x06\x02k\x00\x00")));
    }

    /** A hostile count or length is refused before it drives an allocation or a loop. */
    public function testHostileCountsAndLengthsAreRefusedAtOnce(): void
    {
        $codec = new AvroPayloadCodec();
        $hostile = [
            'avro_block_count_exceeds_input' => self::frame("\x0c\xfe\xff\xff\xff\xff\xff\xff\xff\xff\x01"),
            // A bytes, string or map key length past the end used to read
            // once per declared byte before failing.
            'invalid_payload_framing' => self::frame("\x08\xfe\xff\xff\xff\xff\xff\xff\xff\x7f"),
        ];
        $keys = self::frame("\x0e\x02\xfe\xff\xff\xff\xff\xff\xff\xff\x7f");
        $memory = memory_get_usage();
        $started = hrtime(true);
        for ($attempt = 0; $attempt < 100; $attempt++) {
            foreach ($hostile as $error => $blob) {
                self::assertCodecError($error, static fn () => $codec->decode($blob));
            }
            self::assertCodecError('invalid_payload_framing', static fn () => $codec->decode($keys));
        }
        self::assertLessThan(5.0, (hrtime(true) - $started) / 1e9);
        self::assertLessThan(1 << 20, memory_get_usage() - $memory);
    }

    public function testDepthLimitIsConfigurableDownward(): void
    {
        $codec = new AvroPayloadCodec();
        self::assertIsArray($codec->decode(self::nestedArrayFrame(AvroPayloadCodec::MAX_DEPTH)));
        self::assertCodecError('invalid_payload_framing', static fn () => $codec->decode(self::nestedArrayFrame(AvroPayloadCodec::MAX_DEPTH + 1)));
        // A hostile depth is refused at the limit, without exhausting the stack.
        self::assertCodecError('invalid_payload_framing', static fn () => $codec->decode(self::nestedArrayFrame(200_000)));

        // The Server's Avro JSON limit.
        $server = new AvroPayloadCodec(maxDepth: 64);
        self::assertIsArray($server->decode(self::nestedArrayFrame(64)));
        self::assertCodecError('invalid_payload_framing', static fn () => $server->decode(self::nestedArrayFrame(65)));

        $deepMap = self::frame("\x0e\x02\x02k\x0e\x02\x02k\x00\x00\x00");
        self::assertSame(['k' => ['k' => null]], (new AvroPayloadCodec(maxDepth: 2))->decode($deepMap));
        self::assertCodecError('invalid_payload_framing', static fn () => (new AvroPayloadCodec(maxDepth: 1))->decode($deepMap));
    }

    /** The value limit holds for values that nest instead of growing one array. */
    public function testValueLimitCountsNestedValues(): void
    {
        self::assertCodecError('avro_value_limit_exceeded', static fn () => (new AvroPayloadCodec(maxValues: 100))->decode(self::nestedArrayFrame(100)));
        self::assertIsArray((new AvroPayloadCodec(maxValues: 101))->decode(self::nestedArrayFrame(100)));
    }

    /** Opened plaintext is decoded within the client's codec limits. */
    public function testProtectedPlaintextUsesTheCodecLimits(): void
    {
        if (! function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            self::markTestSkipped('The opt-in payload protection transform requires ext-sodium.');
        }
        $context = new PayloadProtectionContext('default', 'workflow_input');
        $protection = new PayloadProtection(['key-1' => str_repeat('k', 32)], 'key-1', allowPlaintext: true);
        $sealed = $protection->protect([1, 2, 3], $context);
        $plain = (new AvroPayloadCodec())->encode([1, 2, 3]);
        self::assertSame([1, 2, 3], $protection->open($sealed, $context));

        $tight = new AvroPayloadCodec(maxValues: 3);
        $standalone = new PayloadProtection(['key-1' => str_repeat('k', 32)], 'key-1', true, $tight);
        $client = new Client('https://runtime.test', codec: $tight, payloadProtection: $protection);
        foreach ([$standalone, $client->payloadProtection()] as $bounded) {
            self::assertInstanceOf(PayloadProtection::class, $bounded);
            foreach ([$sealed, $plain] as $blob) {
                try {
                    $bounded->open($blob, $context);
                    self::fail('Opened plaintext over the codec limit was accepted.');
                } catch (PayloadProtectionException $exception) {
                    self::assertStringContainsString('payload_plaintext_invalid', $exception->getMessage());
                }
            }
        }
        self::assertSame($tight, $client->payloadCodec());
        self::assertCodecError('avro_value_limit_exceeded', static fn () => $client->payloadCodec()->decode($plain));

        $roomy = new Client('https://runtime.test', codec: new AvroPayloadCodec(maxValues: 4), payloadProtection: $protection);
        self::assertSame([1, 2, 3], $roomy->payloadProtection()?->open($sealed, $context));
        self::assertSame($protection, (new Client('https://runtime.test', payloadProtection: $protection))->payloadProtection());
    }

    private static function assertCodecError(string $code, callable $decode): void
    {
        try {
            $decode();
        } catch (CodecException $exception) {
            self::assertStringStartsWith($code . ':', $exception->getMessage());

            return;
        }
        self::fail("Expected {$code}.");
    }

    private static function frame(string $datum): string
    {
        return base64_encode(AvroPayloadCodec::SINGLE_OBJECT_MAGIC . AvroPayloadCodec::VALUE_SCHEMA_FINGERPRINT . $datum);
    }

    /** An array of `$count` nulls in one block. */
    private static function nullArrayFrame(int $count): string
    {
        return self::frame("\x0c" . self::long($count) . str_repeat("\x00", $count) . "\x00");
    }

    /** `$levels` arrays, each holding the next, around a null. */
    private static function nestedArrayFrame(int $levels): string
    {
        return self::frame(str_repeat("\x0c\x02", $levels) . "\x00" . str_repeat("\x00", $levels));
    }

    private static function long(int $value): string
    {
        $encoded = '';
        $zigzag = ($value << 1) ^ ($value >> 63);
        do {
            $byte = $zigzag & 0x7f;
            $zigzag = ($zigzag >> 7) & (PHP_INT_MAX >> 6);
            $encoded .= chr($zigzag !== 0 ? $byte | 0x80 : $byte);
        } while ($zigzag !== 0);

        return $encoded;
    }
}
