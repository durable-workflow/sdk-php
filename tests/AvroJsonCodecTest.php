<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroJsonCodec;
use DurableWorkflow\Codec\AvroJsonException;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Transport\JsonDocument;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Avro JSON form of the fixed Value schema (server#1598).
 *
 * The vectors are `tests/Fixtures/Codec/avro-json-value-v1.json` from
 * durable-workflow/server, last changed in commit
 * dadc8e016634b5acc52d6dfe80f44b8ab234a5e8, vendored byte for byte to
 * `tests/fixtures/avro-json/avro-json-value-v1.json` and pinned by SHA-256
 * (see the README next to it). They hold 26 valid datums with their exact wire
 * bytes and 40 refusals with the Server's error names.
 */
final class AvroJsonCodecTest extends TestCase
{
    private const FIXTURE = __DIR__.'/fixtures/avro-json/avro-json-value-v1.json';
    private const SOURCE_COMMIT = 'dadc8e016634b5acc52d6dfe80f44b8ab234a5e8';
    private const SOURCE_SHA256 = '4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f';

    /** @return array<string, mixed> */
    private static function vectors(): array
    {
        /** @var array<string, mixed> */
        return json_decode((string) file_get_contents(self::FIXTURE), true, 512, JSON_THROW_ON_ERROR);
    }

    /** @return iterable<string, array{array<string, string>}> */
    public static function validVectors(): iterable
    {
        foreach (self::vectors()['valid'] as $case) {
            yield $case['id'] => [$case];
        }
    }

    /** @return iterable<string, array{array<string, string>}> */
    public static function invalidVectors(): iterable
    {
        foreach (self::vectors()['invalid'] as $case) {
            yield $case['id'] => [$case];
        }
    }

    public function testTheVendoredVectorsAreThePinnedServerFile(): void
    {
        self::assertSame(40, strlen(self::SOURCE_COMMIT));
        self::assertSame(self::SOURCE_SHA256, hash_file('sha256', self::FIXTURE));
        $readme = (string) file_get_contents(dirname(self::FIXTURE).'/README.md');
        self::assertStringContainsString(self::SOURCE_COMMIT, $readme);
        self::assertStringContainsString(self::SOURCE_SHA256, $readme);
        $document = self::vectors();
        self::assertSame(['codec' => 'avro', 'fingerprint' => AvroPayloadCodec::VALUE_SCHEMA_FINGERPRINT_HEX], $document['protocol']);
        self::assertSame([26, 40], [count($document['valid']), count($document['invalid'])]);
    }

    /** @param array<string, string> $case */
    #[DataProvider('validVectors')]
    public function testValidVectorsConvertBothWays(array $case): void
    {
        $wire = $case['wire_base64'];
        // Avro JSON text -> the exact canonical wire bytes, as the Server reads it.
        self::assertSame($wire, AvroJsonCodec::transcode($case['avro_json']));
        // The response path reads a datum the transport already decoded.
        self::assertSame($wire, AvroJsonCodec::datumToBlob(json_decode($case['avro_json'], true, 512, JSON_THROW_ON_ERROR)));
        self::assertSame($wire, AvroJsonCodec::datumToBlob(json_decode($case['avro_json'], false, 512, JSON_THROW_ON_ERROR)));
        // Wire bytes -> an Avro JSON datum with the same structure, which reads back to the same bytes.
        $datum = AvroJsonCodec::blobToDatum($wire);
        $text = JsonDocument::encode($datum);
        self::assertSameJson(json_decode($case['avro_json'], false, 512, JSON_THROW_ON_ERROR), json_decode($text, false, 512, JSON_THROW_ON_ERROR));
        self::assertSame($wire, AvroJsonCodec::transcode($text));
        self::assertSame($wire, AvroJsonCodec::transcode((string) json_encode($datum, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION)));
    }

    /** @param array<string, string> $case */
    #[DataProvider('invalidVectors')]
    public function testInvalidVectorsAreRefusedWithTheServersError(array $case): void
    {
        try {
            AvroJsonCodec::transcode($case['avro_json']);
            self::fail("{$case['id']} was admitted.");
        } catch (AvroJsonException $refusal) {
            self::assertSame($case['error'], $refusal->reason, $case['id']);
        }
    }

    public function testTheCodecKeepsTheServersBounds(): void
    {
        $codec = new AvroPayloadCodec();
        $nested = null;
        for ($level = 0; $level < 65; ++$level) {
            $nested = [$nested];
        }
        self::assertRefused('depth_limit', static fn () => AvroJsonCodec::blobToDatum($codec->encode($nested)));
        self::assertRefused('value_limit', static fn () => AvroJsonCodec::blobToDatum($codec->encode(array_fill(0, AvroJsonCodec::MAX_VALUES, null))));
        self::assertNotSame([], AvroJsonCodec::blobToDatum($codec->encode(array_fill(0, AvroJsonCodec::MAX_VALUES - 1, null))));
        $text = JsonDocument::encode(AvroJsonCodec::blobToDatum($codec->encode($nested[0])));
        self::assertSame($codec->encode($nested[0]), AvroJsonCodec::transcode($text));
        self::assertRefused('depth_limit', static fn () => AvroJsonCodec::transcode(
            '{"value":{"durable_workflow.protocol.ArrayValue":{"items":['.$text.']}}}'));
        self::assertRefused('depth_limit', static fn () => AvroJsonCodec::datumToBlob(json_decode(
            '{"value":{"durable_workflow.protocol.ArrayValue":{"items":['.$text.']}}}', true)));
        self::assertRefused('input_size', static fn () => AvroJsonCodec::transcode('{"value":null}', 8));
        $long = '{"value":{"durable_workflow.protocol.StringValue":{"string":"'.str_repeat('x', 600).'"}}}';
        self::assertRefused('output_size', static fn () => AvroJsonCodec::transcode($long, strlen($long)));
    }

    public function testFramesThatAreNotOnePlainValueStayBinary(): void
    {
        $codec = new AvroPayloadCodec();
        $nan = substr((string) base64_decode($codec->encode(1.5)), 0, -8)."\x00\x00\x00\x00\x00\x00\xf8\x7f";
        $protected = base64_encode("\xc3\x01".hex2bin('0ba70c3fd6c311ca')."\x00");
        foreach ([base64_encode($nan), $protected, 'not base64', substr($codec->encode('x'), 0, -4)] as $blob) {
            try {
                AvroJsonCodec::blobToDatum($blob);
                self::fail('A frame that is not one plain Value was converted.');
            } catch (\RuntimeException) {
                self::addToAssertionCount(1);
            }
        }
    }

    public function testMapsAreWrittenInUtf8KeyOrderAndKeepEveryBranch(): void
    {
        $codec = new AvroPayloadCodec();
        $value = AvroMapValue::fromPairs([['é', 1], ['b', [null, AvroMapValue::fromPairs([])]], ['01', 2.5],
            ['a', AvroBinaryValue::fromBytes("\x00\xff")], ['7', -0.0], ['z', PHP_INT_MIN]]);
        $datum = AvroJsonCodec::blobToDatum($codec->encode($value));
        $entries = $datum['value']['durable_workflow.protocol.MapValue']['entries'];
        self::assertSame(['01', '7', 'a', 'b', 'z', 'é'], array_map('strval', array_keys(get_object_vars($entries))));
        $text = JsonDocument::encode($datum);
        self::assertStringContainsString('"7":{"value":{"durable_workflow.protocol.DoubleValue":{"double":-0.0}}}', $text);
        self::assertStringContainsString('{"bytes":"'."\\u0000".'ÿ"}', $text);
        self::assertStringContainsString('{"long":-9223372036854775808}', $text);
        self::assertStringContainsString('"entries":{}', $text);
        $canonical = AvroJsonCodec::transcode($text);
        self::assertSame($canonical, AvroJsonCodec::datumToBlob(json_decode($text, true)));
        self::assertNotSame($codec->encode($value), $canonical);
        self::assertSame(AvroPayloadCodec::canonicalize($codec->encode($value)), $canonical);
        $decoded = $codec->decode($canonical);
        self::assertInstanceOf(AvroMapValue::class, $decoded);
        self::assertSame(['01', '7', 'a', 'b', 'z', 'é'], array_column($decoded->pairs, 0));
        self::assertSame(1, $decoded['é']);
        self::assertSame("\x00\xff", $decoded['a']->bytes);
        self::assertSame('-0', (string) $decoded['7']);
        self::assertSame(PHP_INT_MIN, $decoded['z']);
    }

    public function testCanonicalizeSortsEveryNestedMapAndKeepsOtherFrames(): void
    {
        $codec = new AvroPayloadCodec();
        $inner = ['y' => 1, 'x' => [['b' => true, 'a' => false]]];
        $sorted = ['x' => [['a' => false, 'b' => true]], 'y' => 1];
        self::assertSame($codec->encode([$sorted, 'kept']), AvroPayloadCodec::canonicalize($codec->encode([$inner, 'kept'])));
        foreach ([null, 7, 1.25, 'text', [], AvroMapValue::fromPairs([])] as $plain) {
            self::assertSame($codec->encode($plain), AvroPayloadCodec::canonicalize($codec->encode($plain)));
        }
    }

    /** @return iterable<string, array{mixed}> */
    public static function invalidParsedDatums(): iterable
    {
        yield 'long as bool' => [['value' => ['durable_workflow.protocol.LongValue' => ['long' => true]]]];
        yield 'long out of range' => [['value' => ['durable_workflow.protocol.LongValue' => ['long' => 9.3e18]]]];
        yield 'infinite double' => [['value' => ['durable_workflow.protocol.DoubleValue' => ['double' => INF]]]];
        yield 'nan double' => [['value' => ['durable_workflow.protocol.DoubleValue' => ['double' => NAN]]]];
        yield 'quoted double' => [['value' => ['durable_workflow.protocol.DoubleValue' => ['double' => '7']]]];
        yield 'boolean as int' => [['value' => ['durable_workflow.protocol.BooleanValue' => ['boolean' => 1]]]];
        yield 'bytes above U+00FF' => [['value' => ['durable_workflow.protocol.BytesValue' => ['bytes' => 'Ā']]]];
        yield 'invalid UTF-8 string' => [['value' => ['durable_workflow.protocol.StringValue' => ['string' => "\xed\xb0\x80"]]]];
        yield 'invalid UTF-8 map key' => [['value' => ['durable_workflow.protocol.MapValue' => ['entries' => ["\xed\xa0\x80" => ['value' => null]]]]]];
        yield 'map as string' => [['value' => ['durable_workflow.protocol.MapValue' => ['entries' => 'x']]]];
        yield 'items as map' => [['value' => ['durable_workflow.protocol.ArrayValue' => ['items' => ['a' => ['value' => null]]]]]];
        yield 'short branch' => [['value' => ['LongValue' => ['long' => 7]]]];
        yield 'extra root member' => [['value' => null, 'other' => null]];
        yield 'extra branch member' => [['value' => ['durable_workflow.protocol.LongValue' => ['long' => 7, 'other' => 1]]]];
        yield 'two branches' => [['value' => ['durable_workflow.protocol.LongValue' => ['long' => 7], 'durable_workflow.protocol.DoubleValue' => ['double' => 7.0]]]];
        yield 'plain value' => [['value' => 7]];
        yield 'list' => [[]];
        yield 'scalar' => [7];
    }

    #[DataProvider('invalidParsedDatums')]
    public function testAParsedDatumIsCheckedBeforeItIsEncoded(mixed $datum): void
    {
        $this->expectException(AvroJsonException::class);
        AvroJsonCodec::datumToBlob($datum);
    }

    public function testAParsedDoubleFollowsItsBranchNotPhpsNumberType(): void
    {
        $codec = new AvroPayloadCodec();
        self::assertSame($codec->encode(7.0), AvroJsonCodec::datumToBlob(['value' => ['durable_workflow.protocol.DoubleValue' => ['double' => 7]]]));
        self::assertSame($codec->encode(7), AvroJsonCodec::datumToBlob(['value' => ['durable_workflow.protocol.LongValue' => ['long' => 7]]]));
        self::assertRefused('invalid_long', static fn () => AvroJsonCodec::datumToBlob(['value' => ['durable_workflow.protocol.LongValue' => ['long' => 7.0]]]));
        // Associative decoding turns the decimal key "7" into an integer; it is still the string key.
        self::assertSame($codec->encode(AvroMapValue::fromPairs([['7', null]])), AvroJsonCodec::datumToBlob(json_decode(
            '{"value":{"durable_workflow.protocol.MapValue":{"entries":{"7":{"value":null}}}}}', true)));
    }

    private static function assertRefused(string $reason, \Closure $operation): void
    {
        try {
            $operation();
            self::fail("Expected the {$reason} refusal.");
        } catch (AvroJsonException $refusal) {
            self::assertSame($reason, $refusal->reason);
        }
    }

    /** JSON structure equality that keeps each branch's numeric kind; a double may be spelled as an integer. */
    private static function assertSameJson(mixed $expected, mixed $actual): void
    {
        if ($expected instanceof \stdClass && $actual instanceof \stdClass) {
            // Member order is free in Avro JSON; the conversion writes maps in UTF-8 key order.
            $keys = static function (\stdClass $object): array {
                $names = array_map('strval', array_keys(get_object_vars($object)));
                sort($names, SORT_STRING);

                return $names;
            };
            self::assertSame($keys($expected), $keys($actual));
            foreach (get_object_vars($expected) as $key => $value) {
                self::assertSameJson($value, $actual->{$key});
            }

            return;
        }
        if (is_array($expected) && is_array($actual)) {
            self::assertCount(count($expected), $actual);
            foreach ($expected as $index => $value) {
                self::assertSameJson($value, $actual[$index]);
            }

            return;
        }
        if (is_float($expected) || is_float($actual)) {
            self::assertIsNumeric($expected);
            self::assertIsNumeric($actual);
            self::assertSame((float) $expected, (float) $actual);
            self::assertSame(str_starts_with((string) (float) $expected, '-'), str_starts_with((string) (float) $actual, '-'));

            return;
        }
        self::assertSame($expected, $actual);
    }
}
