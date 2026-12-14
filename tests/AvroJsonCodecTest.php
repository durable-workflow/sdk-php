<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroJsonCodec;
use DurableWorkflow\Codec\AvroJsonException;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Transport\AvroJsonPayloads;
use DurableWorkflow\Transport\JsonDocument;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Avro JSON form of the fixed Value schema (server#1598).
 *
 * The vectors are the Server's `tests/Fixtures/Codec/avro-json-value-v2.json`
 * (map member order kept, server#1794) and `avro-json-value-v1.json` (the
 * first revision, maps in UTF-8 key order), vendored byte for byte to
 * `tests/fixtures/avro-json/` and pinned by commit and SHA-256 (see the README
 * next to them). v2 holds 28 valid datums with their exact wire bytes, v1 26,
 * and each holds 40 refusals with the Server's error names.
 */
final class AvroJsonCodecTest extends TestCase
{
    /** Version => [fixture, server commit, SHA-256, valid count, invalid count]. */
    private const FIXTURES = [
        'v2' => [__DIR__.'/fixtures/avro-json/avro-json-value-v2.json', 'e40083a24c2a14d204fa54ec99d879b805beec06',
            '974c20d169f5c5927df2ef8f7da0d8cb62e35c403a589b6d3329d467e5361626', 28, 40],
        'v1' => [__DIR__.'/fixtures/avro-json/avro-json-value-v1.json', 'dadc8e016634b5acc52d6dfe80f44b8ab234a5e8',
            '4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f', 26, 40],
    ];
    /**
     * v1 vectors whose text lists map members out of UTF-8 key order. v1 pins the sorted bytes; the
     * member-order conversion writes the bytes v2 pins, so these compare in canonical order and by value.
     */
    private const V1_SORTED_ONLY = ['nested-map-reversed'];

    /** @return array<string, mixed> */
    private static function vectors(string $version): array
    {
        /** @var array<string, mixed> */
        return json_decode((string) file_get_contents(self::FIXTURES[$version][0]), true, 512, JSON_THROW_ON_ERROR);
    }

    /** @return iterable<string, array{string, array<string, string>}> */
    public static function validVectors(): iterable
    {
        foreach (array_keys(self::FIXTURES) as $version) {
            foreach (self::vectors($version)['valid'] as $case) {
                yield "{$version} {$case['id']}" => [$version, $case];
            }
        }
    }

    /** @return iterable<string, array{array<string, string>}> */
    public static function invalidVectors(): iterable
    {
        foreach (array_keys(self::FIXTURES) as $version) {
            foreach (self::vectors($version)['invalid'] as $case) {
                yield "{$version} {$case['id']}" => [$case];
            }
        }
    }

    public function testTheVendoredVectorsAreThePinnedServerFiles(): void
    {
        $readme = (string) file_get_contents(__DIR__.'/fixtures/avro-json/README.md');
        foreach (self::FIXTURES as $version => [$fixture, $commit, $sha256, $valid, $invalid]) {
            self::assertSame(40, strlen($commit));
            self::assertSame($sha256, hash_file('sha256', $fixture), $version);
            self::assertStringContainsString($commit, $readme);
            self::assertStringContainsString($sha256, $readme);
            $document = self::vectors($version);
            self::assertSame("durable-workflow.server-parity-avro-json-value/{$version}", $document['fixture_schema']);
            self::assertSame(['codec' => 'avro', 'fingerprint' => AvroPayloadCodec::VALUE_SCHEMA_FINGERPRINT_HEX], $document['protocol']);
            self::assertSame([$valid, $invalid], [count($document['valid']), count($document['invalid'])]);
        }
        $v2 = array_column(self::vectors('v2')['valid'], 'id');
        self::assertContains('map-member-order-kept', $v2);
        self::assertContains('map-sorted-members', $v2);
    }

    /** @param array<string, string> $case */
    #[DataProvider('validVectors')]
    public function testValidVectorsConvertBothWays(string $version, array $case): void
    {
        $wire = $case['wire_base64'];
        if ($version === 'v1' && in_array($case['id'], self::V1_SORTED_ONLY, true)) {
            $this->assertV1SortedVector($case);

            return;
        }
        // Avro JSON text -> the exact wire bytes, members in the order written, as the Server reads it.
        self::assertSame($wire, AvroJsonCodec::transcode($case['avro_json']));
        // The response path reads a datum the transport already decoded.
        self::assertSame($wire, AvroJsonCodec::datumToBlob(json_decode($case['avro_json'], true, 512, JSON_THROW_ON_ERROR)));
        self::assertSame($wire, AvroJsonCodec::datumToBlob(json_decode($case['avro_json'], false, 512, JSON_THROW_ON_ERROR)));
        // Wire bytes -> an Avro JSON datum with the same members in the same order, which reads back to the same bytes.
        $datum = AvroJsonCodec::blobToDatum($wire);
        $text = JsonDocument::encode($datum);
        self::assertSameJson(json_decode($case['avro_json'], false, 512, JSON_THROW_ON_ERROR), json_decode($text, false, 512, JSON_THROW_ON_ERROR));
        self::assertSame($wire, AvroJsonCodec::transcode($text));
        self::assertSame($wire, AvroJsonCodec::transcode((string) json_encode($datum, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION)));
    }

    /**
     * v1 pins the sorted bytes of a map written out of key order. The member-order conversion gives the
     * same value with the members in the order written: equal to the v1 bytes in canonical map order and
     * decoded, and exactly the v2 bytes of the same case.
     *
     * @param array<string, string> $case
     */
    private function assertV1SortedVector(array $case): void
    {
        $codec = new AvroPayloadCodec();
        $wire = $case['wire_base64'];
        $converted = AvroJsonCodec::transcode($case['avro_json']);
        self::assertNotSame($wire, $converted, 'The v1 case no longer lists members out of key order.');
        self::assertSame($wire, AvroPayloadCodec::canonicalize($converted));
        self::assertSame($wire, AvroPayloadCodec::canonicalize(
            AvroJsonCodec::datumToBlob(json_decode($case['avro_json'], true, 512, JSON_THROW_ON_ERROR))));
        self::assertEquals($codec->decode($wire), $codec->decode($converted));
        $v2 = array_column(self::vectors('v2')['valid'], 'wire_base64', 'id');
        self::assertSame($v2[$case['id']], $converted);
        // The v1 bytes themselves still convert both ways, members in their (sorted) entry order.
        self::assertSame($wire, AvroJsonCodec::transcode(JsonDocument::encode(AvroJsonCodec::blobToDatum($wire))));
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

    public function testMapsKeepTheirEntryOrderBothWaysAndKeepEveryBranch(): void
    {
        $codec = new AvroPayloadCodec();
        $order = ['é', 'b', '01', 'a', '7', 'z'];
        $value = AvroMapValue::fromPairs([['é', 1], ['b', [null, AvroMapValue::fromPairs([])]], ['01', 2.5],
            ['a', AvroBinaryValue::fromBytes("\x00\xff")], ['7', -0.0], ['z', PHP_INT_MIN]]);
        $blob = $codec->encode($value);
        $datum = AvroJsonCodec::blobToDatum($blob);
        $entries = $datum['value']['durable_workflow.protocol.MapValue']['entries'];
        self::assertSame($order, array_map('strval', array_keys(get_object_vars($entries))));
        $text = JsonDocument::encode($datum);
        self::assertStringContainsString('"7":{"value":{"durable_workflow.protocol.DoubleValue":{"double":-0.0}}}', $text);
        self::assertStringContainsString('{"bytes":"'."\\u0000".'ÿ"}', $text);
        self::assertStringContainsString('{"long":-9223372036854775808}', $text);
        self::assertStringContainsString('"entries":{}', $text);
        // Back to the very bytes the SDK wrote, by every reader: not re-sorted.
        self::assertSame($blob, AvroJsonCodec::transcode($text));
        self::assertSame($blob, AvroJsonCodec::datumToBlob(json_decode($text, true)));
        self::assertSame($blob, AvroJsonCodec::datumToBlob(json_decode($text, false)));
        self::assertNotSame(AvroPayloadCodec::canonicalize($blob), $blob);
        $decoded = $codec->decode($blob);
        self::assertInstanceOf(AvroMapValue::class, $decoded);
        self::assertSame($order, array_column($decoded->pairs, 0));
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

    /**
     * json_decode() keeps member order in both modes, but associative decoding turns decimal keys into
     * integer keys and an empty object into an empty list. Neither may reorder or retype a map (server#1794).
     */
    public function testParsedMapsKeepMemberOrderThroughJsonDecodePitfalls(): void
    {
        $codec = new AvroPayloadCodec();
        $long = static fn (int $value): string => '{"value":{"durable_workflow.protocol.LongValue":{"long":'.$value.'}}}';
        $map = static fn (string $members): string => '{"value":{"durable_workflow.protocol.MapValue":{"entries":{'.$members.'}}}}';
        $inner = $map('"z":'.$long(1).',"10":'.$long(2).',"2":'.$long(3));
        $text = $map('"b":'.$long(1).',"7":'.$inner.',"a":'.$map('').',"-1":'.$long(4).',"":'.$long(5).',"07":'.$long(6));
        $expected = $codec->encode(AvroMapValue::fromPairs([
            ['b', 1],
            ['7', AvroMapValue::fromPairs([['z', 1], ['10', 2], ['2', 3]])],
            ['a', AvroMapValue::fromPairs([])],
            ['-1', 4], ['', 5], ['07', 6],
        ]));
        self::assertSame($expected, AvroJsonCodec::transcode($text));
        self::assertSame($expected, AvroJsonCodec::datumToBlob(json_decode($text, true, 512, JSON_THROW_ON_ERROR)));
        self::assertSame($expected, AvroJsonCodec::datumToBlob(json_decode($text, false, 512, JSON_THROW_ON_ERROR)));
        // And back: the same members in the same order, numeric names and the empty map kept as JSON objects.
        self::assertSame(JsonDocument::encode(json_decode($text, false)), JsonDocument::encode(AvroJsonCodec::blobToDatum($expected)));
        // A decoded PHP array with integer keys is still read in its own order.
        $decoded = $codec->decode($expected);
        self::assertSame(['b', 7, 'a', -1, '', '07'], array_keys(is_array($decoded) ? $decoded : $decoded->toArray()));
    }

    /**
     * The response normalizer, fed what the transport decodes (associative arrays), writes each map in
     * the order its members arrived, at every depth, so it returns the frame the Server stored.
     */
    public function testAnAvroJsonAnswerNormalizesToTheStoredFrame(): void
    {
        $codec = new AvroPayloadCodec();
        $value = ['b' => 1, 'a' => ['y' => true, 'x' => [['d' => null, 'c' => 'v']]], 'B' => 'three'];
        $stored = $codec->encode($value);
        self::assertNotSame(AvroPayloadCodec::canonicalize($stored), $stored);
        $answer = ['task' => ['history_events' => [['payload' => ['result' => [
            'codec' => AvroJsonCodec::CODEC, 'value' => AvroJsonCodec::blobToDatum($stored),
        ]]]]]];
        $wire = json_decode(JsonDocument::encode($answer), true, 512, JSON_THROW_ON_ERROR);
        $normalized = AvroJsonPayloads::normalize($wire);
        $envelope = $normalized['task']['history_events'][0]['payload']['result'];
        self::assertSame(['codec' => 'avro', 'blob' => $stored], $envelope);
        self::assertSame($value, $codec->decode($envelope['blob']));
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
            // Member order is part of the value (server#1794): the conversion keeps each map's order.
            $keys = static fn (\stdClass $object): array => array_map('strval', array_keys(get_object_vars($object)));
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
