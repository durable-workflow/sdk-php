<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Tests\Support\LocalActivityFailureDetailsScenario;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class LocalActivityFailureDetailsTest extends TestCase
{
    #[DataProvider('callbackModes')]
    public function testAdmittedDetailsMatchTheCommandFirstCatchAndColdReplay(bool $cooperative): void
    {
        if ($cooperative && !CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Supervised callback requires Unix process control.');
        }
        $text = str_repeat('ÿ', 24554);
        $envelope = (new AvroPayloadCodec())->envelope(['text' => $text]);
        self::assertSame(65534, JsonDocument::size($envelope));
        self::assertGreaterThan(65536, strlen(json_encode($envelope, JSON_THROW_ON_ERROR)));

        $observed = LocalActivityFailureDetailsScenario::run(['text' => $text], cooperative: $cooperative);
        self::assertSame($envelope, $observed['commands'][0]['failure_details']);
        $caught = $this->assertFailureAndReplay($observed);
        self::assertSame('avro', $caught['codec']);
        self::assertSame(hash('sha256', $text), $caught['details_hash']);
    }

    /** @return iterable<string, array{bool}> */
    public static function callbackModes(): iterable
    {
        yield 'direct' => [false];
        yield 'supervised' => [true];
    }

    #[DataProvider('omittedDetails')]
    public function testUnadmittedDetailsAreAbsentAtBothCatches(array $details, ?int $version, int $maximum, ?int $requestLimit): void
    {
        $observed = LocalActivityFailureDetailsScenario::run($details, $version, $maximum, $requestLimit);
        self::assertArrayNotHasKey('failure_details', $observed['commands'][0]);
        $caught = $this->assertFailureAndReplay($observed);
        self::assertNull($caught['codec']);
        self::assertNull($caught['details_hash']);
    }

    /** @return iterable<string, array{array<string, mixed>, ?int, int, ?int}> */
    public static function omittedDetails(): iterable
    {
        yield 'legacy' => [['text' => 'closed'], null, 65536, null];
        yield 'unsupported version' => [['text' => 'closed'], 2, 65536, null];
        yield 'smaller advertised limit' => [['text' => 'closed'], 1, 32, null];
        yield 'oversized' => [['text' => str_repeat('ÿ', 24555)], 1, 65536, null];
        yield 'invalid Avro value' => [['text' => new \stdClass()], 1, 65536, null];
        yield 'pre-observation transport limit' => [['text' => str_repeat('ÿ', 24554)], 1, 65536, 32768];
    }

    #[DataProvider('structuralLimits')]
    public function testNativeV1StructuralLimitsAgreeAtBothCatches(array $details, bool $admitted, bool $cooperative): void
    {
        if ($cooperative && !CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Supervised callback requires Unix process control.');
        }
        $envelope = (new AvroPayloadCodec())->envelope($details);
        self::assertLessThan(65536, JsonDocument::size($envelope));

        $observed = LocalActivityFailureDetailsScenario::run($details, cooperative: $cooperative);
        $caught = $this->assertFailureAndReplay($observed);
        if ($admitted) {
            self::assertSame($envelope, $observed['commands'][0]['failure_details']);
            self::assertSame('avro', $caught['codec']);
            self::assertSame(hash('sha256', 'closed'), $caught['details_hash']);
        } else {
            self::assertArrayNotHasKey('failure_details', $observed['commands'][0]);
            self::assertNull($caught['codec']);
            self::assertNull($caught['details_hash']);
        }
    }

    /** @return iterable<string, array{array<string, mixed>, bool, bool}> */
    public static function structuralLimits(): iterable
    {
        $atDepth = null;
        for ($depth = 1; $depth < 63; ++$depth) {
            $atDepth = [$atDepth];
        }
        $belowDepth = $atDepth;
        $atDepth = [$atDepth];
        $aboveDepth = AvroMapValue::fromPairs([['child', $atDepth]]);
        // The outer details map, text and inner array consume three Value visits.
        foreach (self::callbackModes() as $mode => [$cooperative]) {
            yield "{$mode} width below limit" => [['text' => 'closed', 'shape' => array_fill(0, 16380, null)], true, $cooperative];
            yield "{$mode} width at limit" => [['text' => 'closed', 'shape' => array_fill(0, 16381, null)], true, $cooperative];
            yield "{$mode} width above limit" => [['text' => 'closed', 'shape' => array_fill(0, 16382, null)], false, $cooperative];
            yield "{$mode} depth below limit" => [['text' => 'closed', 'shape' => $belowDepth], true, $cooperative];
            yield "{$mode} depth at limit" => [['text' => 'closed', 'shape' => $atDepth], true, $cooperative];
            yield "{$mode} depth above limit" => [['text' => 'closed', 'shape' => $aboveDepth], false, $cooperative];
        }
    }

    /** @param array{commands: list<array<string, mixed>>, cold_commands: list<array<string, mixed>>} $observed
     * @return array<string, mixed>
     */
    private function assertFailureAndReplay(array $observed): array
    {
        self::assertSame(['record_local_activity', 'complete_workflow'], array_column($observed['commands'], 'type'));
        $record = $observed['commands'][0];
        self::assertSame(LocalActivityFailureDetailsScenario::FAILURE_TYPE, $record['exception_type']);
        self::assertTrue($record['non_retryable']);
        self::assertCount(1, $record['attempts']);
        self::assertArrayNotHasKey('failure_details', $record['attempts'][0]);
        self::assertSame(['complete_workflow'], array_column($observed['cold_commands'], 'type'));
        $fresh = $observed['commands'][1]['result'];
        self::assertSame($fresh, $observed['cold_commands'][0]['result']);
        $caught = (new AvroPayloadCodec())->decodeEnvelope($fresh);
        self::assertSame(ActivityFailed::class, $caught['class']);
        self::assertSame(LocalActivityFailureDetailsScenario::FAILURE_TYPE, $caught['type']);
        self::assertTrue($caught['non_retryable']);

        return $caught;
    }
}
