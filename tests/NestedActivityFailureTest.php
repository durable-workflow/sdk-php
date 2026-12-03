<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Tests\Support\ApplicationFailureFixture;
use DurableWorkflow\Tests\Support\LocalActivityFailureDetailsScenario;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

final class NestedActivityFailureTest extends TestCase
{
    /** @param array<string, mixed> $expected */
    #[DataProvider('localCases')]
    public function testLocalFirstCatchAndColdReplayUseTheSharedClassification(
        Throwable $error,
        array $expected,
        bool $cooperative,
    ): void {
        if ($cooperative && !CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Supervised callback requires Unix process control.');
        }
        $observed = LocalActivityFailureDetailsScenario::runFailure($error, cooperative: $cooperative);
        $record = $observed['commands'][0];
        self::assertSame($expected['exception_type'], $record['exception_type']);
        self::assertSame($expected['message'], $record['message']);
        self::assertSame($expected['non_retryable'], $record['non_retryable']);
        self::assertSame($expected['details'], $record['failure_details'] ?? null);
        self::assertCount(1, $record['attempts']);

        $first = $observed['commands'][1]['result'];
        self::assertSame($first, $observed['cold_commands'][0]['result']);
        $caught = (new AvroPayloadCodec())->decodeEnvelope($first);
        self::assertSame(ActivityFailed::class, $caught['class']);
        self::assertSame($expected['exception_type'], $caught['type']);
        self::assertSame($expected['message'], $caught['message']);
        self::assertSame($expected['non_retryable'], $caught['non_retryable']);
        self::assertSame($expected['details'] === null ? null : hash('sha256', $expected['details']['blob']), $caught['details_avro_hash']);
    }

    /** @return iterable<string, array{Throwable, array<string, mixed>, bool}> */
    public static function localCases(): iterable
    {
        foreach (['direct' => false, 'supervised' => true] as $mode => $cooperative) {
            foreach (ApplicationFailureFixture::cases() as $name => [$error, $expected]) {
                if ($expected['non_retryable']) {
                    yield "{$mode} {$name}" => [$error, $expected, $cooperative];
                }
            }
        }
    }

    public function testThePublicExceptionPreservesTheOriginalPhpCauseChain(): void
    {
        $inner = new ActivityFailure('ledger.period_closed', 'The ledger is closed', 7);
        $wrapper = new RuntimeException('Posting failed', previous: $inner);
        $outer = ActivityFailure::nonRetryable('billing.failed', 'The invoice is closed', previous: $wrapper);

        self::assertSame($wrapper, $outer->getPrevious());
        self::assertSame($inner, $outer->getPrevious()->getPrevious());
        self::assertSame(7, $inner->details);
    }
}
