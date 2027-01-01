<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;
use UnexpectedValueException;

final class PortableReplayHistoryTest extends TestCase
{
    private const KEY = 'published-sdk-replay-fixture';

    public function testASignedHistoryPreservesTheOrderedCauses(): void
    {
        $codec = new AvroPayloadCodec();
        $replayer = new Replayer($codec);
        $expected = [
            'name' => 'Ada',
            'type' => 'ledger.limit_exceeded',
            'message' => 'The ledger limit was exceeded',
            'retry_stopped' => true,
            'detail' => 7,
            'causes' => [
                ['ledger.storage_busy', 'Storage busy at "café/账本".'],
                ['ledger.connection_reset', "Connection reset at worker\\pool.\nRetry later."],
            ],
        ];
        $result = $replayer->replayPortableHistory(self::workflow($codec), self::fixture(), 'php-workers', self::KEY);
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame($expected, $codec->decodeEnvelope($result->commands[0]['result']));

        $legacy = json_decode(self::fixture(), true, flags: JSON_THROW_ON_ERROR)['replay_body']['history_events'];
        foreach ($legacy as &$event) {
            unset($event['payload']['exception']['causes']);
            if ($event['type'] === 'ActivityFailed') {
                $event['payload']['exception_type'] = 'ledger.legacy_limit';
                $event['payload']['message'] = 'Legacy failure message';
                $event['payload']['exception']['non_retryable'] = true;
                $event['payload']['non_retryable'] = false;
            }
        }
        unset($event);
        $expected['causes'] = [];
        $expected['type'] = 'ledger.legacy_limit';
        $expected['message'] = 'Legacy failure message';
        $expected['retry_stopped'] = false;
        $result = $replayer->replay(self::workflow($codec), $legacy, ['Ada'], 'php-workers');
        self::assertSame($expected, $codec->decodeEnvelope($result->commands[0]['result']));

        unset($legacy[3]['payload']['exception_type'], $legacy[3]['payload']['message'], $legacy[3]['payload']['non_retryable']);
        $expected['type'] = null;
        $expected['message'] = 'Activity failed.';
        $result = $replayer->replay(self::workflow($codec), $legacy, ['Ada'], 'php-workers');
        self::assertSame($expected, $codec->decodeEnvelope($result->commands[0]['result']));
    }

    /** A worker reads the fields in the order of history. Otherwise a workflow that makes text of them gives another result in a replay test. */
    public function testAFailureKeepsTheOrderOfItsFields(): void
    {
        $read = null;
        (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(static function (WorkflowContext $context, string $name) use (&$read): void {
            try {
                $context->activity('settle', [$name]);
            } catch (ActivityFailed $failure) {
                $read = json_encode($failure->failure, JSON_THROW_ON_ERROR);
            }
        }, self::fixture(), 'php-workers', self::KEY);

        $events = json_decode(self::fixture(), true, flags: JSON_THROW_ON_ERROR)['replay_body']['history_events'];
        $failed = array_values(array_filter($events, static fn (array $event): bool => $event['type'] === 'ActivityFailed'));
        self::assertSame(json_encode($failed[0]['payload'], JSON_THROW_ON_ERROR), $read);
    }

    /** The run's argument and memo hold an empty map and a map with the keys 0 and 1. */
    public function testAnExportWithEmptyAndNumberedMapsReplays(): void
    {
        $codec = new AvroPayloadCodec();
        $replayer = new Replayer($codec);
        $echo = static fn (WorkflowContext $context, mixed $value): mixed => $value;
        $export = (string) file_get_contents(__DIR__.'/Fixtures/HistoryExports/server-3.77.0-portable.json');
        $result = $replayer->replayPortableHistory($echo, $export, 'shared-echo');
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));

        $changed = str_replace('"empty_map": {}', '"empty_map": null', $export);
        self::assertNotSame($export, $changed);
        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage('Portable history checksum verification failed.');
        $replayer->replayPortableHistory($echo, $changed, 'shared-echo');
    }

    public function testTheWorkflowReadsTheStartOfTheRunBeforeItsFirstStep(): void
    {
        $export = (string) file_get_contents(__DIR__.'/Fixtures/HistoryExports/server-3.77.0-portable.json');
        $started = null;
        (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(static function (WorkflowContext $context, mixed $value) use (&$started): mixed {
            $started = $context->replayNow()->format('Y-m-d\TH:i:s.u\Z');

            return $value;
        }, $export, 'shared-echo');

        self::assertSame(json_decode($export, true, flags: JSON_THROW_ON_ERROR)['replay_body']['workflow']['started_at'], $started);
    }

    public function testChangedOrAmbiguousEnvelopeIsRefusedBeforeTheCallback(): void
    {
        $export = self::fixture();
        $duplicate = str_replace('"schema_version": 1', '"schema_version": 1, "\\u0073chema_version": 1', $export);
        $changed = str_replace('ledger.storage_busy', 'ledger.changed', $export);
        self::assertNotSame($export, $duplicate);
        self::assertNotSame($export, $changed);

        $calls = 0;
        $handler = static function () use (&$calls): void {
            ++$calls;
        };
        $replayer = new Replayer(new AvroPayloadCodec());
        foreach ([[$export, null], [$export, 'wrong'], [$duplicate, self::KEY], [$changed, self::KEY]] as [$document, $key]) {
            try {
                $replayer->replayPortableHistory($handler, $document, 'php-workers', $key);
                self::fail('Invalid portable history reached replay.');
            } catch (UnexpectedValueException) {
                self::assertSame(0, $calls);
            }
        }
    }

    public function testMalformedRetriedFailureIsRefusedDespiteValidIntegrity(): void
    {
        $export = json_decode(self::fixture(), true, flags: JSON_THROW_ON_ERROR);
        unset($export['integrity']);
        $export['replay_body']['history_events'][2]['payload']['exception']['causes'] = [];
        $canonical = json_encode(self::canonical($export),
            JSON_UNESCAPED_SLASHES | JSON_PRESERVE_ZERO_FRACTION | JSON_THROW_ON_ERROR);
        $export['integrity'] = [
            'canonicalization' => 'json-recursive-ksort-v1',
            'checksum_algorithm' => 'sha256',
            'checksum' => hash('sha256', $canonical),
            'signature_algorithm' => 'hmac-sha256',
            'signature' => hash_hmac('sha256', $canonical, self::KEY),
        ];

        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage('Invalid recorded activity failure causes.');
        (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(
            static function (): never {
                self::fail('Invalid recorded causes reached the workflow.');
            },
            json_encode($export, JSON_THROW_ON_ERROR),
            'php-workers',
            self::KEY,
        );
    }

    private static function fixture(): string
    {
        // Signed by the Python 2.41.0 installed-reader fixture for Server #1477.
        $json = file_get_contents(__DIR__.'/Fixtures/PortableHistoryCauses/untracked.json');
        self::assertIsString($json);

        return $json;
    }

    private static function workflow(AvroPayloadCodec $codec): \Closure
    {
        return static function (WorkflowContext $context, string $name) use ($codec): array {
            try {
                $context->activity('settle', [$name]);
                self::fail('The recorded activity did not fail.');
            } catch (ActivityFailed $failure) {
                return [
                    'name' => $name,
                    'type' => $failure->failureType,
                    'message' => $failure->getMessage(),
                    'retry_stopped' => $failure->nonRetryable,
                    'detail' => $codec->decodeEnvelope($failure->failure['exception']['details']),
                    'causes' => array_map(
                        static fn (ActivityFailureCause $cause): array => [$cause->failureType, $cause->message],
                        $failure->causes(),
                    ),
                ];
            }
        };
    }

    private static function canonical(mixed $value): mixed
    {
        if (!is_array($value)) {
            return $value;
        }
        if (!array_is_list($value)) {
            ksort($value, SORT_STRING);
        }

        return array_map(self::canonical(...), $value);
    }
}
