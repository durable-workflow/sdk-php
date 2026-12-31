<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\CancelledScopeAwaitWorkflow as Awaits;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * What the workflow gets when it awaits something in a scope that is cancelled. Whatever has ended or needs no waiting goes on.
 * All else ends with the cancellation of the scope.
 *
 * The fixture holds runs of Integration\CancelledScopeAwaitTest, which replays all of its own too.
 */
final class CancelledScopeAwaitReplayTest extends TestCase
{
    /** @param array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} $run */
    #[DataProvider('runs')]
    public function testARecordedRunEndsTheSameInAReplay(string $name, array $run): void
    {
        [$step, $place] = explode(', ', $name, 2);
        $codec = new AvroPayloadCodec();
        $history = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history']);

        $result = (new Replayer($codec))->replay((new Awaits())->run(...), $history, [$step, $place], 'queue',
            ['workflow_type' => 'awaits', 'workflow_id' => $run['workflow_id'], 'run_id' => $run['run_id']]);

        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertSame(self::expected()[$name], $codec->decodeEnvelope($result->commands[0]['result']));
    }

    /** @return iterable<string, array{string, array<string, mixed>}> */
    public static function runs(): iterable
    {
        foreach (json_decode((string) file_get_contents(__DIR__.'/fixtures/cancelled-scope-awaits.json'), true, flags: JSON_THROW_ON_ERROR) as $name => $run) {
            yield $name => [$name, $run];
        }
    }

    /** @return array<string, string> */
    public static function expected(): array
    {
        $expected = [];
        foreach (Awaits::PLACES as $place) {
            $expected += array_fill_keys(array_map(static fn (string $step): string => "{$step}, {$place}", Awaits::OPEN), 'cancelled: stop');
            foreach (Awaits::ENDED as $step => $end) {
                $expected["{$step}, {$place}"] = $end;
            }
        }

        return $expected + [
            'true condition, at once' => 'got true',
            'true condition, after the cancellation' => 'got true',
            'false condition, at once' => 'cancelled: stop',
            'false condition, after the cancellation' => 'cancelled: stop',
        ];
    }

    /** What the workflow of an exported run returns in a replay. */
    public static function replayed(string $export): string
    {
        $codec = new AvroPayloadCodec();
        try {
            $result = (new Replayer($codec))->replayPortableHistory((new Awaits())->run(...), $export, 'queue');
        } catch (\Throwable $error) {
            return $error::class.': '.$error->getMessage();
        }
        $last = $result->commands[array_key_last($result->commands) ?? 0] ?? [];

        return ($last['type'] ?? null) === 'complete_workflow' ? (string) $codec->decodeEnvelope($last['result']) : json_encode([$last, $result->terminalFailure?->getMessage()], JSON_THROW_ON_ERROR);
    }
}
