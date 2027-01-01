<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\AwaitClockWorkflow;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that AwaitClockLiveTest recorded on Server 3.84.0: replayed from the start, they read the same times (#1024). */
final class AwaitClockTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/await-clock/sdk-3.79.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testAReplayReadsTheSameTimes(string $form, array $history): void
    {
        $codec = new AvroPayloadCodec();
        $recorded = $codec->decodeEnvelope(array_pop($history)['payload']['output'] ?? null);
        $start = $history[0]['payload'];

        $commands = (new Replayer($codec))->replay(AwaitClockWorkflow::run(...), $history, [$form], 'clock',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'await clock', 'run_id' => $start['workflow_run_id']])->commands;

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        $times = $codec->decodeEnvelope($commands[0]['result']);
        self::assertSame($recorded, $times);
        AwaitClockWorkflow::check($form, $history, $times);
    }
}
