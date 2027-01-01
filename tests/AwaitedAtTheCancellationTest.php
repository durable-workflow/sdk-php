<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\AwaitedAtTheCancellationWorkflow;
use DurableWorkflow\Tests\Support\StepsOfACancelledRunWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that AwaitedAtTheCancellationLiveTest recorded on Server 3.84.0. */
final class AwaitedAtTheCancellationTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/awaited-at-the-cancellation/sdk-3.80.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testARunReplaysFromEveryPointToItsResult(string $form, array $history): void
    {
        $pause = AwaitedAtTheCancellationWorkflow::$pause;
        AwaitedAtTheCancellationWorkflow::$pause = 0;
        try {
            self::assertSame('WorkflowCompleted', array_pop($history)['event_type']);
            $start = $history[0]['payload'];
            for ($length = 2; $length <= count($history); ++$length) {
                $commands = (new Replayer(new AvroPayloadCodec()))->replay(AwaitedAtTheCancellationWorkflow::run(...), array_slice($history, 0, $length), [$form], 'awaited',
                    ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'awaited', 'run_id' => $start['workflow_run_id']])->commands;
            }
        } finally {
            AwaitedAtTheCancellationWorkflow::$pause = $pause;
        }

        self::assertSame(['complete_workflow'], array_column($commands ?? [], 'type'));
        self::assertSame(AwaitedAtTheCancellationWorkflow::SEEN[$form], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }

    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function cancelledRuns(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/awaited-at-the-cancellation/run-sdk-3.80.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /**
     * The last activity gets what the awaits gave. The replay compares it with the recorded argument.
     *
     * @param list<array<string, mixed>> $history
     */
    #[DataProvider('cancelledRuns')]
    public function testACancelledRunReplaysFromEveryPoint(string $form, array $history): void
    {
        $pause = StepsOfACancelledRunWorkflow::$pause;
        StepsOfACancelledRunWorkflow::$pause = 0;
        try {
            self::assertSame('WorkflowCancelled', array_pop($history)['event_type']);
            $start = $history[0]['payload'];
            $replay = static fn (int $length): ReplayResult => (new Replayer(new AvroPayloadCodec()))->replay(StepsOfACancelledRunWorkflow::run(...), array_slice($history, 0, $length), [$form], 'awaited',
                ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'open steps', 'run_id' => $start['workflow_run_id']]);
            $noted = array_search('ActivityScheduled', array_reverse(array_column($history, 'event_type'), true), true);
            self::assertIsInt($noted);
            for ($length = 2; $length < $noted; ++$length) {
                $replay($length);
            }
            $commands = $replay($noted)->commands;
            self::assertSame(['schedule_activity'], array_column($commands, 'type'));
            self::assertSame([0, [StepsOfACancelledRunWorkflow::SEEN[$form], StepsOfACancelledRunWorkflow::SEEN[$form]]],
                (new AvroPayloadCodec())->decodeEnvelope($commands[0]['arguments']));

            $this->expectException(WorkflowCancelled::class);
            $replay(count($history));
        } finally {
            StepsOfACancelledRunWorkflow::$pause = $pause;
        }
    }
}
