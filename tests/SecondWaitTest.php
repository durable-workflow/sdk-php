<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\CancelledSecondWaitWorkflow;
use DurableWorkflow\Tests\Support\SecondWaitWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * Runs that SecondWaitLiveTest recorded on Server 3.84.0. In one, the first time limit passes while the worker starts the
 * second wait, so the Server records the end of the first wait before the second one (#1022).
 */
final class SecondWaitTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/second-waits/sdk-3.79.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testARunReplaysFromEveryPointToItsResult(string $form, array $history): void
    {
        self::assertSame('WorkflowCompleted', array_pop($history)['event_type']);
        for ($length = 2; $length < count($history); ++$length) {
            self::replay($form, array_slice($history, 0, $length));
        }
        $commands = self::replay($form, $history)->commands;

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame(SecondWaitWorkflow::RESULTS[$form], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }

    public function testAConditionThatWinsInThisTaskHasItsResultAtOnce(): void
    {
        [$form, $history] = iterator_to_array(self::runs())['the winner at once'];
        $satisfied = array_search('ConditionWaitSatisfied', array_column($history, 'event_type'), true);
        self::assertIsInt($satisfied);

        self::assertSame(['resolve_condition_wait', 'start_timer'], array_column(self::replay($form, array_slice($history, 0, $satisfied))->commands, 'type'));
    }

    /** The replay compares what the workflow saw with the recorded activity's argument. */
    #[TestWith(['scope'])]
    #[TestWith(['run'])]
    public function testTheCleanupAwaitsTheConditionAgain(string $cancelled): void
    {
        $codec = new AvroPayloadCodec();
        $history = json_decode((string) file_get_contents(__DIR__.'/fixtures/second-waits/cancelled-sdk-3.79.0.json'), true, flags: JSON_THROW_ON_ERROR)[$cancelled];
        $noted = array_values(array_filter($history, static fn (array $event): bool => $event['event_type'] === 'ActivityCompleted'));
        self::assertSame(CancelledSecondWaitWorkflow::SEEN[$cancelled], $codec->decodeEnvelope($noted[0]['payload']['result']));
        $start = $history[0]['payload'];

        if ($cancelled === 'run') {
            $this->expectException(WorkflowCancelled::class);
        }
        $commands = (new Replayer($codec))->replay(CancelledSecondWaitWorkflow::run(...), $history, [$cancelled], 'waits', ['workflow_id' => $start['workflow_instance_id'],
            'workflow_type' => 'cancelled second wait', 'run_id' => $start['workflow_run_id']])->commands;
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame(CancelledSecondWaitWorkflow::SEEN[$cancelled], $codec->decodeEnvelope($commands[0]['result']));
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(string $form, array $history): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay(SecondWaitWorkflow::run(...), $history, [$form], 'waits',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'second wait', 'run_id' => $start['workflow_run_id']]);
    }
}
