<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\NeverStartedMemberWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that NeverStartedMemberLiveTest recorded on Server 3.85.0. */
final class NeverStartedMemberTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/never-started/sdk-3.80.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $where => $history) {
            yield $where => [$where, $history];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testARunReplaysFromEveryPointToItsResult(string $where, array $history): void
    {
        self::assertSame('WorkflowCompleted', array_pop($history)['event_type']);
        for ($length = 2; $length < count($history); ++$length) {
            self::replay($where, array_slice($history, 0, $length));
        }
        $commands = self::replay($where, $history)->commands;

        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame(NeverStartedMemberWorkflow::SEEN[$where], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }

    public function testTheTaskThatCancelsTheScopeStartsNothing(): void
    {
        [$where, $history] = iterator_to_array(self::runs())['outside, in the same task'];

        self::assertSame('request_scope_cancellation', array_slice(array_column(self::replay($where, array_slice($history, 0, 3))->commands, 'type'), -1)[0]);
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(string $where, array $history): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay(NeverStartedMemberWorkflow::run(...), $history, [$where, 'activity'], 'never',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'never started', 'run_id' => $start['workflow_run_id']]);
    }
}
