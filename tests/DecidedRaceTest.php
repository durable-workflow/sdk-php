<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\DecidedRaceWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that DecidedRaceLiveTest recorded. */
final class DecidedRaceTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/decided-race/sdk-3.80.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function cancelledRuns(): iterable
    {
        foreach (self::runs() as $form => $run) {
            if (in_array($form, ['run, no time, first', 'run, no time, second', 'run, no time, alone'], true)) {
                yield $form => $run;
            }
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testARunReplaysFromEveryPoint(string $form, array $history): void
    {
        $start = $history[0]['payload'];
        $replay = static fn (int $length): ReplayResult => (new Replayer(new AvroPayloadCodec()))->replay(DecidedRaceWorkflow::run(...), array_slice($history, 0, $length), [$form], 'decided',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'decided race', 'run_id' => $start['workflow_run_id']]);
        $types = array_column($history, 'event_type');
        $noted = (int) array_search('ActivityScheduled', $types, true);
        $waits = array_keys($types, 'ConditionWaitOpened', true);
        for ($length = 2; $length < $noted; ++$length) {
            if ($length > $waits[0] && $length <= $waits[count($waits) - 1]) {
                continue; // The Server records both waits of the group at once.
            }
            $due = $replay($length)->cancellationScopeDelivery;
            if ($types[$length] === 'CancellationScopeDelivered') {
                self::assertNotNull($due, 'The worker has to go on with the prepared delivery.');
            }
        }
        $commands = $replay($noted)->commands;

        self::assertSame(['schedule_activity'], array_column($commands, 'type'));
        self::assertSame([DecidedRaceWorkflow::SEEN[$form]], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['arguments']));
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('cancelledRuns')]
    public function testARunThatIsCancelledWhileTheWaitIsOpenGetsTheCancellationThere(string $form, array $history): void
    {
        $types = array_column($history, 'event_type');
        $open = (int) array_search('TimerScheduled', $types, true) + 1;
        $request = ['sequence' => $open + 1] + $history[(int) array_search('CooperativeCancellationRequested', $types, true)];
        $start = $history[0]['payload'];

        $delivery = (new Replayer(new AvroPayloadCodec()))->replay(DecidedRaceWorkflow::run(...), [...array_slice($history, 0, $open), $request], [$form], 'decided',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'decided race', 'run_id' => $start['workflow_run_id']])->cancellationDelivery;

        self::assertNotNull($delivery);
        self::assertSame(['condition', 1], [$delivery->callKind, $delivery->sequence]);
    }
}
