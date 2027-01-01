<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\NeverStartedMemberWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that NeverStartedMemberLiveTest recorded on Server 3.84.0. */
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

    public function testTheWorkflowWaitsForTheCancellationAndStartsNothing(): void
    {
        [$where, $history] = iterator_to_array(self::runs())['outside, in the same task'];

        self::assertSame(['open_condition_wait'], array_slice(array_column(self::replay($where, array_slice($history, 0, 3))->commands, 'type'), -1));
    }

    /** An update cancelled the scope while the workflow started the member. So the request is in history first, and the step stays. */
    public function testAStepThatHistoryHasStaysAlthoughAnUpdateCancelledTheScopeMeanwhile(): void
    {
        $runs = iterator_to_array(self::runs());
        [$where, $history] = $runs['outside, without a cancellation'];
        $at = array_search('ActivityScheduled', array_column($history, 'event_type'), true);
        self::assertIsInt($at);
        $place = $history[$at]['payload']['sequence'];
        $ids = static fn (array $events): array => [$events[0]['payload']['workflow_run_id'], $events[0]['payload']['workflow_instance_id'], $events[2]['payload']['scope_id']];
        $cancelled = $runs['outside, in the same task'][1];
        $requests = array_values(array_filter($cancelled, static fn (array $event): bool => in_array($event['event_type'], ['CancellationScopeRequested', 'ScopeCancellationRequested'], true)));
        $requests = json_decode(str_replace($ids($cancelled), $ids($history), json_encode($requests, JSON_THROW_ON_ERROR)), true, flags: JSON_THROW_ON_ERROR);
        $requests[1]['payload'] = ['sequence' => $place, 'update_id' => 'update-1'] + $requests[1]['payload'];
        for ($index = $at; $index < count($history); ++$index) {
            if (isset($history[$index]['payload']['activity'])) {
                ++$history[$index]['payload']['sequence'];
                ++$history[$index]['payload']['activity']['sequence'];
            }
        }
        array_splice($history, $at, 0, $requests);
        foreach ($history as $index => $event) {
            $history[$index]['sequence'] = $index + 1;
        }
        array_pop($history);

        $commands = self::replay($where, $history)->commands;
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertSame(['result', 'result'], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['result']));
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(string $where, array $history): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay(NeverStartedMemberWorkflow::run(...), $history, [$where, 'activity'], 'never',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'never started', 'run_id' => $start['workflow_run_id']]);
    }
}
