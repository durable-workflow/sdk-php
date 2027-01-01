<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\ReplayClockWorkflow;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that AwaitClockLiveTest recorded on Server 3.84.0: the workflow reads the same times with every length of its history. */
final class ReplayClockTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        foreach (json_decode((string) file_get_contents(__DIR__.'/fixtures/replay-clock/sdk-3.79.0.json'), true, flags: JSON_THROW_ON_ERROR) as $form => $history) {
            yield $form => [$form, array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $history)];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testEveryReplayReadsTheSameTimes(string $form, array $history): void
    {
        $start = $history[0]['payload'];
        $task = ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'replay clock', 'run_id' => $start['workflow_run_id'],
            'replay_clock' => ['started_at' => ReplayClockWorkflow::start($history)]];
        $localActivity = static fn (): array => ['outcome' => 'completed', 'result' => null, 'attempts' => [['attempt_number' => 1, 'outcome' => 'completed', 'heartbeats' => []]]];
        $seen = [];
        for ($length = 2; $length < count($history); ++$length) {
            // The task that finds a condition true began when the Server says that the wait ended.
            $ends = array_filter(array_slice($history, $length), static fn (array $event): bool => isset($event['payload']['resolved_at']));
            (new Replayer(new AvroPayloadCodec()))->replay(ReplayClockWorkflow::run(...), array_slice($history, 0, $length), [$form], 'clock',
                $task + ['started_at' => reset($ends)['payload']['resolved_at'] ?? $history[$length - 1]['recorded_at']], $localActivity);

            $both = min(count($seen), count(ReplayClockWorkflow::$times));
            self::assertSame(array_slice($seen, 0, $both), array_slice(ReplayClockWorkflow::$times, 0, $both), "{$form}: with {$length} events");
            $seen = ReplayClockWorkflow::$times;
        }
        ReplayClockWorkflow::check($form, $history, $seen);
    }

    public function testAQueryHasNoTime(): void
    {
        $this->expectException(ReplayClockUnavailable::class);
        (new QueryContext('workflow', 'run', [], []))->replayNow();
    }

    /** Code that runs later, or in another workflow, must not read a time that its own replay doesn't have. */
    public function testOnlyTheWorkflowItselfReadsItsTime(): void
    {
        $context = null;
        (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $workflow) use (&$context): void {
            $context = $workflow;
            $workflow->replayNow();
        }, [], [], 'clock', ['workflow_id' => 'workflow', 'run_id' => 'run', 'replay_clock' => ['started_at' => '2027-01-01T00:00:00.000000Z']]);
        self::assertInstanceOf(WorkflowContext::class, $context);

        $this->expectException(ReplayClockUnavailable::class);
        $context->replayNow();
    }
}
