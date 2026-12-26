<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\LostConditionWorkflows;
use DurableWorkflow\Tests\Support\ScopeExitDelivery;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A condition lost its race and is awaited alone, all in one cancellation scope. The cancellation of the scope also ends
 * the wait from the race, in history after the wait that the workflow really stands at.
 */
final class LostConditionInAScopeTest extends TestCase
{
    /** @return iterable<string, array{string, int, string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/lost-condition-in-a-scope/sdk-3.70.0.json'), true, flags: JSON_THROW_ON_ERROR)['runs'];
        yield 'cancelled at the condition' => ['cancelled-at-the-condition', 4, 'condition', $runs['cancelled-at-the-condition']];
        yield 'cancelled at the next step' => ['cancelled-at-the-next-step', 5, 'next step', $runs['cancelled-at-the-next-step']];
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testARecordedRunReplaysToItsCancellation(string $type, int $sequence, string $expected, array $history): void
    {
        self::assertSame('WorkflowCancelled', array_pop($history)['event_type']);
        $delivered = array_values(array_filter($history, static fn (array $event): bool => $event['event_type'] === 'CancellationScopeDelivered'));
        self::assertSame([$sequence], array_map(static fn (array $event): int => $event['payload']['sequence'], $delivered));
        $start = $history[0]['payload'];
        $at = null;
        $workflow = LostConditionWorkflows::all($at)[$type];
        try {
            (new Replayer(new AvroPayloadCodec()))->replay($workflow, ScopeExitDelivery::in($history), [], 'waits',
                ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => $type, 'run_id' => $start['workflow_run_id']]);
            self::fail('The workflow was not cancelled.');
        } catch (WorkflowCancelled) {
            self::assertSame($expected, $at);
        }
    }
}
