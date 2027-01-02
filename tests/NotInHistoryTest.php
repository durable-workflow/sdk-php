<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\NotInHistoryWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that NotInHistoryLiveTest recorded on Server 3.85.0. */
final class NotInHistoryTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/not-in-history/sdk-3.80.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testTheNextRecordedStepBelongsToTheCallAfterIt(string $form, array $history): void
    {
        $cancelled = str_ends_with($form, 'run');
        self::assertSame($cancelled ? 'WorkflowCancelled' : 'WorkflowCompleted', array_pop($history)['event_type']);
        for ($length = 2; $length < count($history); ++$length) {
            self::replay(NotInHistoryWorkflow::run(...), array_slice($history, 0, $length), $form);
        }
        if ($cancelled) {
            $this->expectException(WorkflowCancelled::class);
        }
        self::assertSame(['complete_workflow'], array_column(self::replay(NotInHistoryWorkflow::run(...), $history, $form)->commands, 'type'));
    }

    /** The workflow waits at its call and has raised nothing, so the run must not end with the error. */
    public function testAnErrorOfTheReplayFailsTheTaskAndNotTheRun(): void
    {
        [$form, $history] = iterator_to_array(self::runs())['a group in a cancelled run'];
        $changed = static function (WorkflowContext $context): void {
            $context->cancellationShield(static fn () => $context->sleep(3));
            $group = static fn (): array => $context->all([static fn (): mixed => $context->localActivity('brief', [1]), $context->deferTimer(1)]);
            try {
                $group();
            } catch (WorkflowCancelled) {
                $group();
            }
        };

        $this->expectException(WorkflowClaimAborted::class);
        $this->expectExceptionMessage('The replay failed at step 4: Explicit parallel failure policies require');
        self::replay($changed, array_slice($history, 0, -1), $form);
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(\Closure $workflow, array $history, string $form): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [$form], 'not in history',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'not in history', 'run_id' => $start['workflow_run_id']]);
    }
}
