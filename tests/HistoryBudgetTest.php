<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\HistoryBudget;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** sdk-php#754: workflow code reads the Server's history budget, and replay returns the recorded reading. */
final class HistoryBudgetTest extends TestCase
{
    /** Native 3.70.1's workflow task fields (`history_budget::Budget::write_task`). */
    private const TASK = [
        'workflow_id' => 'budget-1',
        'run_id' => 'run-1',
        'workflow_type' => 'budget.loop',
        'last_history_sequence' => 8123,
        'total_history_events' => 8123,
        'history_size_bytes' => 1_204_331,
        'history_fan_out' => 0,
        'continue_as_new_recommended' => false,
        'history_budget_pressure' => 'approaching',
        'history_budget_pressure_dimensions' => ['event_count'],
    ];

    public function testTheFirstExecutionRecordsTheTasksFigures(): void
    {
        $readings = [];
        $result = (new Replayer(new AvroPayloadCodec()))->replay(self::reader($readings), [], [], 'budget', self::TASK);

        self::assertSame('record_side_effect', $result->commands[0]['type']);
        self::assertSame([['event_count' => 8123, 'size_bytes' => 1_204_331, 'fan_out' => 0, 'recommended' => false,
            'pressure' => 'approaching', 'dimensions' => ['event_count']]], $readings);
        self::assertSame(HistoryBudget::RECORD_TYPE, (new AvroPayloadCodec())->decode($result->commands[0]['result'])['type']);
    }

    public function testReplayReturnsTheRecordedReadingNotTheLaterHistory(): void
    {
        $codec = new AvroPayloadCodec();
        $first = (new Replayer($codec))->replay(self::reader($ignored), [], [], 'budget', self::TASK);
        $history = [
            self::event(1, 'SideEffectRecorded', ['sequence' => 1, 'result' => $first->commands[0]['result']]),
            self::event(2, 'TimerScheduled', ['sequence' => 2, 'timer_id' => 'timer-2', 'delay_seconds' => 1]),
            self::event(3, 'TimerFired', ['sequence' => 2, 'timer_id' => 'timer-2']),
        ];
        $later = ['total_history_events' => 10_400, 'history_size_bytes' => 6_000_000, 'continue_as_new_recommended' => true,
            'history_budget_pressure' => 'continue_as_new_recommended', 'history_budget_pressure_dimensions' => ['event_count', 'size_bytes']]
            + self::TASK;

        $readings = [];
        $replayed = (new Replayer($codec))->replay(self::reader($readings), $history, [], 'budget', $later);

        self::assertSame(8123, $readings[0]['event_count']);
        self::assertFalse($readings[0]['recommended']);
        self::assertSame('approaching', $readings[0]['pressure']);
        // The second reading is new code, so it reads the later task.
        self::assertSame(10_400, $readings[1]['event_count']);
        self::assertTrue($readings[1]['recommended']);
        self::assertSame(['event_count', 'size_bytes'], $readings[1]['dimensions']);
        self::assertSame(['record_side_effect', 'complete_workflow'], array_column($replayed->commands, 'type'));
    }

    /** A loop that continues as new on the recommendation makes the same decision on every replay. */
    public function testALoopContinuesAsNewAtTheSameIterationOnReplay(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static function (WorkflowContext $context): string {
            for ($iteration = 0; ; ++$iteration) {
                if ($context->historyBudget()->continueAsNewRecommended) {
                    $context->continueAsNew([$iteration]);
                }
                $context->sleep(1);
            }
        };
        $tasks = [
            ['total_history_events' => 9_990, 'continue_as_new_recommended' => false, 'history_budget_pressure' => 'approaching'],
            ['total_history_events' => 9_996, 'continue_as_new_recommended' => false, 'history_budget_pressure' => 'approaching'],
            ['total_history_events' => 10_002, 'continue_as_new_recommended' => true, 'history_budget_pressure' => 'continue_as_new_recommended'],
        ];
        $history = [];
        $sequence = 0;
        foreach ($tasks as $task) {
            $result = (new Replayer($codec))->replay($workflow, $history, [], 'budget', $task + self::TASK);
            foreach ($result->commands as $command) {
                ++$sequence;
                $history[] = match ($command['type']) {
                    'record_side_effect' => self::event(count($history) + 1, 'SideEffectRecorded', ['sequence' => $sequence, 'result' => $command['result']]),
                    'start_timer' => self::event(count($history) + 1, 'TimerScheduled', ['sequence' => $sequence, 'timer_id' => "timer-{$sequence}", 'delay_seconds' => 1]),
                    'continue_as_new' => self::event(count($history) + 1, 'WorkflowContinuedAsNew', ['sequence' => $sequence]),
                };
                if ($command['type'] === 'start_timer') {
                    $history[] = self::event(count($history) + 1, 'TimerFired', ['sequence' => $sequence, 'timer_id' => "timer-{$sequence}"]);
                }
            }
        }
        $last = $result->commands[array_key_last($result->commands)];
        self::assertSame('continue_as_new', $last['type']);
        self::assertSame([2], $codec->decodeEnvelope($last['arguments']));

        // A replay with a task that reports the run far past the threshold still continues at iteration 2.
        $replay = (new Replayer($codec))->replay($workflow, array_slice($history, 0, -1), [], 'budget',
            ['total_history_events' => 50_000, 'continue_as_new_recommended' => true] + self::TASK);
        self::assertSame('continue_as_new', $replay->commands[0]['type']);
        self::assertSame([2], $codec->decodeEnvelope($replay->commands[0]['arguments']));
    }

    public function testATaskWithoutBudgetFieldsCountsTheReceivedHistory(): void
    {
        $budget = HistoryBudget::fromTask([], [['sequence' => 1], ['sequence' => 2], ['sequence' => 7]]);

        self::assertSame(7, $budget->eventCount);
        self::assertNull($budget->sizeBytes);
        self::assertNull($budget->fanOut);
        self::assertFalse($budget->continueAsNewRecommended);
        self::assertNull($budget->pressure);
        self::assertSame([], $budget->pressureDimensions);
        self::assertSame(3, HistoryBudget::fromTask(['total_history_events' => -1], [[], [], []])->eventCount);
        self::assertNull(HistoryBudget::fromTask(['history_budget_pressure' => 'severe'], [])->pressure);
        self::assertSame(['fan_out'], HistoryBudget::fromTask(['history_budget_pressure_dimensions' => ['fan_out', 'mood', 3]], [])->pressureDimensions);
    }

    public function testAnotherSideEffectAtTheReadingsPositionIsRefused(): void
    {
        $codec = new AvroPayloadCodec();
        $history = [self::event(1, 'SideEffectRecorded', ['sequence' => 1, 'result' => $codec->encode(['event_count' => 3])])];

        $this->expectException(NonDeterministicWorkflow::class);
        $this->expectExceptionMessage('not a history budget reading');

        (new Replayer($codec))->replay(self::reader($ignored), $history, [], 'budget', self::TASK);
    }

    public function testTheRecordRoundTrips(): void
    {
        $budget = new HistoryBudget(12, 4096, 3, true, 'continue_as_new_recommended', ['fan_out']);

        self::assertEquals($budget, HistoryBudget::fromRecord($budget->toRecord()));
        self::assertEquals(new HistoryBudget(5), HistoryBudget::fromRecord((new HistoryBudget(5))->toRecord()));
    }

    /**
     * @param list<array<string, mixed>>|null $readings
     * @return \Closure(WorkflowContext): string
     */
    private static function reader(?array &$readings): \Closure
    {
        $readings = [];

        return static function (WorkflowContext $context) use (&$readings): string {
            for ($index = 0; $index < 2; ++$index) {
                $budget = $context->historyBudget();
                $readings[] = ['event_count' => $budget->eventCount, 'size_bytes' => $budget->sizeBytes, 'fan_out' => $budget->fanOut,
                    'recommended' => $budget->continueAsNewRecommended, 'pressure' => $budget->pressure, 'dimensions' => $budget->pressureDimensions];
                if ($index === 0) {
                    $context->sleep(1);
                }
            }

            return 'done';
        };
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['id' => "event-{$sequence}", 'sequence' => $sequence, 'event_type' => $type, 'payload' => $payload,
            'timestamp' => '2026-12-20T00:00:'.str_pad((string) $sequence, 2, '0', STR_PAD_LEFT).'Z'];
    }
}
