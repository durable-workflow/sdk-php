<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/**
 * People change a workflow's code while runs are open. The type and the order of the steps have to match the history.
 * Their options don't: the recorded ones apply to a step that is already there.
 */
final class ChangedOptionsReplayTest extends TestCase
{
    /** The run is shared by all SDKs. A copy of conformance/continued-runs in durable-workflow/.github. */
    #[TestWith([3])]
    #[TestWith([6])]
    #[TestWith([9])]
    #[TestWith([12])]
    #[TestWith([14])]
    public function testTheSharedRunGoesOnWithOtherOptions(int $events): void
    {
        $export = json_decode((string) file_get_contents(__DIR__.'/fixtures/continued-runs/changed-options.json'), true, flags: JSON_THROW_ON_ERROR);
        $workflow = static function (WorkflowContext $context): string {
            $context->activity('shared.changed-options-activity', [['n' => 1]], [
                'queue' => 'another-queue', 'start_to_close_timeout' => 31, 'schedule_to_close_timeout' => 120,
                'retry_policy' => ['max_attempts' => 5, 'backoff_seconds' => [1]], 'cancellation_policy' => 'abandon',
            ]);
            $context->childWorkflow('shared.changed-options-child', [['n' => 2]], [
                'queue' => 'another-queue', 'run_timeout_seconds' => 300, 'parent_close_policy' => 'abandon', 'cancellation_policy' => 'abandon',
            ]);
            $context->sleep('1 hour');
            $context->cancellationScope(static fn () => $context->sleep('1 hour'));

            return 'done';
        };
        $history = array_map(static fn (array $event): array => $event + ['namespace' => 'default'], array_slice($export['history_events'], 0, $events));
        $result = $this->replay($workflow, $history, [
            'workflow_id' => $export['workflow']['instance_id'], 'run_id' => $export['workflow']['run_id'],
            'workflow_type' => $export['workflow']['workflow_type'],
        ]);

        self::assertSame($events === 14 ? ['complete_workflow'] : [], array_column($result->commands, 'type'));
        if ($events === 14) {
            self::assertSame('done', (new AvroPayloadCodec())->decodeEnvelope($result->commands[0]['result']));
        }
    }

    /** @return iterable<string, array{Closure(WorkflowContext, mixed): mixed, mixed, mixed}> */
    public static function changes(): iterable
    {
        $never = static fn (): bool => false;
        $limit = static fn (WorkflowContext $context, mixed $seconds): bool => $context->waitCondition($never, 'approved', $seconds);
        yield 'a longer time limit' => [$limit, 60, 120];
        yield 'a time limit where there was none' => [$limit, null, 60];
        yield 'no time limit any more' => [$limit, 60, null];
        yield 'the time limit of a member of a race' => [static fn (WorkflowContext $context, mixed $seconds): mixed => $context->select([
            'approved' => $context->deferCondition($never, 'approved', $seconds), 'late' => $context->deferTimer($seconds * 2),
        ])->key, 60, 120];
        $group = static fn (WorkflowContext $context, mixed $policy): array => $context->all([
            $context->deferActivity('one'), $context->all([$context->deferActivity('two')], $policy),
        ], $policy);
        yield 'a failure now cancels the others' => [$group, 'propagate', 'cancel_remaining'];
        yield 'a failure no longer cancels the others' => [$group, 'cancel_remaining', 'propagate'];
        yield 'a failure policy where there was none' => [$group, null, 'cancel_remaining'];
        yield 'the activities now have to end first' => [static fn (WorkflowContext $context, mixed $policies): array => $context->all([
            $context->deferActivity('one', [], ['cancellation_policy' => $policies[0]]), $context->deferActivity('two'),
        ], $policies[1]), ['try_cancel', 'cancel_remaining'], ['wait_cancellation_completed', 'propagate']];
    }

    /** @param Closure(WorkflowContext, mixed): mixed $step */
    #[DataProvider('changes')]
    public function testAnOpenStepKeepsItsRecordedOptions(Closure $step, mixed $before, mixed $after): void
    {
        $history = self::recorded($this->replay(static fn (WorkflowContext $context): mixed => $step($context, $before), [])->commands);

        self::assertNotSame([], $history);
        self::assertSame([], $this->replay(static fn (WorkflowContext $context): mixed => $step($context, $after), $history)->commands);
    }

    public function testWaitingForAllMembersStillHasToMatch(): void
    {
        $workflow = static fn (?string $policy): Closure => static fn (WorkflowContext $context): array => $context->all([
            $context->deferActivity('one'), $context->deferActivity('two'),
        ], $policy);
        $history = self::recorded($this->replay($workflow('settle'), [])->commands);

        $this->expectException(NonDeterministicWorkflow::class);
        $this->replay($workflow('propagate'), $history);
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    private static function recorded(array $commands): array
    {
        $types = ['schedule_activity' => 'ActivityScheduled', 'open_condition_wait' => 'ConditionWaitOpened', 'start_timer' => 'TimerScheduled'];
        $history = [];
        foreach ($commands as $index => $command) {
            $history[] = ['id' => 'event-'.$index, 'sequence' => $index + 1, 'event_type' => $types[$command['type']],
                'payload' => ['sequence' => $index + 1, ...array_diff_key($command, ['type' => true])]];
        }

        return $history;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function replay(Closure $workflow, array $history, array $task = []): ReplayResult
    {
        $replayer = new Replayer(new AvroPayloadCodec());
        $replayer->useParallelGroupPolicies(['propagate', 'cancel_remaining', 'settle']);

        return $replayer->replay($workflow, $history, [], 'orders', $task + ['workflow_id' => 'order-1', 'run_id' => 'run-1', 'workflow_type' => 'order']);
    }
}
