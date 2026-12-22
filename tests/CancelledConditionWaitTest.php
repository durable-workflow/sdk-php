<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** sdk-php#815: once the run's cancellation is requested, the Server refuses to open a condition wait again. */
final class CancelledConditionWaitTest extends TestCase
{
    /** @param list<string> $expected */
    #[DataProvider('wakes')]
    public function testAnOpenWaitIsOnlyOpenedAgainWhenTheServerEndsIt(bool $grouped, bool $cancelled, string $wake, bool $policy, array $expected): void
    {
        $member = ['parallel_group_id' => 'parallel-calls:1:1', 'parallel_group_kind' => 'condition',
            'parallel_group_base_sequence' => 1, 'parallel_group_size' => 1, 'parallel_group_index' => 0];
        $path = $grouped ? [...$member, 'parallel_group_path' => [$member]] : [];
        $history = [['event_type' => 'WorkflowStarted', 'payload' => []], ['event_type' => 'ConditionWaitOpened', 'payload' => [
            'sequence' => 1, 'condition_wait_id' => 'wait-1', 'condition_key' => 'approved', 'condition_wait_occurrence_id' => 'php:condition-wait:0',
            ...($policy ? ['condition_wait_resolution_clock_policy' => 'task_start_v1'] : []), ...$path]]];
        if ($cancelled) {
            $history[] = ['event_type' => 'CooperativeCancellationRequested', 'recorded_at' => '2026-10-01T00:00:00Z', 'payload' => [
                'workflow_run_id' => 'run', 'workflow_command_id' => 'request-1', 'cleanup_deadline_at' => '2026-10-01T00:01:00Z']];
        }
        $workflow = static fn (WorkflowContext $context): mixed => $context->cancellationShield(static fn (): mixed => $grouped
            ? $context->all([$context->deferCondition(static fn (): bool => false, 'approved')])
            : $context->waitCondition(static fn (): bool => false, 'approved'));

        $result = (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'queue', [
            'workflow_type' => 'shielded', 'workflow_id' => 'workflow', 'run_id' => 'run', 'resume_source_kind' => $wake,
            'condition_wait_resolution_clock_authoring' => true]);

        self::assertSame($expected, array_column($result->commands, 'type'));
    }

    public static function wakes(): iterable
    {
        $reopened = ['open_condition_wait'];
        foreach ([false, true] as $grouped) {
            $where = $grouped ? 'in a group' : 'alone';
            yield "{$where}, woken by the cancellation" => [$grouped, true, 'cancellation_request', false, []];
            // The Server ends such a wait with the signal's task, so leaving it would let the workflow pass it.
            yield "{$where}, woken by a signal" => [$grouped, true, 'workflow_signal', false, $reopened];
            yield "{$where}, not cancelled" => [$grouped, false, 'timer', false, $reopened];
        }
        yield 'with the clock policy, woken by a signal' => [false, true, 'workflow_signal', true, []];
    }
}
