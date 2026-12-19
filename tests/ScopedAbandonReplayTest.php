<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Tests\Support\NativeCancellationScopeScenario;
use DurableWorkflow\Tests\Support\NativeScopedAbandonScenario as Scenario;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use PHPUnit\Framework\TestCase;

/**
 * Activities with the Abandon policy in a cancellation scope on Native 3.67.0 and later
 * (sdk-php#741, durable-workflow/server#1808), replayed from Native 3.67.0 exports.
 */
final class ScopedAbandonReplayTest extends TestCase
{
    private const NATIVE_367 = [
        'supported' => true, 'version' => 1, 'minimum_protocol_version' => '1.20',
        'worker_capability' => 'cooperative_cancellation', 'request_command' => 'request_scope_cancellation',
        'routes' => ['open', 'checkpoint', 'prepare', 'deliver'],
        'member_kinds' => ['activity', 'timer', 'child_workflow', 'local_activity', 'signal_wait', 'condition_wait'],
        'refused_member_kinds' => [],
        'delivery_call_kinds' => ['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel', 'selection_handle'],
        'activity_cancellation_policies' => ['try_cancel', 'wait_cancellation_completed', 'abandon'],
        'child_cancellation_policies' => ['try_cancel', 'wait_cancellation_completed', 'abandon'],
        'child_request_context' => 'durable-workflow.cancellation-context/v1',
        'competing_roots' => 'conflict_recorded',
    ];

    private const CANCELLED = 'cancelled: Workflow cancellation was requested.';

    public function test_native_3_67_lists_abandon_among_the_activity_policies(): void
    {
        $capability = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => self::NATIVE_367]);
        self::assertEquals(CancellationScopeCapability::version1WithAbandon(), $capability);
        self::assertContains('abandon', $capability->activityCancellationPolicies);
        self::assertNotContains('abandon', CancellationScopeCapability::version1WithWaits()->activityCancellationPolicies);
    }

    public function test_an_outcome_recorded_before_the_delivery_is_returned(): void
    {
        $fixture = self::fixture('before-completed');

        self::assertSame(['scope opened', 'returned done before', 'after'], self::completion($fixture['history'], $fixture));
    }

    public function test_the_scopes_next_call_raises_the_cancellation_once(): void
    {
        $fixture = self::fixture('before-next-completed');

        self::assertSame(['scope opened', 'returned done before-next', self::CANCELLED, 'after'], self::completion($fixture['history'], $fixture));
    }

    public function test_an_outcome_moved_after_the_delivery_raises_the_cancellation(): void
    {
        $fixture = self::fixture('before-completed');
        $history = self::moveOutcome($fixture['history'], 'after');

        self::assertSame(['scope opened', self::CANCELLED, 'after'], self::completion($history, $fixture));
    }

    public function test_an_outcome_moved_before_the_delivery_is_returned(): void
    {
        $fixture = self::fixture('after-completed');
        $history = self::moveOutcome($fixture['history'], 'before');

        self::assertSame(['scope opened', 'returned done after', 'finished', 'after'], self::completion($history, $fixture));
    }

    /** A late outcome wakes the run; replay authors nothing new for it and the wait reopens as before. */
    public function test_a_late_outcome_leaves_the_cancellation_and_the_next_wait_unchanged(): void
    {
        $woken = self::fixture('after-late-result');
        $delivered = self::fixture('after-delivered');

        self::assertSame(array_column($delivered['expected']['command_sequence'], 'condition_wait_occurrence_id'),
            array_column(self::replay($woken['history'], $woken), 'condition_wait_occurrence_id'));
        self::assertSame(['open_condition_wait'], array_column(self::replay($woken['history'], $woken), 'type'));
    }

    /**
     * The Go SDK's replay refused an activity outcome recorded after an update's scope request
     * and before the delivery (sdk-go#425). PHP keeps update requests out of the body's steps.
     */
    public function test_an_outcome_after_an_updates_request_and_before_the_delivery_replays(): void
    {
        $fixture = self::fixture('before-try-cancel-delivery');
        $kinds = array_column($fixture['history'], 'event_type');
        self::assertSame(['ScopeCancellationRequested', 'UpdateCompleted', 'ActivityCompleted'],
            array_values(array_intersect($kinds, ['ScopeCancellationRequested', 'UpdateCompleted', 'ActivityCompleted'])));

        self::assertSame([['type' => 'cancellation_scope_delivery', 'sequence' => 2, 'call_kind' => 'activity']],
            array_map(static fn (array $command): array => array_intersect_key($command, array_flip(['type', 'call_kind', 'sequence'])),
                self::replay($fixture['history'], $fixture)));
    }

    public function test_a_scope_fence_on_an_abandon_activity_is_refused(): void
    {
        $fixture = self::fixture('open-delivered');
        $history = $fixture['history'];
        $at = self::indexOf($history, 'CancellationScopeDelivered');
        $scheduled = $history[self::indexOf($history, 'ActivityScheduled')];
        $fence = ['id' => 'forged-fence', 'sequence' => $history[$at]['sequence'], 'event_type' => 'ActivityCancelled',
            'namespace' => 'default', 'payload' => [
                'activity_execution_id' => $scheduled['payload']['activity_execution_id'], 'sequence' => 2,
                'activity' => $scheduled['payload']['activity'],
                'cancellation_scope' => ['schema' => 'durable-workflow.activity-scope-cancellation/v1',
                    'scope_id' => $history[$at]['payload']['scope_id']],
            ], 'recorded_at' => $history[$at]['recorded_at'], 'workflow_task_id' => null, 'workflow_command_id' => null];
        array_splice($history, $at, 0, [$fence]);
        foreach (array_slice($history, $at + 1, null, true) as $index => $event) {
            $history[$index]['sequence'] = $event['sequence'] + 1;
        }

        try {
            self::replay($history, $fixture);
            self::fail('A scope fence on an Abandon activity replayed.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('invalid_cancellation_scope_history', $error->reason);
        }
    }

    public function test_a_server_without_scoped_abandon_refuses_it_before_anything_is_recorded(): void
    {
        $fixture = self::fixture('before-delivery');
        $history = array_slice($fixture['history'], 0, self::indexOf($fixture['history'], 'ActivityScheduled'));

        $this->expectException(WorkflowClaimAborted::class);
        $this->expectExceptionMessage('cancellation_scope_activity_abandon_not_supported');
        NativeCancellationScopeScenario::replayWith(Scenario::workflow(...), CancellationScopeCapability::version1WithWaits(),
            $history, $fixture['workflow']['input'], $fixture['workflow']['task']);
    }

    public function test_a_scoped_abandon_activity_is_sent_with_its_policy_and_scope(): void
    {
        $fixture = self::fixture('before-delivery');
        $history = array_slice($fixture['history'], 0, self::indexOf($fixture['history'], 'ActivityScheduled'));
        $command = self::replay($history, $fixture)[0];

        self::assertSame(['schedule_activity', 'abandon', 120], [$command['type'], $command['cancellation_policy'],
            $command['schedule_to_close_timeout']]);
        self::assertSame($fixture['history'][self::indexOf($fixture['history'], 'CancellationScopeOpened')]['payload']['scope_id'],
            $command['cancellation_scope_id']);
    }

    /**
     * Move the abandoned activity's ActivityCompleted to just before or just after CancellationScopeDelivered.
     *
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function moveOutcome(array $history, string $where): array
    {
        $outcome = null;
        foreach ($history as $index => $event) {
            if ($event['event_type'] === 'ActivityCompleted' && ($event['payload']['activity_type'] ?? null) === Scenario::ACTIVITY) {
                $outcome = $event;
                unset($history[$index]);
                break;
            }
        }
        self::assertNotNull($outcome);
        $history = array_values($history);
        $at = self::indexOf($history, 'CancellationScopeDelivered') + ($where === 'after' ? 1 : 0);
        array_splice($history, $at, 0, [$outcome]);
        foreach ($history as $index => $event) {
            $history[$index]['sequence'] = $index + 1;
        }

        return $history;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<mixed>
     */
    private static function completion(array $history, array $fixture): array
    {
        $commands = self::replay($history, $fixture);
        $completion = end($commands);
        self::assertIsArray($completion);
        self::assertSame('complete_workflow', $completion['type']);

        return $completion['result'];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function replay(array $history, array $fixture): array
    {
        return Scenario::replay($history, $fixture['workflow']['input'],
            ['workflow_type' => Scenario::WORKFLOW, ...$fixture['workflow']['task']]);
    }

    /** @return array<string, mixed> */
    private static function fixture(string $name): array
    {
        return json_decode((string) file_get_contents(__DIR__."/fixtures/replay-regressions/native-cancellation-scope-abandon-activity-{$name}.json"),
            true, flags: JSON_THROW_ON_ERROR);
    }

    /** @param list<array<string, mixed>> $history */
    private static function indexOf(array $history, string $type): int
    {
        foreach ($history as $index => $event) {
            if ($event['event_type'] === $type) {
                return $index;
            }
        }
        throw new \LogicException("The fixture records no {$type}.");
    }
}
