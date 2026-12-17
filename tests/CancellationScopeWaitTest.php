<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\NativeCancellationScopeScenario;
use DurableWorkflow\Tests\Support\NativeCancellationScopeWaitScenario as Scenario;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\CancellationScopeOperationProjection;
use DurableWorkflow\Worker\CancellationScopeWaitFence;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ScopedCancellationContext;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Signal and condition waits as cancellation-scope members on Native 3.63.0 and later
 * (sdk-php#729, durable-workflow/server#1808), replayed from Native 3.63.2 exports.
 */
final class CancellationScopeWaitTest extends TestCase
{
    private const NATIVE_363 = [
        'supported' => true, 'version' => 1, 'minimum_protocol_version' => '1.20',
        'worker_capability' => 'cooperative_cancellation', 'request_command' => 'request_scope_cancellation',
        'routes' => ['open', 'checkpoint', 'prepare', 'deliver'],
        'member_kinds' => ['activity', 'timer', 'child_workflow', 'local_activity', 'signal_wait', 'condition_wait'],
        'refused_member_kinds' => [],
        'delivery_call_kinds' => ['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel', 'selection_handle'],
        'activity_cancellation_policies' => ['try_cancel', 'wait_cancellation_completed'],
        'child_cancellation_policies' => ['try_cancel', 'wait_cancellation_completed', 'abandon'],
    ];

    public function test_native_3_63_lists_the_wait_members_and_the_selection_handle_boundary(): void
    {
        $capability = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => self::NATIVE_363]);
        self::assertNotNull($capability);
        self::assertTrue($capability->admitsMember('signal_wait'));
        self::assertTrue($capability->admitsMember('condition_wait'));
        self::assertTrue($capability->deliversAt('selection_handle'));
        self::assertEquals(CancellationScopeCapability::version1WithWaits(), $capability);
    }

    public function test_a_descriptor_without_delivery_call_kinds_delivers_everywhere_but_at_a_selection_handle(): void
    {
        $descriptor = self::NATIVE_363;
        unset($descriptor['delivery_call_kinds']);
        $capability = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => $descriptor]);
        self::assertNotNull($capability);
        foreach (['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel'] as $kind) {
            self::assertTrue($capability->deliversAt($kind), $kind);
        }
        self::assertFalse($capability->deliversAt('selection_handle'));
        self::assertFalse(CancellationScopeCapability::version1()->deliversAt('selection_handle'));
        // Each list is read on its own.
        $narrow = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => [
            'delivery_call_kinds' => ['activity', 'timer']] + self::NATIVE_363]);
        self::assertTrue($narrow?->admitsMember('condition_wait'));
        self::assertFalse($narrow?->deliversAt('condition'));
        self::assertNull(CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => [
            'delivery_call_kinds' => 'selection_handle'] + self::NATIVE_363]));
    }

    public function test_a_scoped_condition_wait_carries_its_scope_and_its_timeout(): void
    {
        $result = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): bool {
            return $context->cancellationScope(static fn (): bool => $context->waitCondition(static fn (): bool => false, 'ready', 60));
        }, [self::event(2, 'CancellationScopeOpened', ['schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-one',
            'sequence' => 1, 'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false])], [], 'php-workers',
            ['run_id' => 'run-one', 'workflow_id' => 'workflow-one'], allowCancellationScopeAuthoring: true,
            replayCommittedCancellationScopes: true, prepareCancellationScopeDelivery: true,
            cancellationScopes: CancellationScopeCapability::version1WithWaits());
        self::assertSame('open_condition_wait', $result->commands[0]['type']);
        self::assertSame('scope-one', $result->commands[0]['cancellation_scope_id']);
        self::assertSame(60, $result->commands[0]['timeout_seconds']);
        // A scoped wait never takes the task-start resolution clock Native refuses for it.
        self::assertArrayNotHasKey('condition_wait_resolution_clock_policy', $result->commands[0]);
    }

    /**
     * Native's `wait_members` hashes, from PHP 8.4's `hash('sha256', json_encode($facts))`
     * (the vectors sdk-rust#574 checks).
     */
    public function test_wait_members_match_the_php_descriptor_hashes(): void
    {
        $signal = self::row('01OPENING', 3, 'SignalWaitOpened', ['sequence' => 2, 'signal_wait_id' => '01WAIT',
            'signal_name' => 'approve', 'cancellation_scope_id' => '01SCOPE']);
        self::assertSame([['kind' => 'signal', 'sequence' => 2, 'wait_id' => '01WAIT', 'timer_id' => null,
            'descriptor_hash' => 'd77261fac6c217f3d94d0665f396ca5cade10552123d9e8edde534ed9504317b']],
            CancellationScopeOperationProjection::fromHistoryPrefix('wait_members', [$signal], '01SCOPE', 'run'));
        $condition = [
            self::row('01OPENING', 3, 'ConditionWaitOpened', ['sequence' => 3, 'condition_wait_id' => '01WAIT', 'timeout_seconds' => 3600,
                'condition_wait_occurrence_id' => 'rust:condition-wait:0', 'condition_key' => 'ready',
                'condition_definition_fingerprint' => 'sha256:never-ready', 'cancellation_scope_id' => '01SCOPE/a']),
            self::row('01TIMEREVENT', 4, 'TimerScheduled', ['sequence' => 3, 'timer_kind' => 'condition_timeout',
                'condition_wait_id' => '01WAIT', 'timer_id' => '01TIMER', 'cancellation_scope_id' => '01SCOPE/a']),
        ];
        self::assertSame([['kind' => 'condition', 'sequence' => 3, 'wait_id' => '01WAIT', 'timer_id' => '01TIMER',
            'descriptor_hash' => 'ba1e89f5b961698e5782f3782c11d402aaab4c5d46762d5213239ca2fa8471af']],
            CancellationScopeOperationProjection::fromHistoryPrefix('wait_members', $condition, '01SCOPE/a', 'run'));
        // A timeout in another scope than its wait is refused.
        $moved = $condition;
        $moved[1]['payload']['cancellation_scope_id'] = '01OTHER';
        try {
            CancellationScopeOperationProjection::fromHistoryPrefix('wait_members', $moved, '01SCOPE/a', 'run');
            self::fail('A timeout outside its wait\'s scope is refused.');
        } catch (\InvalidArgumentException) {
        }
    }

    /** A group frame keeps its failure policy in the descriptor hash, after the kind, as Native's does. */
    public function test_a_grouped_member_hash_keeps_its_groups_failure_policy(): void
    {
        $group = ['parallel_group_id' => 'parallel-calls:4:2', 'parallel_group_kind' => 'mixed',
            'parallel_group_base_sequence' => 4, 'parallel_group_size' => 2, 'parallel_group_index' => 0, 'parallel_group_policy' => 'propagate'];
        $grouped = self::row('01OPENING', 5, 'ConditionWaitOpened', ['sequence' => 4, 'condition_wait_id' => '01WAIT',
            'condition_wait_occurrence_id' => 'rust:condition-wait:1', 'condition_key' => 'go',
            'condition_definition_fingerprint' => 'sha256:go', 'cancellation_scope_id' => '01SCOPE', 'parallel_group_path' => [$group]]);
        self::assertSame('242df8c9ea2a345857e7561f09b08f39ec596edd36dc00e9e98bdd0013883cb6',
            CancellationScopeOperationProjection::fromHistoryPrefix('wait_members', [$grouped], '01SCOPE', 'run')[0]['descriptor_hash']);
        self::assertSame([['parallel_group_id' => 'parallel-calls:4:2', 'parallel_group_kind' => 'mixed', 'parallel_group_policy' => 'propagate',
            'parallel_group_base_sequence' => 4, 'parallel_group_size' => 2, 'parallel_group_index' => 0]],
            CancellationScopeOperationProjection::groupPath($grouped['payload']));
        unset($group['parallel_group_policy']);
        $grouped['payload']['parallel_group_path'] = [$group];
        self::assertArrayNotHasKey('parallel_group_policy', CancellationScopeOperationProjection::groupPath($grouped['payload'])[0]);
        // A selection refuses a failure policy, so its frame carries none.
        $selection = ['parallel_group_id' => 'select-calls:2:2', 'parallel_group_kind' => 'mixed', 'parallel_group_mode' => 'select',
            'parallel_group_base_sequence' => 2, 'parallel_group_size' => 2, 'parallel_group_index' => 1, 'selection_member_key' => 'wait',
            'parallel_group_policy' => 'settle'];
        self::assertArrayNotHasKey('parallel_group_policy', CancellationScopeOperationProjection::groupPath(['parallel_group_path' => [$selection]])[0]);
    }

    /** @return array<string, array{string}> */
    public static function fixtures(): array
    {
        $names = ['signal-delivery', 'signal-completed', 'condition-completed', 'resolved-completed', 'kept-delivery', 'kept-completed',
            'handle-delivery', 'handle-completed', 'timer-delivery', 'timer-completed'];

        return array_combine($names, array_map(static fn (string $name): array => [$name], $names));
    }

    #[DataProvider('fixtures')]
    public function test_native_3_63_2_exports_replay_to_their_recorded_decision(string $name): void
    {
        $fixture = self::fixture($name);
        self::assertSame($fixture['expected']['command_sequence'], self::replay($fixture['history'], $fixture));
    }

    /** A wait fenced at another boundary raises the scope's cancellation, with its context, where it is awaited. */
    public function test_a_fenced_wait_raises_the_scopes_cancellation_where_it_is_awaited(): void
    {
        foreach (['timer-completed' => 'timer', 'handle-completed' => 'selection_handle', 'signal-completed' => 'condition'] as $name => $kind) {
            $fixture = self::fixture($name);
            Scenario::$observed = [];
            self::replay($fixture['history'], $fixture);
            $preparation = self::event_of($fixture['history'], 'CancellationScopeDeliveryPrepared');
            self::assertSame($kind, $preparation['payload']['call_kind']);
            self::assertCount(1, Scenario::$observed, $name);
            $cancelled = Scenario::$observed[0]['cancellation'];
            self::assertInstanceOf(ScopedCancellationContext::class, $cancelled->context);
            self::assertSame($preparation['payload']['scope_id'], $cancelled->context->scopeId);
            self::assertSame($preparation['payload']['request_id'], $cancelled->requestId);
            self::assertGreaterThan(0.0, Scenario::$observed[0]['remaining']);
        }
        Scenario::$observed = [];
    }

    public function test_a_selection_handle_boundary_needs_the_capability(): void
    {
        $fixture = self::fixture('handle-delivery');
        try {
            $descriptor = self::NATIVE_363;
            unset($descriptor['delivery_call_kinds']);
            $capability = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => $descriptor]);
            self::assertNotNull($capability);
            NativeCancellationScopeScenario::replayWith(Scenario::workflow(...), $capability,
                $fixture['history'], $fixture['workflow']['input'], $fixture['workflow']['task']);
            self::fail('A Server that does not list selection_handle never receives a handle boundary.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith('cancellation_scope_execution_not_supported:', $error->getMessage());
        }
    }

    /** @return array<string, array{string, string}> */
    public static function editedCancellations(): array
    {
        return [
            'schema' => ['schema', 'durable-workflow.scoped-wait-cancellation/v2'],
            'preparation' => ['preparation_history_event_id', 'another-preparation'],
            'request' => ['request_id', 'another-request'],
            'request event' => ['request_history_event_id', 'another-request-event'],
            'scope' => ['scope_id', 'another-scope'],
            'run' => ['workflow_run_id', 'another-run'],
            'deadline' => ['authority_deadline_at', '2099-01-01T00:00:00.000000Z'],
            'timer' => ['timer_id', 'another-timer'],
            'sequence' => ['sequence', 'shifted'],
            'condition key' => ['condition_key', 'another-key'],
            'cancelled after its deadline' => ['cancelled_at', '2099-01-01T00:00:00.000000Z'],
        ];
    }

    #[DataProvider('editedCancellations')]
    public function test_replay_refuses_an_edited_wait_cancellation(string $field, string $value): void
    {
        $fixture = self::fixture('condition-completed');
        $history = $fixture['history'];
        $index = self::index_of($history, 'ConditionWaitCancelled');
        if (in_array($field, ['timer_id', 'condition_key', 'cancelled_at'], true)) {
            $history[$index]['payload'][$field] = $value;
        } elseif ($field === 'sequence') {
            $history[$index]['payload']['sequence'] = 3;
        } else {
            $history[$index]['payload']['cancellation_scope'][$field] = $value;
        }
        $this->assertWaitHistoryRefused($history, $fixture);
    }

    public function test_replay_refuses_a_cancelled_wait_with_another_outcome(): void
    {
        $fixture = self::fixture('signal-completed');
        $history = $fixture['history'];
        $cancelled = $history[self::index_of($history, 'ConditionWaitCancelled')];
        $satisfied = $history[self::index_of($history, 'ConditionWaitSatisfied')];
        $satisfied['payload']['condition_wait_id'] = $cancelled['payload']['condition_wait_id'];
        $satisfied['id'] = 'joined-outcome';
        $history[] = [...$satisfied, 'sequence' => $history[count($history) - 1]['sequence'] + 1];
        $this->assertWaitHistoryRefused($history, $fixture);

        $history = $fixture['history'];
        $index = self::index_of($history, 'ConditionWaitCancelled');
        array_splice($history, $index + 1, 0, [[...$history[$index], 'id' => 'second-cancellation']]);
        foreach ($history as $position => &$event) { $event['sequence'] = $position + 1; }
        unset($event);
        $this->assertWaitHistoryRefused($history, $fixture);
    }

    public function test_replay_refuses_a_changed_scope_or_hash(): void
    {
        $fixture = self::fixture('signal-delivery');
        // The workflow now waits outside the scope.
        try {
            NativeCancellationScopeScenario::replayWith(static function (WorkflowContext $context): void {
                $context->cancellationScope(static fn (): string => 'opened');
                $context->waitCondition(static fn (): bool => false, 'scoped-go');
            }, CancellationScopeCapability::version1WithWaits(), $fixture['history'], ['signal'], $fixture['workflow']['task']);
            self::fail('A wait moved out of its recorded scope is nondeterministic.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('cancellation_scope_membership_changed', $error->reason);
        }
        // A preparation whose frozen wait no longer matches the history before it.
        $fixture = self::fixture('signal-completed');
        $history = $fixture['history'];
        $index = self::index_of($history, 'CancellationScopeDeliveryPrepared');
        $history[$index]['payload']['wait_members'][0]['descriptor_hash'] = str_repeat('0', 64);
        try {
            self::replay($history, $fixture);
            self::fail('A changed wait member hash is refused.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('invalid_cancellation_scope_history', $error->reason);
        }
    }

    public function test_deliver_receipts_name_each_frozen_waits_outcome(): void
    {
        foreach (['signal-completed' => [true], 'resolved-completed' => [false], 'handle-completed' => [true], 'kept-completed' => [true]] as $name => $cancelled) {
            $history = self::fixture($name)['history'];
            $preparation = self::event_of($history, 'CancellationScopeDeliveryPrepared');
            $members = $preparation['payload']['wait_members'];
            $receipts = self::receipts($history, $members);
            self::assertSame($cancelled, array_column($receipts, 'cancelled'), $name);
            CancellationScopeWaitFence::assertReceipts($receipts, $members, [], $history, $preparation['id']);
        }
        $history = self::fixture('signal-completed')['history'];
        $preparation = self::event_of($history, 'CancellationScopeDeliveryPrepared');
        $members = $preparation['payload']['wait_members'];
        $receipts = self::receipts($history, $members);
        // Native answers no receipts only when nothing was frozen.
        CancellationScopeWaitFence::assertReceipts(null, [], [], $history, $preparation['id']);
        CancellationScopeWaitFence::assertReceipts([], [], [], $history, $preparation['id']);
        $faults = [
            'missing' => null,
            'empty' => [],
            'not cancelled' => [[...$receipts[0], 'cancelled' => false]],
            'other event' => [[...$receipts[0], 'history_event_id' => $preparation['id']]],
            'other wait' => [[...$receipts[0], 'wait_id' => 'another-wait']],
            'extra' => [...$receipts, $receipts[0]],
        ];
        foreach ($faults as $fault => $answer) {
            try {
                CancellationScopeWaitFence::assertReceipts($answer, $members, [], $history, $preparation['id']);
                self::fail("A {$fault} receipt is refused.");
            } catch (\InvalidArgumentException) {
            }
        }
        // A cancellation another preparation recorded is not this delivery's.
        try {
            CancellationScopeWaitFence::assertReceipts($receipts, $members, [], $history, 'another-preparation');
            self::fail('A receipt for another preparation is refused.');
        } catch (\InvalidArgumentException) {
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     */
    private function assertWaitHistoryRefused(array $history, array $fixture): void
    {
        try {
            self::replay($history, $fixture);
            self::fail('An edited scoped wait cancellation is refused.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('cancellation_scope_wait_history_invalid', $error->reason, $error->getMessage());
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param list<array<string, mixed>> $members
     * @return list<array<string, mixed>>
     */
    private static function receipts(array $history, array $members): array
    {
        return array_map(static function (array $member) use ($history): array {
            $terminal = CancellationScopeWaitFence::terminal($history, $member);
            self::assertNotNull($terminal);

            return ['kind' => $member['kind'], 'wait_id' => $member['wait_id'], 'sequence' => $member['sequence'],
                'cancelled' => CancellationScopeWaitFence::isScopedCancellation($terminal), 'history_event_id' => $terminal['id']];
        }, $members);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function replay(array $history, array $fixture): array
    {
        return Scenario::replay($history, $fixture['workflow']['input'], $fixture['workflow']['task']);
    }

    /** @return array<string, mixed> */
    private static function fixture(string $name): array
    {
        return json_decode((string) file_get_contents(__DIR__."/fixtures/replay-regressions/native-cancellation-scope-wait-{$name}.json"),
            true, flags: JSON_THROW_ON_ERROR);
    }

    /** @param list<array<string, mixed>> $history */
    private static function index_of(array $history, string $type): int
    {
        foreach ($history as $index => $event) {
            if ($event['event_type'] === $type) {
                return $index;
            }
        }
        throw new \LogicException("The fixture records no {$type}.");
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<string, mixed>
     */
    private static function event_of(array $history, string $type): array
    {
        return $history[self::index_of($history, $type)];
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function row(string $id, int $sequence, string $type, array $payload): array
    {
        return ['id' => $id, 'sequence' => $sequence, 'event_type' => $type, 'payload' => $payload];
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['id' => 'event-'.$sequence, 'sequence' => $sequence, 'namespace' => 'tenant', 'event_type' => $type, 'payload' => $payload];
    }
}
