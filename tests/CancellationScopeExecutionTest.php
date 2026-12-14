<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\CancellationPolicy;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Native cancellation scope execution, server cancellation_scopes v1 (sdk-php#702). */
final class CancellationScopeExecutionTest extends TestCase
{
    private const DESCRIPTOR = [
        'supported' => true, 'version' => 1, 'minimum_protocol_version' => '1.20',
        'worker_capability' => 'cooperative_cancellation', 'request_command' => 'request_scope_cancellation',
        'routes' => ['open', 'checkpoint', 'prepare', 'deliver'],
        'member_kinds' => ['activity', 'timer', 'child_workflow'],
        'refused_member_kinds' => ['signal_wait', 'condition_wait', 'local_activity'],
        'activity_cancellation_policies' => ['try_cancel', 'wait_cancellation_completed'],
        'child_cancellation_policies' => ['try_cancel', 'wait_cancellation_completed', 'abandon'],
        'child_request_context' => 'durable-workflow.cancellation-context/v1',
        'competing_roots' => 'conflict_recorded',
    ];

    public function test_the_version_1_descriptor_enables_scope_execution(): void
    {
        $capability = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => self::DESCRIPTOR]);
        self::assertNotNull($capability);
        self::assertSame(['activity', 'timer', 'child_workflow'], $capability->memberKinds);
        self::assertSame(['try_cancel', 'wait_cancellation_completed'], $capability->activityCancellationPolicies);
        self::assertTrue($capability->admitsMember('child_workflow'));
        self::assertFalse($capability->admitsMember('condition_wait'));
    }

    /** @param array<string, mixed> $capabilities */
    #[DataProvider('unsupportedDescriptors')]
    public function test_a_missing_or_other_descriptor_keeps_scopes_off(mixed $capabilities): void
    {
        self::assertNull(CancellationScopeCapability::fromServerCapabilities($capabilities));
    }

    public static function unsupportedDescriptors(): array
    {
        return [
            'Native 3.57.0' => [['cooperative_cancellation' => true]],
            'no capabilities' => [null],
            'not supported' => [['cancellation_scopes' => ['supported' => false] + self::DESCRIPTOR]],
            'version 2' => [['cancellation_scopes' => ['version' => 2] + self::DESCRIPTOR]],
            'other protocol' => [['cancellation_scopes' => ['minimum_protocol_version' => '1.21'] + self::DESCRIPTOR]],
            'other worker capability' => [['cancellation_scopes' => ['worker_capability' => 'other'] + self::DESCRIPTOR]],
            'other command' => [['cancellation_scopes' => ['request_command' => 'other'] + self::DESCRIPTOR]],
            'missing route' => [['cancellation_scopes' => ['routes' => ['open', 'prepare', 'deliver']] + self::DESCRIPTOR]],
            'boolean flag' => [['cancellation_scopes' => true]],
        ];
    }

    public function test_cancel_authors_the_request_and_keeps_running_without_raising(): void
    {
        $handler = static function (WorkflowContext $context): string {
            return $context->cancellationScope(static function (CancellationScope $scope) use ($context): string {
                $scope->cancel('customer withdrew', 45);
                $context->sleep(3600);

                return 'not reached in this task';
            });
        };
        $result = $this->replay($handler, [self::opening(1)]);
        self::assertSame([
            ['type' => 'request_scope_cancellation', 'scope_id' => 'scope-one', 'reason' => 'customer withdrew', 'cleanup_timeout_seconds' => 45],
            ['type' => 'start_timer', 'delay_seconds' => 3600, 'cancellation_scope_id' => 'scope-one'],
        ], $result->commands);
        self::assertNull($result->terminalFailure);
    }

    public function test_cancel_omits_unset_fields_and_the_body_receives_the_opened_scope(): void
    {
        $seen = null;
        $result = $this->replay(static function (WorkflowContext $context) use (&$seen): void {
            $context->cancellationScope(static function (CancellationScope $scope) use (&$seen): void {
                $seen = [$scope->id, $scope->parentId, $scope->shieldParent];
                $scope->cancel();
            }, shieldParent: true);
        }, [self::opening(1, shield: true)]);
        self::assertSame(['scope-one', 'root', true], $seen);
        self::assertSame(['type' => 'request_scope_cancellation', 'scope_id' => 'scope-one'], $result->commands[0]);
        self::assertSame('complete_workflow', $result->commands[1]['type']);
    }

    public function test_replay_matches_the_recorded_request_at_its_sequence(): void
    {
        $handler = static function (WorkflowContext $context): string {
            $context->cancellationScope(static fn (CancellationScope $scope) => $scope->cancel('first'));

            return $context->sideEffect(static fn (): string => 'after');
        };
        $result = $this->replay($handler, [self::opening(1), self::request(2)]);
        self::assertCount(2, $result->commands);
        self::assertSame('record_side_effect', $result->commands[0]['type']);
        self::assertSame('complete_workflow', $result->commands[1]['type']);
    }

    public function test_a_request_for_another_scope_at_the_sequence_is_nondeterministic(): void
    {
        $handler = static function (WorkflowContext $context): void {
            $outer = $context->cancellationScope(static fn (CancellationScope $scope): CancellationScope => $scope);
            $context->cancellationScope(static fn (CancellationScope $inner) => $outer->cancel());
        };
        try {
            $this->replay($handler, [self::opening(1), self::opening(2, 'scope-two'), self::request(3, 'scope-two')]);
            self::fail('A request for another scope must not replay.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('cancellation_scope_request_changed', $error->reason);
        }
    }

    public function test_a_recorded_request_cannot_be_replaced_by_another_command(): void
    {
        try {
            $this->replay(static function (WorkflowContext $context): void {
                $context->cancellationScope(static fn (): mixed => null);
                $context->sleep(5);
            }, [self::opening(1), self::request(2)]);
            self::fail('A removed request must not replay.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertStringContainsString('scope_cancellation', $error->getMessage());
        }
    }

    public function test_a_request_naming_an_unopened_scope_is_invalid_history(): void
    {
        try {
            $this->replay(static fn (WorkflowContext $context) => null, [self::opening(1), self::request(2, 'elsewhere')]);
            self::fail('An unopened scope must not replay.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('invalid_cancellation_scope_history', $error->reason);
        }
    }

    public function test_a_server_without_the_capability_refuses_cancel_before_any_command(): void
    {
        try {
            $this->replay(static function (WorkflowContext $context): void {
                $context->cancellationScope(static fn (CancellationScope $scope) => $scope->cancel());
            }, [self::opening(1)], capability: null);
            self::fail('Native 3.57.0 does not run the request command.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith('cancellation_scope_execution_not_supported:', $error->getMessage());
        }
    }

    public function test_a_worker_without_scope_authoring_refuses_the_scope(): void
    {
        $entered = false;
        try {
            (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context) use (&$entered): void {
                $context->cancellationScope(static function () use (&$entered): void { $entered = true; });
            }, [], [], 'php-workers', ['run_id' => 'run-one']);
            self::fail('Scopes need the advertised capability.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith('cancellation_scope_execution_not_supported:', $error->getMessage());
            self::assertFalse($entered);
        }
    }

    /** @param callable(WorkflowContext): mixed $body */
    #[DataProvider('refusedMembers')]
    public function test_refused_members_fail_before_any_command(callable $body, string $reason): void
    {
        try {
            $this->replay(static fn (WorkflowContext $context) => $context->cancellationScope(static fn () => $body($context)),
                [self::opening(1)]);
            self::fail('The Server refuses this scope member.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith($reason.':', $error->getMessage());
        }
    }

    public static function refusedMembers(): array
    {
        return [
            'condition wait' => [static fn (WorkflowContext $context) => $context->waitCondition(static fn (): bool => false),
                'cancellation_scope_condition_wait_not_supported'],
            'deferred condition' => [static fn (WorkflowContext $context) => $context->deferCondition(static fn (): bool => false),
                'cancellation_scope_condition_wait_not_supported'],
            'abandon activity' => [static fn (WorkflowContext $context) => $context->deferActivity('work', [], [
                'cancellation_policy' => CancellationPolicy::Abandon, 'schedule_to_close_timeout' => 60]),
                'cancellation_scope_activity_abandon_not_supported'],
        ];
    }

    public function test_a_policy_the_descriptor_does_not_list_is_refused(): void
    {
        $narrow = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => [
            'child_cancellation_policies' => ['try_cancel'], 'member_kinds' => ['activity', 'timer'],
        ] + self::DESCRIPTOR]);
        try {
            $this->replay(static fn (WorkflowContext $context) => $context->cancellationScope(
                static fn () => $context->deferChildWorkflow('child', [], ['cancellation_policy' => 'try_cancel'])), [self::opening(1)], $narrow);
            self::fail('A kind the descriptor does not list is refused.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith('cancellation_scope_child_workflow_not_supported:', $error->getMessage());
        }
        $policies = CancellationScopeCapability::fromServerCapabilities(['cancellation_scopes' => [
            'child_cancellation_policies' => ['try_cancel'],
        ] + self::DESCRIPTOR]);
        try {
            $this->replay(static fn (WorkflowContext $context) => $context->cancellationScope(
                static fn () => $context->deferChildWorkflow('child')), [self::opening(1)], $policies);
            self::fail('A policy the descriptor does not list is refused.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith('cancellation_scope_child_workflow_policy_not_supported:', $error->getMessage());
        }
    }

    public function test_scoped_members_carry_the_scope_and_waits_outside_it_stay_allowed(): void
    {
        $result = $this->replay(static function (WorkflowContext $context): array {
            $stop = $context->deferCondition(static fn (): bool => false);
            $members = $context->cancellationScope(static fn (): array => [
                $context->deferActivity('work', [], ['cancellation_policy' => 'wait_cancellation_completed']),
                $context->deferTimer(30),
                $context->deferChildWorkflow('child', [], ['cancellation_policy' => CancellationPolicy::TryCancel]),
            ]);

            return $context->all([...$members, $stop]);
        }, [self::opening(1)]);
        self::assertSame(['scope-one', 'scope-one', 'scope-one', null],
            array_map(static fn (array $command): ?string => $command['cancellation_scope_id'] ?? null, $result->commands));
        self::assertSame('try_cancel', $result->commands[2]['cancellation_policy']);
    }

    /** @param array{0: ?string, 1: ?int} $arguments */
    #[DataProvider('invalidRequests')]
    public function test_request_fields_are_checked_before_any_command(array $arguments): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->replay(static function (WorkflowContext $context) use ($arguments): void {
            $context->cancellationScope(static fn (CancellationScope $scope) => $scope->cancel(...$arguments));
        }, [self::opening(1)]);
    }

    public static function invalidRequests(): array
    {
        return [
            'long reason' => [[str_repeat('é', 1001), null]],
            'invalid UTF-8' => [["\xff", null]],
            'zero timeout' => [[null, 0]],
            'long timeout' => [[null, 3601]],
        ];
    }

    public function test_a_handle_cannot_cancel_inside_a_group_capture(): void
    {
        $this->expectException(\LogicException::class);
        $this->replay(static function (WorkflowContext $context): void {
            $context->cancellationScope(static fn (CancellationScope $scope) => $context->all([
                static function () use ($scope): void { $scope->cancel(); },
            ]));
        }, [self::opening(1)]);
    }

    /** @param callable(WorkflowContext): mixed $handler
     * @param list<array<string, mixed>> $history
     */
    private function replay(callable $handler, array $history, CancellationScopeCapability|false|null $capability = false): ReplayResult
    {
        return $this->replayWith($handler, $history, $capability === false ? CancellationScopeCapability::version1() : $capability);
    }

    /** @param list<array<string, mixed>> $history */
    private function replayWith(callable $handler, array $history, ?CancellationScopeCapability $capability): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($handler, $history, [], 'php-workers',
            ['run_id' => 'run-one', 'workflow_id' => 'workflow-one'], allowCancellationScopeAuthoring: true,
            replayCommittedCancellationScopes: true, prepareCancellationScopeDelivery: true, cancellationScopes: $capability);
    }

    /** @return array<string, mixed> */
    private static function opening(int $sequence, string $scopeId = 'scope-one', string $parent = 'root', bool $shield = false): array
    {
        return self::event($sequence + 1, 'CancellationScopeOpened', [
            'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-one',
            'sequence' => $sequence, 'scope_id' => $scopeId, 'parent_scope_id' => $parent, 'shield_parent' => $shield,
        ]);
    }

    /** @return array<string, mixed> */
    private static function request(int $sequence, string $scopeId = 'scope-one'): array
    {
        return self::event($sequence + 1, 'ScopeCancellationRequested', [
            'schema' => 'durable-workflow.scope-cancellation-request/v1', 'workflow_run_id' => 'run-one',
            'sequence' => $sequence, 'scope_id' => $scopeId, 'request_outcome' => 'accepted',
        ]);
    }

    /** @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['id' => 'event-'.$sequence, 'sequence' => $sequence, 'namespace' => 'tenant', 'event_type' => $type, 'payload' => $payload];
    }
}
