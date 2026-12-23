<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Worker\CancellationPolicy;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Native cancellation scope execution, server cancellation_scopes v1 (sdk-php#702). */
final class CancellationScopeExecutionTest extends TestCase
{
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

    public function test_a_worker_without_scope_authoring_refuses_the_scope(): void
    {
        $entered = false;
        try {
            (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context) use (&$entered): void {
                $context->cancellationScope(static function () use (&$entered): void { $entered = true; });
            }, [], [], 'php-workers', ['run_id' => 'run-one'], cancellationScopes: false);
            self::fail('Scopes need cooperative cancellation.');
        } catch (WorkflowClaimAborted $error) {
            self::assertStringStartsWith('cancellation_scope_execution_not_supported:', $error->getMessage());
            self::assertFalse($entered);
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
    private function replay(callable $handler, array $history): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($handler, $history, [], 'php-workers',
            ['run_id' => 'run-one', 'workflow_id' => 'workflow-one']);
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
