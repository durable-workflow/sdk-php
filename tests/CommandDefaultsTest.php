<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\CancellationScopeOpening;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Every field that the SDK sends for a step without options. What isn't here is left to the Server.
 *
 * A changed default changes what users' workflows do, so it belongs in the changelog. The cross-release replay
 * doesn't notice it, because a replay uses the recorded options.
 */
final class CommandDefaultsTest extends TestCase
{
    /** @param list<array<string, mixed>> $expected */
    #[DataProvider('steps')]
    public function testAStepWithoutOptionsSendsOnlyThis(Closure $workflow, array $expected): void
    {
        $commands = array_values(array_filter(
            self::replay($workflow)->commands,
            static fn (array $command): bool => $command['type'] !== 'complete_workflow',
        ));

        self::assertEquals($expected, $commands);
    }

    /** @return iterable<string, array{Closure, list<array<string, mixed>>}> */
    public static function steps(): iterable
    {
        $none = (new AvroPayloadCodec())->envelope([]);
        $activity = ['type' => 'schedule_activity', 'activity_type' => 'work', 'arguments' => $none, 'queue' => 'orders'];
        $child = ['type' => 'start_child_workflow', 'workflow_type' => 'child', 'arguments' => $none, 'queue' => 'orders',
            'cancellation_policy' => 'try_cancel'];

        yield 'activity' => [static fn (WorkflowContext $context) => $context->activity('work'), [$activity]];
        yield 'activity with a part of a retry policy' => [
            static fn (WorkflowContext $context) => $context->activity('work', [], ['retry_policy' => ['max_attempts' => 3]]),
            [[...$activity, 'retry_policy' => ['max_attempts' => 3]]],
        ];
        yield 'child workflow' => [static fn (WorkflowContext $context) => $context->childWorkflow('child'), [$child]];
        yield 'child workflow with a part of a retry policy' => [
            static fn (WorkflowContext $context) => $context->childWorkflow('child', [], ['retry_policy' => ['max_attempts' => 3]]),
            [[...$child, 'retry_policy' => ['max_attempts' => 3]]],
        ];
        yield 'started child workflow' => [
            static fn (WorkflowContext $context) => $context->startChildWorkflow('child'), [[...$child, 'await' => 'started']],
        ];
        $group = ['parallel_group_id' => 'parallel-activities:1:1', 'parallel_group_kind' => 'activity', 'parallel_group_base_sequence' => 1,
            'parallel_group_size' => 1, 'parallel_group_index' => 0];
        yield 'group' => [
            static fn (WorkflowContext $context) => $context->all([$context->deferActivity('work')]),
            [[...$activity, ...$group, 'parallel_group_path' => [$group]]],
        ];
        yield 'timer' => [static fn (WorkflowContext $context) => $context->sleep(5), [['type' => 'start_timer', 'delay_seconds' => 5]]];
        yield 'continue as new' => [
            static fn (WorkflowContext $context) => $context->continueAsNew(),
            [['type' => 'continue_as_new', 'arguments' => $none, 'queue' => 'orders']],
        ];
        yield 'signal to another workflow' => [
            static fn (WorkflowContext $context) => $context->signalExternalWorkflow('order-1', 'paid'),
            [['type' => 'signal_external_workflow', 'workflow_id' => 'order-1', 'signal_name' => 'paid', 'arguments' => $none]],
        ];
        yield 'service operation' => [
            static fn (WorkflowContext $context) => $context->serviceOperation('billing', 'invoices', 'create', [], ['idempotency_key' => 'order-1']),
            [['type' => 'start_service_operation', 'endpoint_name' => 'billing', 'service_name' => 'invoices', 'operation_name' => 'create',
                'request_payload' => $none, 'idempotency_key' => 'order-1', 'mode_override' => 'sync', 'wait_for' => 'completed',
                'metadata' => ['caller_sdk_language' => 'sdk-php']]],
        ];
        yield 'search attribute' => [
            static fn (WorkflowContext $context) => $context->upsertSearchAttributes(['total' => 1]),
            [['type' => 'upsert_search_attributes', 'attributes' => ['total' => 1]]],
        ];
        yield 'memo' => [
            static fn (WorkflowContext $context) => $context->upsertMemo(['total' => 1]),
            [['type' => 'upsert_memo', 'entries' => (new AvroPayloadCodec())->envelope(['total' => 1])]],
        ];
    }

    public function testAWaitWithoutATimeLimitSendsNone(): void
    {
        $command = self::replay(static function (WorkflowContext $context): void {
            $paid = false;
            $context->waitCondition(static fn (): bool => $paid);
        })->commands[0];

        self::assertSame(['type', 'condition_definition_fingerprint'], array_keys($command));
        self::assertSame('open_condition_wait', $command['type']);
    }

    public function testALocalActivityMayTakeAnHour(): void
    {
        $command = self::replay(static fn (WorkflowContext $context) => $context->localActivity('work'))->commands[0];
        // What the attempt itself reports isn't a default.
        unset($command['attempts'], $command['outcome'], $command['result'], $command['duration_ms']);

        self::assertEquals(['type' => 'record_local_activity', 'activity_type' => 'work', 'execution_mode' => 'local',
            'arguments' => (new AvroPayloadCodec())->envelope([]), 'start_to_close_timeout' => 3600], $command);
    }

    public function testAPreparedLocalActivityMayTakeAnHour(): void
    {
        $codec = new AvroPayloadCodec();
        $prepared = self::replay(static fn (WorkflowContext $context) => $context->localActivity('work', options: ['cancellation_policy' => 'try_cancel']))->preparedLocalActivity;

        self::assertNotNull($prepared);
        self::assertEquals(['type' => 'record_local_activity', 'activity_type' => 'work', 'execution_mode' => 'local',
            'arguments' => $codec->envelope([]), 'payload_codec' => 'avro', 'cancellation_policy' => 'try_cancel', 'start_to_close_timeout' => 3600], $prepared->descriptor($codec));
    }

    public function testACancellationScopeIsNotShielded(): void
    {
        $opening = self::replay(static fn (WorkflowContext $context) => $context->cancellationScope(static fn (): mixed => null))
            ->cancellationScopeOpening;

        self::assertEquals(new CancellationScopeOpening(sequence: 1, parentScopeId: 'root', shieldParent: false), $opening);
    }

    public function testACancelledScopeGetsTheCleanupTimeOfTheServer(): void
    {
        $history = [['id' => 'event-2', 'sequence' => 2, 'namespace' => 'tenant', 'event_type' => 'CancellationScopeOpened', 'payload' => [
            'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-one',
            'sequence' => 1, 'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false,
        ]]];
        $commands = self::replay(static fn (WorkflowContext $context) => $context->cancellationScope(
            static fn (CancellationScope $scope) => $scope->cancel(),
        ), $history)->commands;

        self::assertSame(['type' => 'request_scope_cancellation', 'scope_id' => 'scope-one'], $commands[0]);
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(Closure $workflow, array $history = []): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [], 'orders', ['run_id' => 'run-one'],
            localActivityExecutor: static fn (): array => ['outcome' => 'completed', 'result' => null]);
    }
}
