<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\ArgumentCheck;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use Fiber;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Throwable;

/** A step that this worker can't do is never an error in the workflow: https://github.com/durable-workflow/sdk-php/issues/828 */
final class RefusedStepTest extends TestCase
{
    /** @return iterable<string, array{callable(WorkflowContext): mixed, string, bool}> the last value: whether the worker can run scopes */
    public static function refusals(): iterable
    {
        $inScope = static fn (callable $step): callable => static fn (WorkflowContext $c): mixed => $c->cancellationScope(static fn (): mixed => $step($c));
        $steps = [
            'scope without support' => [static fn (WorkflowContext $c): mixed => $c->cancellationScope(static fn (): mixed => $c->activity('in scope')),
                'cancellation_scope_execution_not_supported', false],
            'local activity on a worker without them' => [static fn (WorkflowContext $c): mixed => $c->localActivity('local'), 'explicitly refuses local activity', false],
            'target build without support' => [static fn (WorkflowContext $c): mixed => $c->continueAsNew(targetBuild: ContinueAsNewTargetBuild::Promoted),
                'unsupported_target_build', false],
            'local activity in a scope' => [$inScope(static fn (WorkflowContext $c): mixed => $c->localActivity('local')), 'cancellation_scope_local_activity_not_supported', true],
            'condition wait in a scope on an older Server' => [$inScope(static fn (WorkflowContext $c): mixed => $c->waitCondition(static fn (): bool => false, 'key', 5)),
                'cancellation_scope_condition_wait_not_supported', true],
            'Abandon activity in a scope on an older Server' => [$inScope(static fn (WorkflowContext $c): mixed => $c->activity('next', [], ['cancellation_policy' => 'abandon', 'schedule_to_close_timeout' => 60])),
                'cancellation_scope_activity_abandon_not_supported', true],
            'service operation in a scope' => [$inScope(static fn (WorkflowContext $c): mixed => $c->serviceOperation('endpoint', 'service', 'operation')),
                'service_operation_authoring_not_supported', true],
            'scope in a group' => [static fn (WorkflowContext $c): mixed => $c->all([static fn (): mixed => $c->cancellationScope(static fn (): mixed => 1)]),
                'cancellation_scope_opening_inside_group_not_supported', true],
        ];
        foreach ($steps as $name => [$step, $message, $scopes]) {
            foreach (['saga', 'catch', 'finally', 'plain'] as $place) {
                yield "{$name}, {$place}" => [$step, $place, $message, $scopes];
            }
        }
    }

    /** @param callable(WorkflowContext): mixed $step */
    #[DataProvider('refusals')]
    public function testTheTaskEndsAndTheWorkflowSeesNoError(callable $step, string $place, string $message, bool $scopes): void
    {
        /** @var list<string> $seen what the workflow noticed while its code ran */
        $seen = [];
        $note = static function (string $what) use (&$seen): void {
            if (Fiber::getCurrent() !== null) {
                $seen[] = $what;
            }
        };
        $workflow = static function (WorkflowContext $c) use ($step, $place, $note): mixed {
            $c->activity('book');
            if ($place === 'saga') {
                return $c->saga()->run(static function (Saga $saga) use ($c, $step): mixed {
                    $saga->addCompensation('unbook');

                    return $step($c);
                });
            }
            if ($place === 'plain') {
                return $step($c);
            }
            try {
                return $step($c);
            } catch (Throwable $error) {
                $note($error::class.': '.$error->getMessage());

                return $c->activity('undo');
            } finally {
                if ($place === 'finally') {
                    $note('finally');
                    $c->activity('cleanup');
                }
            }
        };

        try {
            $sent = array_column($this->replay($workflow, $scopes && !str_contains($message, 'opening_inside_group') ? self::afterAScopeOpened() : self::afterOneActivity(), [], [], $scopes)->commands, 'type');
            self::fail('The task went on with '.json_encode($sent));
        } catch (WorkflowClaimAborted $refusal) {
            self::assertStringContainsString($message, $refusal->getMessage());
        }
        self::assertSame([], $seen);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     */
    private function replay(callable $workflow, array $history, array $input, array $task, bool $scopes): \DurableWorkflow\Worker\ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, $input, 'queue',
            $task + ['workflow_type' => 'refused', 'workflow_id' => 'workflow', 'run_id' => 'run', 'cancel_requested' => false],
            $scopes ? static fn (): array => ['outcome' => 'completed', 'result' => 'local', 'attempts' => []] : null,
            allowCancellationScopeAuthoring: $scopes, replayCommittedCancellationScopes: $scopes, prepareCancellationScopeDelivery: $scopes,
            cancellationScopes: $scopes ? CancellationScopeCapability::version1() : null, argumentCheck: ArgumentCheck::off());
    }

    /** @return list<array<string, mixed>> */
    private static function afterOneActivity(): array
    {
        $activity = ['sequence' => 1, 'activity_type' => 'book', 'activity_execution_id' => 'execution-1', 'activity_attempt_id' => 'attempt-1'];

        return [
            self::event(1, 'WorkflowStarted', ['workflow_run_id' => 'run']),
            self::event(2, 'ActivityScheduled', $activity),
            self::event(3, 'ActivityStarted', $activity),
            self::event(4, 'ActivityCompleted', $activity + ['result' => (new AvroPayloadCodec())->envelope('booked'), 'payload_codec' => 'avro']),
        ];
    }

    /** @return list<array<string, mixed>> */
    private static function afterAScopeOpened(): array
    {
        return [...self::afterOneActivity(), self::event(5, 'CancellationScopeOpened', ['schema' => 'durable-workflow.cancellation-scope/v1',
            'workflow_run_id' => 'run', 'sequence' => 2, 'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false])];
    }

    /** @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(int $sequence, string $type, array $payload): array
    {
        return ['id' => "event-{$sequence}", 'sequence' => $sequence, 'event_type' => $type, 'namespace' => 'tenant', 'payload' => $payload,
            'recorded_at' => "2026-12-22T10:00:0{$sequence}.000000Z"];
    }
}
