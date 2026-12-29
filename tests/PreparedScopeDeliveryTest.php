<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Exception\DurableOperationCancelled;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The run is cancelled while the cancellation of a scope is on its way to a step that the workflow left open there.
 * The Server waits for that delivery, and nothing else ends the step.
 *
 * The fixtures hold recorded runs. Their names say the open step, where the workflow waits, and whether the run was
 * cancelled before the delivery was prepared or between the preparation and the delivery.
 */
final class PreparedScopeDeliveryTest extends TestCase
{
    /** @param array{string, int} $boundary */
    #[DataProvider('prepared')]
    public function testAPreparedDeliveryIsSentAlthoughTheRunIsCancelled(string $name, array $boundary): void
    {
        $history = self::recorded($name)['history'];
        $prepared = self::position($history, 'CancellationScopeDeliveryPrepared');
        $cancelled = self::position($history, 'CancellationScopeRequestConflicted'); // the last event of the run's cancellation
        self::assertLessThan(self::position($history, 'CancellationScopeDelivered'), $cancelled);

        $delivery = $this->replay($name, array_slice($history, 0, max($prepared, $cancelled) + 1))->cancellationScopeDelivery;

        self::assertSame($boundary, [$delivery?->boundary->callKind, $delivery?->boundary->sequence]);
        self::assertSame($history[$prepared]['id'], $delivery->preparationHistoryEventId);
    }

    /** @return iterable<string, array{string, array{string, int}}> */
    public static function prepared(): iterable
    {
        yield 'a child' => ['child-await-during', ['child', 2]];
        yield 'an activity' => ['activity-await-during', ['activity', 3]];
        yield 'a timer' => ['timer-await-during', ['timer', 3]];
        yield 'a child, awaited in a shield' => ['child-hold-before', ['child', 2]];
        yield 'an activity, awaited in a shield' => ['activity-hold-before', ['activity', 3]];
        yield 'a timer, awaited in a shield' => ['timer-hold-before', ['timer', 3]];
    }

    /** @param array{string, int} $boundary */
    #[DataProvider('shielded')]
    public function testAStepThatAShieldWaitsForGetsItsOwnScopesCancellation(string $name, array $boundary): void
    {
        $history = self::recorded($name)['history'];
        $requested = self::position($history, 'CancellationScopeRequestConflicted');
        self::assertLessThan(self::position($history, 'CancellationScopeDeliveryPrepared'), $requested);

        $delivery = $this->replay($name, array_slice($history, 0, $requested + 1))->cancellationScopeDelivery;

        self::assertSame($boundary, [$delivery?->boundary->callKind, $delivery?->boundary->sequence]);
        self::assertNull($delivery->preparationHistoryEventId);
    }

    /** @return iterable<string, array{string, array{string, int}}> */
    public static function shielded(): iterable
    {
        yield 'a child' => ['child-hold-before', ['child', 2]];
        yield 'an activity' => ['activity-hold-before', ['activity', 3]];
        yield 'a timer' => ['timer-hold-before', ['timer', 3]];
    }

    /** The Server may hold the delivery until the child has stopped, and the shield must not wait for that. */
    public function testAShieldWithOtherWorkGoesOnFirst(): void
    {
        $history = self::recorded('child-shield-during')['history'];
        $result = $this->replay('child-shield-during', array_slice($history, 0, self::position($history, 'CancellationScopeRequestConflicted') + 1));

        self::assertNull($result->cancellationScopeDelivery);
        self::assertSame([], $result->commands);
    }

    #[DataProvider('names')]
    public function testTheFinishedRunReplays(string $name): void
    {
        $this->expectException(WorkflowCancelled::class);

        $this->replay($name, self::recorded($name)['history']);
    }

    /** @return iterable<string, array{string}> */
    public static function names(): iterable
    {
        foreach (array_keys(self::fixtures()) as $name) {
            yield $name => [$name];
        }
    }

    /** @return array<string, array{workflow_id: string, run_id: string, history: list<array<string, mixed>>}> */
    private static function fixtures(): array
    {
        return json_decode((string) file_get_contents(__DIR__.'/fixtures/prepared-scope-delivery.json'), true, flags: JSON_THROW_ON_ERROR);
    }

    /** @return array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} */
    private static function recorded(string $name): array
    {
        $run = self::fixtures()[$name];
        // An export holds one run, so its events don't name their namespace.
        $run['history'] = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history']);

        return $run;
    }

    /** @param list<array<string, mixed>> $history */
    private static function position(array $history, string $event): int
    {
        $position = array_search($event, array_column($history, 'event_type'), true);
        self::assertIsInt($position);

        return $position;
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(string $name, array $history): ReplayResult
    {
        $recorded = self::recorded($name);
        [$step, $form] = explode('-', $name);

        return (new Replayer(new AvroPayloadCodec()))->replay(
            static fn (WorkflowContext $context): string => self::workflow($context, $step, $form),
            $history,
            [],
            'prepared-scope-delivery',
            ['workflow_type' => 'hold', 'workflow_id' => $recorded['workflow_id'], 'run_id' => $recorded['run_id']],
        );
    }

    /** The workflow whose runs the fixtures hold. */
    private static function workflow(WorkflowContext $context, string $step, string $form): string
    {
        $open = null;
        $seen = '';
        $context->cancellationScope(static function (CancellationScope $scope) use ($context, $step, &$open): void {
            $open = match ($step) {
                'child' => $context->startChildWorkflow('kid'),
                'activity' => $context->select(['now' => $context->deferTimer(1), 'late' => $context->deferActivity('slow', [], ['heartbeat_timeout' => 30])])->handles['late'],
                default => $context->select(['now' => $context->deferActivity('undo', ['first']), 'late' => $context->deferTimer(100)])->handles['late'],
            };
            $scope->cancel('left');
        });
        $await = static function () use (&$open, &$seen): void {
            try {
                $open?->await();
                $seen = 'result';
            } catch (WorkflowCancelled) {
                $seen = 'cancelled';
            } catch (ChildWorkflowFailed|ActivityFailed|DurableOperationCancelled) {
                $seen = 'ended';
            }
        };
        try {
            if ($form === 'shield') {
                $context->cancellationShield(static function () use ($context): void {
                    $context->sleep(2);
                    $context->sleep(1);
                });
            }
            $form === 'hold' ? $context->cancellationShield($await) : $await();
            $context->sleep(60);
        } catch (WorkflowCancelled $cancelled) {
            $context->activity('undo', [$seen]);
            throw $cancelled;
        }

        return 'not cancelled';
    }
}
