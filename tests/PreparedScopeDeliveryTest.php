<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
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
 * The fixtures hold recorded runs. Their names say the open step, where the workflow waits (with an `o`: all of it in an
 * outer scope), and whether the run was cancelled before the workflow cancelled its scope (`early`), before the delivery
 * was prepared, or between the preparation and the delivery.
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
        // The Server refuses the outer scope's delivery until the inner one has had its own.
        yield 'a child, in an outer scope that is cancelled too' => ['child-osleep-during', ['child', 3]];
        yield 'an activity, in an outer scope that is cancelled too' => ['activity-oawait-before', ['activity', 4]];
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

    /**
     * The scope had the run's request already, so history has no request of the workflow's own.
     *
     * @param array{string, int} $boundary
     */
    #[DataProvider('cancelledAfterTheRun')]
    public function testAScopeThatTheWorkflowCancelsAfterTheRunGetsItsDeliveryInAShield(string $name, array $boundary): void
    {
        $history = self::recorded($name)['history'];
        $prepared = self::position($history, 'CancellationScopeDeliveryPrepared');
        self::assertNotContains('ScopeCancellationRequested', array_column($history, 'event_type'));

        $delivery = $this->replay($name, array_slice($history, 0, $prepared))->cancellationScopeDelivery;

        self::assertSame($boundary, [$delivery?->boundary->callKind, $delivery?->boundary->sequence]);
    }

    /** @return iterable<string, array{string, array{string, int}}> */
    public static function cancelledAfterTheRun(): iterable
    {
        yield 'a child' => ['child-hold-early', ['child', 2]];
        yield 'a child, in an outer scope' => ['child-ohold-early', ['child', 3]];
        yield 'a timer, in an outer scope' => ['timer-ohold-early', ['timer', 4]];
    }

    /** The Server may hold the delivery until the child has stopped, and the shield must not wait for that. */
    public function testAShieldWithOtherWorkGoesOnFirst(): void
    {
        $history = self::recorded('child-shield-during')['history'];
        $result = $this->replay('child-shield-during', array_slice($history, 0, self::position($history, 'CancellationScopeRequestConflicted') + 1));

        self::assertNull($result->cancellationScopeDelivery);
        self::assertSame([], $result->commands);
    }

    /** The workflow awaited the step of its cancelled scope in a shield. That holds the run's cancellation back, and the next step gets it. */
    public function testTheRunsCancellationArrivesAtTheStepAfterTheShield(): void
    {
        $history = self::recorded('timer-hold-early')['history'];
        $delivery = $this->replay('timer-hold-early', array_slice($history, 0, self::position($history, 'CooperativeCancellationDelivered')))->cancellationDelivery;

        self::assertSame('activity', $delivery?->callKind);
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
        // In `timer-hold-early`, the run's cancellation came with the scope's, where the shield ended.
        foreach (array_diff(array_keys(self::fixtures()), ['timer-hold-early']) as $name) {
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
        [$step, $form, $moment] = explode('-', $name);

        return (new Replayer(new AvroPayloadCodec()))->replay(
            static fn (WorkflowContext $context): string => self::outer($context, $step, $form, $moment === 'early'),
            $history,
            [],
            'prepared-scope-delivery',
            ['workflow_type' => 'hold', 'workflow_id' => $recorded['workflow_id'], 'run_id' => $recorded['run_id']],
        );
    }

    /** The workflow whose runs the fixtures hold. */
    private static function outer(WorkflowContext $context, string $step, string $form, bool $early): string
    {
        if (!str_starts_with($form, 'o')) {
            return self::workflow($context, $step, $form, $early);
        }
        $result = '';
        $context->cancellationScope(static function () use ($context, $step, $form, $early, &$result): void {
            $result = self::workflow($context, $step, substr($form, 1), $early);
        });

        return $result;
    }

    private static function workflow(WorkflowContext $context, string $step, string $form, bool $early): string
    {
        $open = null;
        $seen = '';
        $context->cancellationScope(static function (CancellationScope $scope) use ($context, $step, $early, &$open): void {
            $open = match ($step) {
                'child' => $context->startChildWorkflow('kid'),
                'activity' => $context->select(['now' => $context->deferTimer(1), 'late' => $context->deferActivity('slow', [], ['heartbeat_timeout' => 30])])->handles['late'],
                default => $context->select(['now' => $context->deferActivity('undo', ['first']), 'late' => $context->deferTimer(100)])->handles['late'],
            };
            if ($early) {
                $context->cancellationShield(static fn (): mixed => $context->activity('stop', [$context->workflowId])); // It cancels the run.
            }
            $scope->cancel('left');
        });
        $await = static function () use ($step, $early, &$open, &$seen): void {
            try {
                $open?->await();
                $seen = 'result';
            } catch (WorkflowCancelled $cancelled) {
                $seen = $step === 'timer' ? 'cancelled' : 'ended';
                if ($early && $step === 'timer') {
                    throw $cancelled;
                }
            }
        };
        try {
            if ($form === 'shield') {
                $context->cancellationShield(static function () use ($context): void {
                    $context->sleep(2);
                    $context->sleep(1);
                });
            }
            match ($form) {
                'hold' => $context->cancellationShield($await),
                'sleep' => null,
                default => $await(),
            };
            $context->sleep(60);
        } catch (WorkflowCancelled $cancelled) {
            $context->activity('undo', [$seen]);
            throw $cancelled;
        }

        return 'not cancelled';
    }
}
