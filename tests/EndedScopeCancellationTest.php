<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\DurableOperationHandle;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The cancellation of a scope whose body is over, while a step that started in it is still open (sdk-php#920).
 *
 * The fixtures hold recorded runs.
 */
final class EndedScopeCancellationTest extends TestCase
{
    /** @param array{string, int} $boundary */
    #[DataProvider('deliveries')]
    public function testTheOpenStepGetsTheCancellation(string $form, array $boundary): void
    {
        $history = self::recorded($form)['history'];
        $prepared = self::position($history, 'CancellationScopeDeliveryPrepared');
        $delivered = self::position($history, 'CancellationScopeDelivered');

        $first = $this->replay($form, array_slice($history, 0, $prepared))->cancellationScopeDelivery;
        self::assertSame($boundary, [$first?->boundary->callKind, $first?->boundary->sequence]);
        self::assertNull($first->preparationHistoryEventId);

        $again = $this->replay($form, array_slice($history, 0, $delivered))->cancellationScopeDelivery;
        self::assertSame($boundary, [$again?->boundary->callKind, $again?->boundary->sequence]);
        self::assertSame($history[$prepared]['id'], $again->preparationHistoryEventId);
    }

    /** @return iterable<string, array{string, array{string, int}}> */
    public static function deliveries(): iterable
    {
        yield 'the workflow cancels the scope and waits outside' => ['self', ['child', 2]];
        yield 'the child ends before the delivery' => ['wait', ['child', 2]];
        yield 'an activity that lost a race' => ['race', ['activity', 2]];
        yield 'an update cancels the scope' => ['update', ['child', 2]];
        yield 'the workflow returns' => ['return', ['child', 2]];
        yield 'the workflow throws' => ['throw', ['child', 2]];
        yield 'the whole run is cancelled' => ['run', ['child', 2]];
        yield 'the whole run is cancelled while it awaits an abandoned child' => ['abandoned', ['selection_handle', 4]];
        yield 'the whole run is cancelled while it awaits the abandoned loser of a race' => ['loser', ['selection_handle', 5]];
        yield 'the whole run is cancelled while it waits in a shield' => ['shielded', ['child', 2]];
        yield 'the workflow awaits the step in a scope inside its own one' => ['inner', ['selection_handle', 7]];
        yield 'the whole run is cancelled while it awaits the step there' => ['inner-run', ['selection_handle', 6]];
    }

    /** @param list<string> $commands */
    #[DataProvider('ends')]
    public function testTheWorkflowGoesOnWithoutTheCancellation(string $form, array $commands): void
    {
        $history = self::recorded($form)['history'];
        $ends = array_search('WorkflowCompleted', array_column($history, 'event_type'), true);
        // Once before the run has ended, and once as a finished run.
        foreach ([is_int($ends) ? array_slice($history, 0, $ends) : $history, $history] as $recorded) {
            $result = $this->replay($form, $recorded);

            self::assertNull($result->cancellationScopeDelivery);
            self::assertSame($commands, array_column($result->commands, 'type'));
        }
    }

    /** @return iterable<string, array{string, list<string>}> */
    public static function ends(): iterable
    {
        foreach (['self', 'wait', 'race', 'update', 'return', 'abandoned', 'loser', 'inner'] as $form) {
            yield $form => [$form, ['complete_workflow']];
        }
    }

    /** The awaited child has ended, so the open timer of its scope doesn't keep the workflow from going on. */
    public function testAnotherOpenStepOfTheScopeDoesNotHoldAFinishedOne(): void
    {
        $history = self::recorded('passed')['history'];
        foreach ([array_slice($history, 0, self::position($history, 'TimerCancelled')), $history] as $recorded) {
            $result = $this->replay('passed', $recorded);

            self::assertNull($result->cancellationScopeDelivery);
            self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        }
    }

    /** The step belongs to the run, so the run's cancellation ends it, also if the workflow awaits it in a scope. */
    public function testTheRunIsCancelledAtAStepFromOutsideTheScope(): void
    {
        $history = self::recorded('outside')['history'];
        $result = $this->replay('outside', array_slice($history, 0, self::position($history, 'ActivityCancelled')));

        self::assertNull($result->cancellationScopeDelivery);
        self::assertSame(['selection_handle', 1], [$result->cancellationDelivery?->callKind, $result->cancellationDelivery?->operationSequence]);
    }

    public function testTheErrorOfTheWorkflowStays(): void
    {
        $this->expectExceptionMessage('the end');

        $this->replay('throw', self::recorded('throw')['history']);
    }

    #[DataProvider('cancelledRuns')]
    public function testTheRunStillEndsAsCancelled(string $form): void
    {
        $this->expectException(WorkflowCancelled::class);

        $this->replay($form);
    }

    /** @return iterable<string, array{string}> */
    public static function cancelledRuns(): iterable
    {
        yield 'at a wait' => ['run'];
        yield 'after a shield' => ['shielded'];
        yield 'in a scope inside the step\'s own one' => ['inner-run'];
        yield 'in a scope that was opened after the step' => ['outside'];
    }

    /** The Server delivers a request on the next task, so the request must not share its task with the end of the run. */
    #[DataProvider('lastSteps')]
    public function testTheRequestIsRecordedBeforeTheRunEnds(string $form): void
    {
        $history = self::recorded($form)['history'];
        $result = $this->replay($form, array_slice($history, 0, self::position($history, 'CancellationScopeRequested')));

        self::assertSame(['request_scope_cancellation'], array_column($result->commands, 'type'));
    }

    /** @return iterable<string, array{string}> */
    public static function lastSteps(): iterable
    {
        yield 'the workflow returns' => ['return'];
        yield 'the workflow throws' => ['throw'];
    }

    public function testAChangedStepIsStillAnError(): void
    {
        $history = self::recorded('self')['history'];
        $this->expectException(NonDeterministicWorkflow::class);

        $this->replay('return', array_slice($history, 0, self::position($history, 'CancellationScopeDelivered')), 'self');
    }

    /** @param list<array<string, mixed>> $history */
    private static function position(array $history, string $event): int
    {
        $position = array_search($event, array_column($history, 'event_type'), true);
        self::assertIsInt($position);

        return $position;
    }

    /** @return array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} */
    private static function recorded(string $form): array
    {
        $run = json_decode((string) file_get_contents(__DIR__.'/fixtures/ended-scope.json'), true, flags: JSON_THROW_ON_ERROR)[$form];
        // An export holds one run, so its events don't name their namespace.
        $run['history'] = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history']);

        return $run;
    }

    /** @param list<array<string, mixed>>|null $history */
    private function replay(string $form, ?array $history = null, ?string $run = null): ReplayResult
    {
        $recorded = self::recorded($run ?? $form);

        return (new Replayer(new AvroPayloadCodec()))->replay(
            static fn (WorkflowContext $context): string => self::workflow($context, $form),
            $history ?? $recorded['history'],
            [],
            'ended-scope',
            ['workflow_type' => $form, 'workflow_id' => $recorded['workflow_id'], 'run_id' => $recorded['run_id']],
        );
    }

    /** The workflows whose runs the fixtures hold. */
    private static function workflow(WorkflowContext $context, string $form): string
    {
        $opened = null;
        $step = null;
        if ($form === 'passed') {
            $context->cancellationScope(static function () use ($context, &$step): void {
                $context->select(['a' => $context->deferActivity('slow'), 't' => $context->deferTimer(600)]);
                $step = $context->startChildWorkflow('kid', [], ['cancellation_policy' => 'try_cancel']);
            });
            // The run is cancelled here. The child has ended by then, and only the timer that lost is open.
            $context->cancellationShield(static function () use ($context): void {
                $context->sleep(3);
                $context->sleep(2);
            });
            $step?->await();

            return 'end';
        }
        if (in_array($form, ['inner', 'inner-run', 'outside'], true)) {
            $race = static fn (): DurableOperationHandle => $context->select([
                'a' => $context->deferActivity('slow', [], ['queue' => 'nobody']), 't' => $context->deferTimer(1),
            ])->handles['a'];
            try {
                $step = $form === 'outside' ? $race() : null;
                $context->cancellationScope(static function (CancellationScope $scope) use ($context, $form, $race, $step): void {
                    $step ??= $race();
                    if ($form === 'inner') {
                        $scope->cancel('stop');
                    }
                    $context->cancellationScope(static fn (): mixed => $context->cancellationScope(static fn (): mixed => $step->await()));
                });
            } catch (WorkflowCancelled $cancelled) {
                $context->sleep(1);

                return $context->isCancellationRequested() ? throw $cancelled : 'cancelled';
            }

            return 'end';
        }
        $policy = ['wait' => 'wait_cancellation_completed', 'abandoned' => 'abandon'][$form] ?? 'try_cancel';
        $context->cancellationScope(static function (CancellationScope $scope) use ($context, $form, $policy, &$opened, &$step): void {
            $opened = $scope;
            if ($form === 'race') {
                $context->select(['a' => $context->deferActivity('slow'), 't' => $context->deferTimer(1)]);

                return;
            }
            if ($form === 'loser') {
                $slow = $context->deferActivity('slow', [], ['cancellation_policy' => 'abandon', 'schedule_to_close_timeout' => 600]);
                $step = $context->select(['a' => $slow, 't' => $context->deferTimer(1)])->handles['a'];

                return;
            }
            $step = $context->startChildWorkflow('kid', [], ['cancellation_policy' => $policy]);
            if (!in_array($form, ['update', 'run', 'shielded', 'abandoned'], true)) {
                $context->sleep(1);
                $scope->cancel('stop');
            }
        });
        if ($form === 'race') {
            $opened?->cancel('stop');
        }
        if (in_array($form, ['abandoned', 'loser'], true)) {
            $opened?->cancel('left');
            try {
                $step?->await();
            } catch (WorkflowCancelled) {
                return 'cancelled';
            }
        }
        if ($form === 'throw') {
            throw new \RuntimeException('the end');
        }
        if ($form === 'shielded') {
            $context->cancellationShield(static function () use ($context): void {
                $context->sleep(3);
                $context->sleep(2);
            });
        }
        foreach (match ($form) { 'return' => [], 'run', 'shielded' => [60], default => [6] } as $seconds) {
            $context->sleep($seconds);
        }

        return 'end';
    }
}
