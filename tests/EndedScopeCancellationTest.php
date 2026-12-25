<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The cancellation of a scope whose body is over, while a step that started in it is still open (sdk-php#920).
 *
 * `delivered.json` holds runs that this version recorded. In `sdk-3.71.0.json`, PHP SDK 3.71.0 recorded the start of the
 * runs. That release never delivered such a cancellation, so the step went on.
 */
final class EndedScopeCancellationTest extends TestCase
{
    /** @param array{string, int} $boundary */
    #[DataProvider('deliveries')]
    public function testTheOpenStepGetsTheCancellation(string $form, array $boundary): void
    {
        $history = self::recorded('delivered.json', $form)['history'];
        $prepared = self::position($history, 'CancellationScopeDeliveryPrepared');
        $delivered = self::position($history, 'CancellationScopeDelivered');

        $first = $this->replay('delivered.json', $form, array_slice($history, 0, $prepared))->cancellationScopeDelivery;
        self::assertSame($boundary, [$first?->boundary->callKind, $first?->boundary->sequence]);
        self::assertNull($first->preparationHistoryEventId);

        $again = $this->replay('delivered.json', $form, array_slice($history, 0, $delivered))->cancellationScopeDelivery;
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
        yield 'the whole run is cancelled while it waits in a shield' => ['shielded', ['child', 2]];
    }

    /** @param list<string> $commands */
    #[DataProvider('ends')]
    public function testTheWorkflowGoesOnWithoutTheCancellation(string $form, array $commands): void
    {
        $history = self::recorded('delivered.json', $form)['history'];
        $ends = array_search('WorkflowCompleted', array_column($history, 'event_type'), true);
        $result = $this->replay('delivered.json', $form, is_int($ends) ? array_slice($history, 0, $ends) : $history);

        self::assertNull($result->cancellationScopeDelivery);
        self::assertSame($commands, array_column($result->commands, 'type'));
    }

    /** @return iterable<string, array{string, list<string>}> */
    public static function ends(): iterable
    {
        foreach (['self', 'wait', 'race', 'update', 'return'] as $form) {
            yield $form => [$form, ['complete_workflow']];
        }
    }

    public function testTheErrorOfTheWorkflowStays(): void
    {
        $this->expectExceptionMessage('the end');

        $this->replay('delivered.json', 'throw', self::recorded('delivered.json', 'throw')['history']);
    }

    #[DataProvider('cancelledRuns')]
    public function testTheRunStillEndsAsCancelled(string $form): void
    {
        $this->expectException(WorkflowCancelled::class);

        $this->replay('delivered.json', $form);
    }

    /** @return iterable<string, array{string}> */
    public static function cancelledRuns(): iterable
    {
        yield 'at a wait' => ['run'];
        yield 'after a shield' => ['shielded'];
    }

    /** The Server delivers a request on the next task, so the request must not share its task with the end of the run. */
    #[DataProvider('lastSteps')]
    public function testTheRequestIsRecordedBeforeTheRunEnds(string $form): void
    {
        $history = self::recorded('delivered.json', $form)['history'];
        $result = $this->replay('delivered.json', $form, array_slice($history, 0, self::position($history, 'CancellationScopeRequested')));

        self::assertSame(['request_scope_cancellation'], array_column($result->commands, 'type'));
    }

    /** @return iterable<string, array{string}> */
    public static function lastSteps(): iterable
    {
        yield 'the workflow returns' => ['return'];
        yield 'the workflow throws' => ['throw'];
    }

    #[DataProvider('openRuns')]
    public function testARunOfThePreviousReleaseThatHasNotGoneOnGetsTheCancellation(string $form): void
    {
        $delivery = $this->replay('sdk-3.71.0.json', $form)->cancellationScopeDelivery;

        self::assertSame(['child', 2], [$delivery?->boundary->callKind, $delivery?->boundary->sequence]);
    }

    /** @return iterable<string, array{string}> */
    public static function openRuns(): iterable
    {
        yield 'the workflow cancelled the scope' => ['self'];
        yield 'an update cancelled the scope' => ['update'];
    }

    /** A later task recorded a step outside the scope. This version delivers before that, so an earlier one did it. */
    public function testARunThatThePreviousReleaseCarriedOnKeepsItsChild(): void
    {
        $result = $this->replay('sdk-3.71.0.json', 'more');

        self::assertNull($result->cancellationScopeDelivery);
        self::assertSame(['start_timer'], array_column($result->commands, 'type'));
    }

    public function testAChangedStepIsStillAnError(): void
    {
        $history = self::recorded('delivered.json', 'self')['history'];
        $this->expectException(NonDeterministicWorkflow::class);

        $this->replay('delivered.json', 'return', array_slice($history, 0, self::position($history, 'CancellationScopeDelivered')), 'self');
    }

    /** @param list<array<string, mixed>> $history */
    private static function position(array $history, string $event): int
    {
        $position = array_search($event, array_column($history, 'event_type'), true);
        self::assertIsInt($position);

        return $position;
    }

    /** @return array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} */
    private static function recorded(string $file, string $form): array
    {
        $run = json_decode((string) file_get_contents(__DIR__.'/fixtures/ended-scope/'.$file), true, flags: JSON_THROW_ON_ERROR)[$form];
        // An export holds one run, so its events don't name their namespace.
        $run['history'] = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history']);

        return $run;
    }

    /** @param list<array<string, mixed>>|null $history */
    private function replay(string $file, string $form, ?array $history = null, ?string $run = null): ReplayResult
    {
        $recorded = self::recorded($file, $run ?? $form);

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
        $policy = $form === 'wait' ? 'wait_cancellation_completed' : 'try_cancel';
        $context->cancellationScope(static function (CancellationScope $scope) use ($context, $form, $policy, &$opened): void {
            $opened = $scope;
            if ($form === 'race') {
                $context->select(['a' => $context->deferActivity('slow'), 't' => $context->deferTimer(1)]);

                return;
            }
            $context->startChildWorkflow('kid', [], ['cancellation_policy' => $policy]);
            if (!in_array($form, ['update', 'run', 'shielded'], true)) {
                $context->sleep(1);
                $scope->cancel('stop');
            }
        });
        if ($form === 'race') {
            $opened?->cancel('stop');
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
        foreach (match ($form) { 'return' => [], 'more' => [2, 5, 2], 'run', 'shielded' => [60], default => [6] } as $seconds) {
            $context->sleep($seconds);
        }

        return 'end';
    }
}
