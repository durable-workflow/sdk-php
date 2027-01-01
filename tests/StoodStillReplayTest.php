<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\StoodStillWorkflow;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** The runs were recorded by tests/Integration/StoodStillTest.php. */
final class StoodStillReplayTest extends TestCase
{
    private const DELIVERIES = ['CooperativeCancellationDelivered', 'CancellationScopeDeliveryPrepared', 'CancellationScopeDelivered'];

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testTheRecordedRunReplays(string $form, array $history): void
    {
        array_pop($history);

        $this->expectException(WorkflowCancelled::class);
        self::replay($form, $history);
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testEveryTaskDeliversTheCancellationWhereItWasRecorded(string $form, array $history): void
    {
        foreach ($history as $at => $event) {
            if (!in_array($event['event_type'], self::DELIVERIES, true)) {
                continue;
            }
            $asked = self::replay($form, array_slice($history, 0, $at));
            $delivery = $asked->cancellationDelivery ?? $asked->cancellationScopeDelivery?->boundary;
            self::assertSame([$event['payload']['call_kind'], $event['payload']['sequence']], [$delivery?->callKind, $delivery?->sequence]);
        }
    }

    public function testAStepThatThisTaskEndsNeedsNoDelivery(): void
    {
        [$form, $history] = iterator_to_array(self::runs())['condition-before-the-end-of-a-scope'];
        $asked = self::replay($form, array_slice($history, 0, self::first($history, 'ConditionWaitSatisfied')));

        self::assertNull($asked->cancellationScopeDelivery);
        self::assertSame(['resolve_condition_wait', 'record_side_effect', 'start_timer'], array_column($asked->commands, 'type'));
    }

    public function testTheRecordsOfThisTaskComeBeforeTheDeliveryToAnEarlierStep(): void
    {
        [$form, $history] = iterator_to_array(self::runs())['record-before-the-end-of-a-scope'];
        $asked = self::replay($form, array_slice($history, 0, $at = self::first($history, 'SideEffectRecorded')));

        self::assertSame(['record_side_effect'], array_column($asked->commands, 'type'));
        self::assertSame($history[$at]['payload']['sequence'] + 1, $asked->nextSequence);
        self::assertLessThan($asked->nextSequence, $asked->cancellationScopeDelivery?->boundary->sequence);
    }

    #[TestWith(['group'])]
    #[TestWith(['race'])]
    public function testAConditionInAShieldIsCheckedAlthoughItsScopeIsCancelled(string $shape): void
    {
        [$form, $history] = iterator_to_array(self::runs())["condition-of-a-{$shape}-in-a-shield-of-a-scope"];
        $asked = self::replay($form, array_slice($history, 0, self::first($history, 'ConditionWaitSatisfied')));

        self::assertSame('resolve_condition_wait', $asked->commands[0]['type'] ?? null);
    }

    public function testACompletedRunReplaysAlthoughACancellationCameDuringItsLastTask(): void
    {
        [, $history] = iterator_to_array(self::runs())['step-that-ended-after-its-scope'];
        $request = $history[self::first($history, 'CooperativeCancellationRequested')];
        $history = array_slice($history, 0, self::first($history, 'TimerFired') + 1);
        $next = count($history) + 1;
        $history = [...$history, ['sequence' => $next] + $request,
            ['id' => 'end', 'sequence' => $next + 1, 'type' => 'WorkflowCompleted', 'event_type' => 'WorkflowCompleted', 'payload' => []] + $request];
        $result = self::replayWith(static function (WorkflowContext $context): string {
            $step = $context->cancellationScope(static function (CancellationScope $scope) use ($context): mixed {
                $step = $context->startChildWorkflow('sleeps', [1], ['cancellation_policy' => 'abandon']);
                $scope->cancel('enough');

                return $step;
            });
            $context->sleep(3);
            $step->await();

            return 'done';
        }, 'x', $history);

        self::assertNull($result->cancellationScopeDelivery);
        self::assertNull($result->cancellationDelivery);
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
    }

    /** @param list<array<string, mixed>> $history */
    private static function first(array $history, string $type): int
    {
        return (int) array_search($type, array_column($history, 'event_type'), true);
    }

    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        foreach (glob(__DIR__.'/fixtures/stood-still/*.json') ?: [] as $file) {
            $run = json_decode((string) file_get_contents($file), true, flags: JSON_THROW_ON_ERROR);
            // An export holds one run, so its events don't name their namespace.
            yield basename($file, '.json') => [$run['form'],
                array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history'])];
        }
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(string $form, array $history): ReplayResult
    {
        return self::replayWith(StoodStillWorkflow::run(...), $form, $history);
    }

    /** @param list<array<string, mixed>> $history */
    private static function replayWith(\Closure $workflow, string $form, array $history): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay($workflow, $history, [$form], 'queue',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'stood still', 'run_id' => $start['workflow_run_id']],
            static function (): never { throw new \LogicException('The history has every local activity.'); });
    }
}
