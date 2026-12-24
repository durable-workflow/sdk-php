<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A cancellation that is requested while a workflow task ends a wait and goes on to a timer. It belongs to the timer.
 *
 * Both files hold runs of the workflow below. Those in sdk-3.69.2-upgraded.json began with PHP SDK 3.69.2 on Server
 * 3.76.0, which were replaced between that task and the next one. Those in sdk-3.70.0.json ran on Server 3.77.0 alone.
 */
final class PassedWaitCancellationTest extends TestCase
{
    /** @param array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} $run */
    #[DataProvider('runs')]
    public function testTheCancellationArrivesAtTheTimer(string $form, array $run): void
    {
        $delivered = array_search(true, array_map(static fn (array $event): bool => in_array($event['event_type'],
            ['CancellationScopeDeliveryPrepared', 'CooperativeCancellationDelivered'], true), $run['history']), true);
        self::assertIsInt($delivered);
        // The Server cancels the timer with the delivery.
        $before = array_values(array_filter(array_slice($run['history'], 0, $delivered), static fn (array $event): bool => $event['event_type'] !== 'TimerCancelled'));

        $result = $this->replay($form, $run, $before);
        $boundary = $result->cancellationDelivery ?? $result->cancellationScopeDelivery?->boundary;
        $timers = array_column(array_column(array_filter($before, static fn (array $event): bool => $event['event_type'] === 'TimerScheduled'), 'payload'), 'sequence');
        self::assertSame(['timer', max($timers)], [$boundary?->callKind, $boundary?->sequence]);

        // The rest of the run follows from there: the cleanup has run, and the workflow ends as cancelled.
        $this->expectException(WorkflowCancelled::class);
        $this->replay($form, $run, $run['history']);
    }

    /** @return iterable<string, array{string, array<string, mixed>}> */
    public static function runs(): iterable
    {
        foreach (['sdk-3.69.2-upgraded', 'sdk-3.70.0'] as $file) {
            foreach (self::recorded($file) as $form => $run) {
                yield "{$file} {$form}" => [$form, $run];
            }
        }
    }

    /** The rule for the older rows needs a wait that names its occurrence. No run of this release has one, so the rule changes nothing there. */
    public function testNoWaitOfThisReleaseNamesAnOccurrence(): void
    {
        $named = static fn (string $file): array => array_keys(array_filter(self::recorded($file),
            static fn (array $run): bool => array_filter(array_column(array_column($run['history'], 'payload'), 'condition_wait_occurrence_id')) !== []));

        self::assertSame([], $named('sdk-3.70.0'));
        self::assertSame(array_keys(self::recorded('sdk-3.69.2-upgraded')), $named('sdk-3.69.2-upgraded'));
    }

    /** @return array<string, array{workflow_id: string, run_id: string, history: list<array<string, mixed>>}> */
    private static function recorded(string $file): array
    {
        $runs = json_decode((string) file_get_contents(__DIR__."/fixtures/passed-waits/{$file}.json"), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as &$run) {
            // An export holds one run, so its events don't name their namespace.
            $run['history'] = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'] ?? null, 'namespace' => 'default'], $run['history']);
        }

        return $runs;
    }

    /**
     * @param array<string, mixed> $run
     * @param list<array<string, mixed>> $history
     */
    private function replay(string $form, array $run, array $history): ReplayResult
    {
        return (new Replayer(new AvroPayloadCodec()))->replay(self::workflow(...), $history, [$form], 'passed',
            ['workflow_type' => 'f', 'workflow_id' => $run['workflow_id'], 'run_id' => $run['run_id']]);
    }

    /** @return list<string> */
    private static function workflow(WorkflowContext $x, string $form): array
    {
        $at = 'none';
        $go = static fn (): bool => $x->signals('go') !== [];
        $lost = static fn (): mixed => $x->select(['t' => $x->deferTimer(1), 'c' => $x->deferCondition($go, 'go')])->handles['c']->await();
        $wait = static fn (): mixed => match ($form) {
            'condition', 'inscope' => $x->waitCondition($go, 'go'),
            'scope' => $x->cancellationScope(static fn (): bool => $x->waitCondition($go, 'go')),
            'group' => $x->all([static fn () => $x->waitCondition($go, 'go'), static fn () => $x->sleep(1)]),
            'race' => $x->select([static fn () => $x->waitCondition($go, 'go'), static fn () => $x->sleep(60)]),
            'stream' => $x->messageStream('s')->receiveOne(),
            'lost', 'lostscope' => $lost(),
        };
        $steps = static function () use ($x, $wait, &$at): void {
            try {
                $wait();
            } catch (WorkflowCancelled $cancelled) {
                $at = 'wait';
                throw $cancelled;
            }
            try {
                $x->sleep(20);
            } catch (WorkflowCancelled $cancelled) {
                $at = 'timer';
                throw $cancelled;
            }
        };
        try {
            in_array($form, ['inscope', 'lostscope'], true) ? $x->cancellationScope($steps) : $steps();
        } catch (WorkflowCancelled $cancelled) {
            $x->cancellationShield(static fn () => $x->activity('report', [$at]));
            throw $cancelled;
        }

        return [$at];
    }
}
