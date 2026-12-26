<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\WentOnWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** The runs were recorded by tests/Integration/CancellationAfterAwaitTest.php (durable-workflow/.github#1036). */
final class CancellationAfterAwaitReplayTest extends TestCase
{
    private const DELIVERIES = ['CooperativeCancellationDelivered', 'CancellationScopeDeliveryPrepared', 'CancellationScopeDelivered'];

    /**
     * @param list<string> $form
     * @param list<array<string, mixed>> $history
     */
    #[DataProvider('runs')]
    public function testTheRecordedRunReplays(array $form, array $history): void
    {
        array_pop($history);

        $this->expectException(WorkflowCancelled::class);
        self::replay($form, $history);
    }

    /**
     * @param list<string> $form
     * @param list<array<string, mixed>> $history
     */
    #[DataProvider('runs')]
    public function testTheNextStepGetsTheCancellationInEveryTask(array $form, array $history): void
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

    /**
     * @param list<string> $form
     * @param list<array<string, mixed>> $history
     */
    #[DataProvider('runs')]
    public function testAnotherStepAtThePlaceOfTheCancellationFails(array $form, array $history): void
    {
        array_pop($history);
        $form[2] = $form[2] === 'timer' ? 'activity' : 'timer';

        $this->expectException(NonDeterministicWorkflow::class);
        self::replay($form, $history);
    }

    /** @return iterable<string, array{list<string>, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        foreach (glob(__DIR__.'/fixtures/went-on/*.json') ?: [] as $file) {
            $run = json_decode((string) file_get_contents($file), true, flags: JSON_THROW_ON_ERROR);
            // An export holds one run, so its events don't name their namespace.
            yield basename($file, '.json') => [$run['form'],
                array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history'])];
        }
    }

    /**
     * @param list<string> $form
     * @param list<array<string, mixed>> $history
     */
    private static function replay(array $form, array $history): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay(WentOnWorkflow::run(...), $history, $form, 'queue',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'went on', 'run_id' => $start['workflow_run_id']]);
    }
}
