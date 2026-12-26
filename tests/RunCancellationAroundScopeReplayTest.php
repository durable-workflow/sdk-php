<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\AroundScopeWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** The runs were recorded by tests/Integration/RunCancellationAroundScopeTest.php (durable-workflow/.github#904). */
final class RunCancellationAroundScopeReplayTest extends TestCase
{
    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testTheRecordedRunReplays(string $form, array $history): void
    {
        self::assertSame('WorkflowCancelled', array_pop($history)['event_type']);
        $error = null;
        try {
            self::replay($form, $history);
        } catch (WorkflowCancelled|\RuntimeException $error) {
        }
        self::assertNotNull($error);
        self::assertNotInstanceOf(NonDeterministicWorkflow::class, $error);
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testTheRunsCancellationIsAskedForWhereItWasRecorded(string $form, array $history): void
    {
        $at = self::delivery($history);
        $payload = $history[$at]['payload'];
        $delivery = self::replay($form, array_slice($history, 0, $at))->cancellationDelivery;

        self::assertSame([$payload['call_kind'], $payload['sequence']], [$delivery?->callKind, $delivery?->sequence]);
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testAnotherPlaceFailsTheReplay(string $form, array $history): void
    {
        array_pop($history);
        $at = self::delivery($history);
        $history[$at]['payload']['call_kind'] = $history[$at]['payload']['call_kind'] === 'cancellation_scope' ? 'activity' : 'cancellation_scope';

        $this->expectException(NonDeterministicWorkflow::class);
        self::replay($form, $history);
    }

    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        foreach (glob(__DIR__.'/fixtures/around-scope/*.json') ?: [] as $file) {
$form = str_replace('-', ' ', basename($file, '.json'));
            // An export holds one run, so its events don't name their namespace.
            yield $form => [$form, array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'],
                json_decode((string) file_get_contents($file), true, flags: JSON_THROW_ON_ERROR))];
        }
    }

    /** @param list<array<string, mixed>> $history */
    private static function delivery(array $history): int
    {
        return (int) array_search('CooperativeCancellationDelivered', array_column($history, 'event_type'), true);
    }

    /** @param list<array<string, mixed>> $history */
    private static function replay(string $form, array $history): ReplayResult
    {
        $start = $history[0]['payload'];

        return (new Replayer(new AvroPayloadCodec()))->replay(AroundScopeWorkflow::run(...), $history, [$form], 'queue',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'around', 'run_id' => $start['workflow_run_id']]);
    }
}
