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
 * A cancellation that arrives after `startChildWorkflow()` returned. It belongs to the wait where the workflow stands.
 *
 * The fixture holds runs of the workflow below, recorded with PHP SDK 3.70.0 on Server 3.77.1. That release delivered
 * the cancellation at the start instead. Only the run that waits for the child could end after that.
 */
final class StartedChildCancellationTest extends TestCase
{
    /** @param array{string, int, ?int} $expected */
    #[DataProvider('waits')]
    public function testTheCancellationArrivesAtTheWait(string $form, array $expected): void
    {
        $history = self::recorded($form)['history'];
        $requested = array_search('CooperativeCancellationRequested', array_column($history, 'event_type'), true);
        self::assertIsInt($requested);
        $length = $requested + ($form === 'scope' ? 2 : 1);

        $result = $this->replay($form, array_slice($history, 0, $length));
        $boundary = $result->cancellationDelivery ?? $result->cancellationScopeDelivery?->boundary;

        self::assertSame($expected, [$boundary?->callKind, $boundary?->sequence, $boundary?->operationSequence]);
    }

    /** @return iterable<string, array{string, array{string, int, ?int}}> */
    public static function waits(): iterable
    {
        yield 'a timer' => ['timer', ['timer', 2, null]];
        yield 'the child' => ['await', ['selection_handle', 2, 1]];
        yield 'a timer in a scope' => ['scope', ['timer', 3, null]];
    }

    public function testAStartThatIsNotRecordedYetGetsTheCancellation(): void
    {
        $history = array_values(array_filter(self::recorded('timer')['history'], static fn (array $event): bool => in_array(
            $event['event_type'], ['StartAccepted', 'WorkflowStarted', 'CooperativeCancellationRequested'], true)));

        $boundary = $this->replay('timer', $history)->cancellationDelivery;

        self::assertSame(['child', 1], [$boundary?->callKind, $boundary?->sequence]);
    }

    public function testARunThatRecordedTheDeliveryAtTheStartKeepsIt(): void
    {
        $this->expectException(WorkflowCancelled::class);

        $this->replay('await', self::recorded('await')['history']);
    }

    /** @return array{workflow_id: string, run_id: string, history: list<array<string, mixed>>} */
    private static function recorded(string $form): array
    {
        $run = json_decode((string) file_get_contents(__DIR__.'/fixtures/started-child/sdk-3.70.0.json'), true, flags: JSON_THROW_ON_ERROR)[$form];
        // An export holds one run, so its events don't name their namespace.
        $run['history'] = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $run['history']);

        return $run;
    }

    /** @param list<array<string, mixed>> $history */
    private function replay(string $form, array $history): ReplayResult
    {
        $run = self::recorded($form);

        return (new Replayer(new AvroPayloadCodec()))->replay(self::workflow(...), $history, [$form], 'compare-php',
            ['workflow_type' => 'started.parent', 'workflow_id' => $run['workflow_id'], 'run_id' => $run['run_id']]);
    }

    private static function workflow(WorkflowContext $context, string $form): void
    {
        $at = 'the start';
        $body = static function () use ($context, $form, &$at): void {
            $child = $context->startChildWorkflow('started.child');
            $at = 'the wait';
            $form === 'await' ? $child->await() : $context->sleep(60);
        };
        try {
            $form === 'scope' ? $context->cancellationScope($body) : $body();
        } catch (WorkflowCancelled $cancelled) {
            $context->cancellationShield(static fn (): mixed => $context->activity('started.cleanup', [$at]));
            throw $cancelled;
        }
    }
}
