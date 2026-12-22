<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\ConditionWaitResolutionClock;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Every event type the Server records (durable-workflow/.github#896). The SDK either
 * reads a type or skips it. scripts/ci/check-history-event-types.py compares the list
 * in tests/fixtures/history-event-types.json with the Server's own.
 *
 * The histories are runs on Server 3.74.0 that each refused two starts of their own
 * workflow ID while they waited.
 */
final class HistoryEventTypesTest extends TestCase
{
    /** @return array{read: list<string>, skipped: list<string>} */
    private static function types(): array
    {
        return json_decode((string) file_get_contents(__DIR__.'/fixtures/history-event-types.json'), true, flags: JSON_THROW_ON_ERROR);
    }

    public function test_the_list_says_which_types_the_sdk_reads(): void
    {
        $source = '';
        foreach (new \RecursiveIteratorIterator(new \RecursiveDirectoryIterator(dirname(__DIR__).'/src', \FilesystemIterator::SKIP_DOTS)) as $file) {
            $source .= $file->getExtension() === 'php' ? file_get_contents($file->getPathname()) : '';
        }
        $types = self::types();
        $named = static fn (string $type): bool => str_contains($source, "'{$type}'");

        self::assertSame([], array_values(array_filter($types['read'], static fn (string $type): bool => !$named($type))));
        self::assertSame([], array_values(array_filter($types['skipped'], $named)));
    }

    /** @return array<string, array{string, \Closure}> */
    public static function waits(): array
    {
        $after = static fn (WorkflowContext $context, mixed $result): array => [$result, $context->activity('fast', ['after'])];
        $signalled = static fn (WorkflowContext $context): \Closure => static fn (): bool => $context->signals('go') !== [];

        return [
            'activity' => ['activity', static fn (WorkflowContext $context): array => $after($context, $context->activity('slow', [6]))],
            'timer' => ['timer', static function (WorkflowContext $context) use ($after): array {
                $context->sleep(6);

                return $after($context, 'timer');
            }],
            'signal' => ['signal', static fn (WorkflowContext $context): array => $after($context,
                $context->waitCondition($signalled($context), key: 'go', timeout: 120))],
            'child' => ['child', static fn (WorkflowContext $context): array => $after($context, $context->childWorkflow('kid'))],
            'group' => ['group', static fn (WorkflowContext $context): array => $after($context, $context->all([
                $context->deferActivity('slow', [4]), $context->deferActivity('fast', ['x']),
            ]))],
            'several steps' => ['later', static function (WorkflowContext $context) use ($after, $signalled): array {
                $first = $context->activity('fast', ['first']);
                $context->sleep(5);
                $value = $context->sideEffect(static fn (): string => 'side');
                $context->waitCondition($signalled($context), key: 'go');

                return $after($context, [$first, $value]);
            }],
        ];
    }

    #[DataProvider('waits')]
    public function test_a_skipped_event_changes_nothing_wherever_it_is(string $name, \Closure $workflow): void
    {
        $fixture = json_decode((string) file_get_contents(__DIR__."/fixtures/duplicate-starts/{$name}.json"), true, flags: JSON_THROW_ON_ERROR);
        $recorded = $fixture['history'];
        self::assertSame('WorkflowCompleted', array_pop($recorded)['event_type']);
        $refused = array_values(array_filter($recorded, static fn (array $event): bool => $event['event_type'] === 'StartRejected'));
        self::assertCount(2, $refused);
        $plain = array_values(array_filter($recorded, static fn (array $event): bool => $event['event_type'] !== 'StartRejected'));

        $completed = self::commands($workflow, $recorded);
        self::assertSame(['complete_workflow'], array_column($completed, 'type'));
        self::assertEquals(self::commands($workflow, $plain), $completed);
        // Every history a workflow task could have had, up to this event.
        for ($length = 2; $length <= count($plain); ++$length) {
            $history = array_slice($plain, 0, $length);
            $expected = self::commands($workflow, $history);
            foreach (self::types()['skipped'] as $type) {
                $payload = $type === 'StartRejected' ? $refused[0]['payload'] : ['sequence' => 1];
                for ($at = 2; $at <= $length; ++$at) {
                    $with = $history;
                    array_splice($with, $at, 0, [['event_type' => $type, 'timestamp' => $history[$at - 1]['timestamp'], 'payload' => $payload]]);
                    self::assertEquals($expected, self::commands($workflow, $with), "{$type} after event {$at} of {$length}");
                }
            }
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function commands(\Closure $workflow, array $history): array
    {
        foreach (array_keys($history) as $index) {
            $history[$index]['sequence'] = $index + 1;
        }

        $replayer = new Replayer(new AvroPayloadCodec());
        $replayer->useConditionOccurrenceDeadline(true);

        return $replayer->replay($workflow, $history, [], 'orders',
            [ConditionWaitResolutionClock::AUTHORING => true])->commands;
    }
}
