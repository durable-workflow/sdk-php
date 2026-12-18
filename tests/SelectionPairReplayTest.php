<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Tests\Support\NativeSelectionPairScenario as Scenario;
use DurableWorkflow\Tests\Support\ReplayRegressionFixture;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The selection pairs of Native 3.67.0 (sdk-php#741, durable-workflow/server#1808),
 * replayed from Native 3.67.0 exports. PHP sends any selection shape and leaves the
 * pair check to the Server.
 *
 * The receipt-ordered condition exports are replay-regression fixtures: they need the
 * replay change that reads a timer's SelectionCandidateReady. The five other pairs replay
 * on earlier releases too, so their exports live in tests/fixtures/selection-pairs, outside
 * the corpus that must prove a replay change, and this test replays each of them.
 */
final class SelectionPairReplayTest extends TestCase
{
    /** @return array<string, array{string}> */
    public static function unchangedPairs(): array
    {
        $cases = [];
        foreach (glob(__DIR__.'/fixtures/selection-pairs/*.json') ?: [] as $path) {
            $cases[basename($path, '.json')] = [$path];
        }

        return $cases;
    }

    #[DataProvider('unchangedPairs')]
    public function test_a_native_3_67_selection_pair_replays_to_its_recorded_completion(string $path): void
    {
        $fixture = json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
        self::assertSame('golden.native-selection-pair', $fixture['workflow']['type']);

        self::assertSame($fixture['expected']['command_sequence'], ReplayRegressionFixture::execute($fixture));
    }
    /** @return list<array{string, string}> */
    public static function losingTimers(): array
    {
        return [['child-beats-timer', '2'], ['group-beats-timer', '3'], ['condition-beats-timer', '1']];
    }

    /** A timer that lost is cancelled at its own position, the third for a group of two children. */
    #[DataProvider('losingTimers')]
    public function test_a_losing_timer_is_cancelled_at_its_position(string $mode, string $sequence): void
    {
        $fixture = self::fixture("{$mode}-completed");
        $cancel = self::replay($fixture['history'], $fixture)[0];

        self::assertSame(['cancel_selection_operation', 'timer', (int) $sequence],
            [$cancel['type'], $cancel['operation_kind'], $cancel['member_base_sequence']]);
    }

    public function test_a_selection_authored_in_the_other_order_is_refused(): void
    {
        $fixture = self::fixture('child-beats-timer-completed');

        $this->expectException(NonDeterministicWorkflow::class);
        (new Replayer(new AvroPayloadCodec()))->replay(static fn (WorkflowContext $context): mixed => $context->select([
            'timer' => $context->deferTimer(3600),
            'child' => $context->deferChildWorkflow(Scenario::CHILD, [0]),
        ])->key, $fixture['history'], [], 'regression-corpus', $fixture['workflow']['task']);
    }

    /** The fire of a timer racing a receipt-ordered condition is a candidate the unsatisfied wait names. */
    public function test_an_unsatisfied_ordered_condition_names_the_timer_fire(): void
    {
        $fixture = self::fixture('ordered-timer-beats-condition-decision');
        $fired = self::event($fixture['history'], 'TimerFired');
        $candidate = self::event($fixture['history'], 'SelectionCandidateReady')['payload'];
        self::assertSame(['timer', $fired['id'], $fired['sequence']], [$candidate['operation_kind'], $candidate['resolution_event_id'],
            $candidate['resolution_event_sequence']]);

        $decision = self::replay($fixture['history'], $fixture)[0];
        self::assertSame(['resolve_condition_wait', false, $fired['id']], [$decision['type'], $decision['satisfied'],
            $decision['competing_resolution_event_id']]);
    }

    /** An input received before the fire satisfies the wait, though the worker saw both together. */
    public function test_an_input_received_before_the_fire_satisfies_the_ordered_condition(): void
    {
        $fixture = self::fixture('ordered-condition-beats-timer-decision');
        $received = self::event($fixture['history'], 'SignalReceived');
        self::assertLessThan(self::event($fixture['history'], 'TimerFired')['sequence'], $received['sequence']);

        $decision = self::replay($fixture['history'], $fixture)[0];
        self::assertSame(['resolve_condition_wait', true, $received['sequence']], [$decision['type'], $decision['satisfied'],
            $decision['input_receipt_sequence']]);
    }

    /** @return list<array{string, mixed}> */
    public static function changedCandidates(): array
    {
        return [
            ['resolution_event_id', 'another-event'],
            ['resolution_event_type', 'ChildRunCompleted'],
            ['resolution_event_sequence', 3],
        ];
    }

    #[DataProvider('changedCandidates')]
    public function test_a_candidate_that_names_another_terminal_is_refused(string $field, mixed $value): void
    {
        $fixture = self::fixture('ordered-timer-beats-condition-decision');
        $history = $fixture['history'];
        foreach ($history as $index => $event) {
            if ($event['event_type'] === 'SelectionCandidateReady') {
                $history[$index]['payload'][$field] = $value;
            }
        }

        try {
            self::replay($history, $fixture);
            self::fail('A changed SelectionCandidateReady replayed.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('condition_input_order_mismatch', $error->reason);
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $fixture
     * @return list<array<string, mixed>>
     */
    private static function replay(array $history, array $fixture): array
    {
        return Scenario::replay($history, $fixture['workflow']['input'],
            ['workflow_type' => Scenario::WORKFLOW, ...$fixture['workflow']['task']]);
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<string, mixed>
     */
    private static function event(array $history, string $type): array
    {
        foreach ($history as $event) {
            if ($event['event_type'] === $type) {
                return $event;
            }
        }
        throw new \LogicException("The fixture records no {$type}.");
    }

    /** @return array<string, mixed> */
    private static function fixture(string $name): array
    {
        $path = __DIR__."/fixtures/selection-pairs/native-selection-pair-{$name}.json";
        if (!is_file($path)) {
            $path = __DIR__."/fixtures/replay-regressions/native-selection-pair-{$name}.json";
        }

        return json_decode((string) file_get_contents($path), true, flags: JSON_THROW_ON_ERROR);
    }
}
