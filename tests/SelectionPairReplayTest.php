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

    /** @return array<string, mixed> */
    private static function fixture(string $name): array
    {
        return json_decode((string) file_get_contents(__DIR__."/fixtures/selection-pairs/native-selection-pair-{$name}.json"), true, flags: JSON_THROW_ON_ERROR);
    }
}
