<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\AwaitInAShieldedScopeWorkflow;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Runs that AwaitInAShieldedScopeLiveTest recorded. */
final class AwaitInAShieldedScopeTest extends TestCase
{
    /** @return iterable<string, array{string, list<array<string, mixed>>}> */
    public static function runs(): iterable
    {
        $runs = json_decode((string) file_get_contents(__DIR__.'/fixtures/await-in-a-shielded-scope/sdk-3.80.0.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($runs as $form => $history) {
            yield $form => [$form, $history];
        }
    }

    /** @param list<array<string, mixed>> $history */
    #[DataProvider('runs')]
    public function testTheCancellationArrivesAfterTheScope(string $form, array $history): void
    {
        $start = $history[0]['payload'];
        $replay = static fn (int $length): ReplayResult => (new Replayer(new AvroPayloadCodec()))->replay(AwaitInAShieldedScopeWorkflow::run(...), array_slice($history, 0, $length), [$form], 'shielded',
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'shielded scope', 'run_id' => $start['workflow_run_id']]);
        $types = array_column($history, 'event_type');
        $ended = (int) array_search('ChildRunCompleted', $types, true);
        for ($length = (int) array_search('CooperativeCancellationRequested', $types, true) + 1; $length <= $ended; ++$length) {
            $waits = $replay($length);
            self::assertSame([null, null], [$waits->cancellationDelivery, $waits->cancellationScopeDelivery]);
        }
        $after = $replay($ended + 1);
        self::assertSame('timer', ($after->cancellationDelivery ?? $after->cancellationScopeDelivery?->boundary)?->callKind);
        $commands = $replay((int) array_search('ActivityScheduled', $types, true))->commands;

        self::assertSame(['schedule_activity'], array_column($commands, 'type'));
        self::assertSame([AwaitInAShieldedScopeWorkflow::SEEN], (new AvroPayloadCodec())->decodeEnvelope($commands[0]['arguments']));
    }
}
