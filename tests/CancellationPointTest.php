<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\BusyWorkerWorkflow;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** The worker says where the workflow waits (durable-workflow/server#2300). BusyWorkerCancellationTest shows what the Server does with it. */
final class CancellationPointTest extends TestCase
{
    /** @return iterable<string, array{string, array<string, int|string>|null}> */
    public static function forms(): iterable
    {
        yield 'an activity' => ['alone', ['sequence' => 1, 'call_kind' => 'activity', 'sequence_span' => 1]];
        yield 'a group' => ['in a group', ['sequence' => 1, 'call_kind' => 'parallel', 'sequence_span' => 2]];
        yield 'a race' => ['in a race', ['sequence' => 1, 'call_kind' => 'parallel', 'sequence_span' => 2]];
        yield 'a child' => ['in a child', ['sequence' => 1, 'call_kind' => 'child', 'sequence_span' => 1]];
        yield 'a child that the workflow only starts here' => ['in a started child', null];
        yield 'a shield' => ['in a shield', null];
    }

    /** @param array<string, int|string>|null $place */
    #[DataProvider('forms')]
    public function testTheReplayNamesThePlace(string $form, ?array $place): void
    {
        $result = (new Replayer(new AvroPayloadCodec()))->replay(BusyWorkerWorkflow::run(...), [], ['id', $form, 'try_cancel'], 'queue');

        self::assertSame($place, $result->cancellationPoint);
    }

    public function testThePlaceGoesWithACompletionAndWithAWait(): void
    {
        $place = ['sequence' => 1, 'call_kind' => 'timer', 'sequence_span' => 1];
        $transport = new FakeTransport([[], []]);
        $client = new Client('http://localhost:8080', transport: $transport);
        $client->completeWorkflowTask('task', 'worker', 1, [['type' => 'start_timer', 'delay_seconds' => 1]], cancellationPoint: $place);
        $client->completeWorkflowTask('task', 'worker', 2, [], cancellationPoint: $place);

        self::assertSame([$place, $place], array_map(static fn (array $request): mixed => $request['body']['cancellation_point'] ?? null, $transport->requests));
        self::assertStringEndsWith('/fail', $transport->requests[1]['uri']);
    }
}
