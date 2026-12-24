<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Transport\PollTransport;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Worker\ActivityHeartbeatCheckpoint;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Psr7\HttpFactory;
use GuzzleHttp\Psr7\Response;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Heartbeat details travel as JSON. A map in them comes back as a map, also one that looks like a list in PHP (sdk-php#884). */
final class HeartbeatMapsTest extends TestCase
{
    /** @return iterable<string, array{array<string, mixed>, string, array<string, mixed>}> */
    public static function details(): iterable
    {
        $list = AvroMapValue::fromPairs([['0', ' a '], ['1', '']]);
        $empty = AvroMapValue::fromPairs([]);
        yield 'a map that looks like a list' => [['v' => $list], '{"v":{"0":" a ","1":""}}', ['v' => $list]];
        yield 'an empty map' => [['v' => $empty], '{"v":{}}', ['v' => $empty]];
        yield 'maps in a list in a map' => [['v' => ['k' => [$empty, $list]]], '{"v":{"k":[{},{"0":" a ","1":""}]}}', ['v' => ['k' => [$empty, $list]]]];
        yield 'a map with other keys' => [['v' => AvroMapValue::fromPairs([['a', 1], ['7', 2.0]])], '{"v":{"a":1,"7":2.0}}', ['v' => ['a' => 1, 7 => 2.0]]];
        yield 'lists and texts' => [['v' => [], 'w' => [1, 'x'], 'x' => null], '{"v":[],"w":[1,"x"],"x":null}', ['v' => [], 'w' => [1, 'x'], 'x' => null]];
    }

    /**
     * @param array<string, mixed> $sent
     * @param array<string, mixed> $expected
     */
    #[DataProvider('details')]
    public function testTheNextAttemptReadsWhatWasSent(array $sent, string $json, array $expected): void
    {
        $task = '{"task":{"task_id":"t","last_heartbeat_details":'.$json.'}}';
        $mock = new MockHandler([new Response(200, [], '{"can_continue":true}'), new Response(200, ['Content-Type' => 'application/json'], $task),
            new Response(200, ['Content-Type' => PollTransport::MEDIA_TYPE], '{"schema":"durable-workflow.poll-transport.v1","status":200,"headers":{},"body":'.$task.'}')]);
        $factory = new HttpFactory();
        $client = new Client('https://server.example', transport: new Psr18Transport(new GuzzleClient(['handler' => HandlerStack::create($mock)]), $factory, $factory));

        $client->heartbeatActivityTask('t', 'attempt', 'worker', $sent);
        self::assertStringContainsString('"details":'.$json, (string) $mock->getLastRequest()?->getBody());
        foreach (['plain', 'framed'] as $form) {
            $received = $client->pollActivityTask('worker', 'queue')['last_heartbeat_details'];
            self::assertEquals($expected, $received, $form);
            self::assertEquals($expected, ActivityHeartbeatCheckpoint::received($received, '2026-12-24T10:00:00Z')->details(), $form);
        }
    }
}
