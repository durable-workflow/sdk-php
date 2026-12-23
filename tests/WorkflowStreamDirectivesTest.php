<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use PHPUnit\Framework\TestCase;

/** sdk-php#727: Native before 3.62.0 drops workflow_stream directives (server#1870). */
final class WorkflowStreamDirectivesTest extends TestCase
{
    /** @return array<string, mixed> */
    private static function stream(Client $client): array
    {
        return ['type' => 'record_side_effect', 'result' => $client->payloadCodec()->envelope(null), 'workflow_stream' => [
            'operation' => 'close', 'stream_name' => 'output', 'command_identity' => 'command-1', 'command_ordinal' => 0,
        ]];
    }

    public function testACompletionSendsAStreamDirectiveWithoutAskingTheServerFirst(): void
    {
        $transport = new FakeTransport([['recorded' => true]]);
        $client = new Client('https://server.example', transport: $transport);
        $client->completeWorkflowTask('task', 'worker', 1, [self::stream($client)]);

        self::assertCount(1, $transport->requests);
        self::assertStringEndsWith('/worker/workflow-tasks/task/complete', $transport->requests[0]['uri']);
        self::assertSame('close', $transport->requests[0]['body']['commands'][0]['workflow_stream']['operation']);
    }
}
