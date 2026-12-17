<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\WorkflowClaimDeferred;
use PHPUnit\Framework\Attributes\DataProvider;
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

    /** @return iterable<string, array{mixed}> */
    public static function missingCapability(): iterable
    {
        yield 'absent' => [null];
        yield 'false' => [false];
        yield 'string' => ['true'];
    }

    /** @param array<string, mixed>|null $capabilities */
    private static function transport(?array $capabilities): FakeTransport
    {
        return new FakeTransport(handler: static function (string $method, string $uri) use ($capabilities): array {
            if (str_contains($uri, '/cluster/info')) {
                return $capabilities === null ? ['version' => '3.61.0'] : ['version' => '3.62.0', 'capabilities' => $capabilities];
            }

            return ['recorded' => true];
        });
    }

    #[DataProvider('missingCapability')]
    public function testCompletionFailsTheTaskInsteadOfSendingADirectiveTheServerDrops(mixed $flag): void
    {
        $transport = self::transport($flag === null ? null : ['workflow_streams' => true, 'workflow_stream_directives' => $flag]);
        $client = new Client('https://server.example', transport: $transport);
        $client->completeWorkflowTask('task', 'worker', 2, [self::stream($client)]);

        $uris = array_column($transport->requests, 'uri');
        self::assertCount(2, $uris);
        self::assertStringContainsString('/cluster/info', $uris[0]);
        self::assertStringEndsWith('/worker/workflow-tasks/task/fail', $uris[1]);
        $failure = $transport->requests[1]['body'];
        self::assertSame('worker', $failure['lease_owner']);
        self::assertSame(2, $failure['workflow_task_attempt']);
        self::assertSame('RuntimeCapabilityUnsupported', $failure['failure']['type'] ?? $failure['failure_type'] ?? null);
        self::assertStringStartsWith('workflow_stream_directives_unavailable:', $failure['failure']['message'] ?? $failure['message'] ?? '');
    }

    public function testCompletionSendsDirectivesToAServerThatAppliesThemWithoutAnotherDiscovery(): void
    {
        $transport = self::transport(['workflow_streams' => true, 'workflow_stream_directives' => true]);
        $client = new Client('https://server.example', transport: $transport);
        $client->workerClusterInfo();
        $client->completeWorkflowTask('task', 'worker', 1, [self::stream($client)]);
        $client->completeWorkflowTask('task-2', 'worker', 1, [['type' => 'complete_workflow']]);

        self::assertCount(3, $transport->requests);
        self::assertStringEndsWith('/worker/workflow-tasks/task/complete', $transport->requests[1]['uri']);
        self::assertSame('close', $transport->requests[1]['body']['commands'][0]['workflow_stream']['operation']);
    }

    public function testCommandsWithoutDirectivesNeverReadClusterInfo(): void
    {
        $transport = self::transport(null);
        $client = new Client('https://server.example', transport: $transport);
        $client->completeWorkflowTask('task', 'worker', 1, [['type' => 'record_side_effect', 'result' => $client->payloadCodec()->envelope(null)]]);

        self::assertCount(1, $transport->requests);
        self::assertStringEndsWith('/worker/workflow-tasks/task/complete', $transport->requests[0]['uri']);
    }

    public function testAnUpgradedServerIsDiscoveredOnTheRetriedTask(): void
    {
        $transport = new FakeTransport([
            ['version' => '3.61.0'],
            ['recorded' => true],
            ['version' => '3.62.0', 'capabilities' => ['workflow_stream_directives' => true]],
            ['recorded' => true],
        ]);
        $client = new Client('https://server.example', transport: $transport);
        $client->completeWorkflowTask('task', 'worker', 1, [self::stream($client)]);
        $client->completeWorkflowTask('task', 'worker', 2, [self::stream($client)]);

        self::assertStringEndsWith('/fail', $transport->requests[1]['uri']);
        self::assertStringContainsString('/cluster/info', $transport->requests[2]['uri']);
        self::assertStringEndsWith('/complete', $transport->requests[3]['uri']);
    }

    public function testPreparedCheckpointWithADirectiveIsDeferredOnAServerThatDropsIt(): void
    {
        $transport = self::transport(null);
        $client = new Client('https://server.example', transport: $transport);
        try {
            $client->preparedLocalActivityOperation('task', 'worker', 1, 'checkpoint', [
                'checkpoint_id' => 'c', 'start_sequence' => 1, 'commands' => [self::stream($client)],
            ]);
            self::fail('The client checkpointed a directive the Server drops.');
        } catch (WorkflowClaimDeferred $error) {
            self::assertStringStartsWith('workflow_stream_directives_unavailable:', $error->getMessage());
        }
        self::assertCount(1, $transport->requests);
        self::assertStringContainsString('/cluster/info', $transport->requests[0]['uri']);
    }
}
