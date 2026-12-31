<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

final class ContinueAsNewTargetBuildTest extends TestCase
{
    private const PROTOCOL_HEADER = 'X-Durable-Workflow-Protocol-Version';

    public function testClosedPredecessorReplaysItsRecordedChoice(): void
    {
        $replayer = new Replayer(new AvroPayloadCodec());
        $start = ['event_type' => 'WorkflowStarted'];
        $closed = ['event_type' => 'WorkflowContinuedAsNew', 'payload' => [
            'sequence' => 1,
            'build_transition' => ['from_compatibility' => null, 'to_compatibility' => 'build-b', 'resolution' => 'promoted'],
        ]];
        $promoted = static fn (WorkflowContext $context) => $context->continueAsNew(
            ['next'], targetBuild: ContinueAsNewTargetBuild::Promoted,
        );
        self::assertSame([], $replayer->replay($promoted, [$start, $closed], [], 'queue')->commands);
        $inherited = static fn (WorkflowContext $context) => $context->continueAsNew(['next']);
        $legacyClose = ['event_type' => 'WorkflowContinuedAsNew', 'payload' => ['sequence' => 1]];
        $legacy = $replayer->replay($inherited, [$start, $legacyClose], [], 'queue')->commands;
        self::assertSame(['continue_as_new'], array_column($legacy, 'type'));
        self::assertArrayNotHasKey('target_build', $legacy[0]);

        $successor = ['event_type' => 'WorkflowStarted', 'payload' => $closed['payload']];
        $result = $replayer->replay(static fn (WorkflowContext $context, string $state): string => $state, [$successor], ['next'], 'queue');
        self::assertSame('complete_workflow', $result->commands[0]['type']);
    }

    public function testChangingTheAuthoredTargetOnReplayRefuses(): void
    {
        $history = [['event_type' => 'WorkflowContinuedAsNew', 'payload' => [
            'sequence' => 1,
            'build_transition' => ['from_compatibility' => 'build-a', 'to_compatibility' => 'build-b', 'resolution' => 'promoted'],
        ]]];
        try {
            (new Replayer(new AvroPayloadCodec()))->replay(
                static fn (WorkflowContext $context) => $context->continueAsNew(),
                $history, [], 'queue',
            );
            self::fail('Replay accepted a changed target.');
        } catch (NonDeterministicWorkflow $error) {
            self::assertSame('continue_as_new_target_changed', $error->reason);
        }
    }

    public function testOnlyContinuationsUseTheProtocolWithATarget(): void
    {
        $transport = FakeTransport::forWorker([['recorded' => true], ['recorded' => true], ['recorded' => true]]);
        $client = new Client('https://server.example', transport: $transport);
        foreach ([null, false, [], 1, 'Promoted', 'promoted '] as $invalid) {
            try {
                $client->completeWorkflowTask('task', 'worker', 1, [['type' => 'continue_as_new', 'target_build' => $invalid]]);
                self::fail('The client sent an invalid target.');
            } catch (InvalidArgumentException $error) {
                self::assertStringContainsString('invalid_target_build', $error->getMessage());
            }
        }
        $client->completeWorkflowTask('task', 'worker', 1, [['type' => 'continue_as_new', 'target_build' => 'inherited']]);
        $client->completeWorkflowTask('task-2', 'worker', 1, [['type' => 'continue_as_new']]);
        $client->completeWorkflowTask('task-3', 'worker', 1, [['type' => 'complete_workflow']]);
        self::assertSame(['1.21', '1.21', '1.20'], array_map(
            static fn (array $request): string => $request['headers'][self::PROTOCOL_HEADER], $transport->requests));
        self::assertSame('inherited', $transport->requests[0]['body']['commands'][0]['target_build']);
        self::assertArrayNotHasKey('target_build', $transport->requests[1]['body']['commands'][0]);
    }

    public function testWorkerReportsOnlyTheTypedPromotionRefusalAndContinuesPolling(): void
    {
        $polls = 0;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri) use (&$polls): array {
            if (str_ends_with($uri, '/worker/register')) {
                return [
                    'registered' => true, 'worker_id' => 'worker', 'namespace' => 'default', 'task_queue' => 'queue',
                    'protocol_version' => '1.21', 'server_capabilities' => [],
                ];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if (++$polls > 2) {
                    return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
                }

                return ['poll_status' => 'leased', 'server_time' => '2026-01-01T00:00:00.000000Z', 'task' => [
                    'task_id' => "task-{$polls}", 'workflow_task_attempt' => $polls, 'lease_owner' => 'worker',
                    'lease_expires_at' => '2026-01-01T00:01:00.000000Z',
                    'workflow_id' => 'workflow', 'run_id' => 'run', 'workflow_type' => 'continue',
                    'payload_codec' => 'avro', 'arguments' => (new AvroPayloadCodec())->envelope([]),
                    'history_events' => [['event_type' => 'WorkflowStarted', 'sequence' => 1]],
                ]];
            }
            if (str_ends_with($uri, '/task-1/complete')) {
                throw new TransportException('The promoted build is unavailable.', 409, [
                    'reason' => 'promoted_build_unavailable', 'retryable' => true, 'request_admitted' => false,
                ]);
            }
            if (str_ends_with($uri, '/task-1/fail') || str_ends_with($uri, '/task-2/complete')) {
                return ['recorded' => true];
            }
            if (str_ends_with($uri, '/activity-tasks/poll') || str_ends_with($uri, '/query-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/deregister') || str_ends_with($uri, '/heartbeat')) {
                return [];
            }

            self::fail("Unexpected request {$method} {$uri}.");
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker');
        $worker->registerWorkflow('continue', static fn (WorkflowContext $context) => $context->continueAsNew(
            ['next'], targetBuild: ContinueAsNewTargetBuild::Promoted,
        ));
        $worker->run(0);
        self::assertSame(['supported' => true, 'minimum_protocol_version' => '1.21'],
            $transport->requests[0]['body']['capability_manifest'][ContinueAsNewTargetBuild::CAPABILITY]);
        $writes = array_values(array_filter($transport->requests,
            static fn (array $request): bool => preg_match('#/workflow-tasks/task-[12]/(?:complete|fail)$#', $request['uri']) === 1));
        self::assertSame(3, $polls);
        self::assertCount(3, $writes);
        self::assertSame(['1.21', '1.21', '1.21'], array_map(
            static fn (array $request): string => $request['headers'][self::PROTOCOL_HEADER], $writes,
        ));
        self::assertSame('promoted', $writes[0]['body']['commands'][0]['target_build']);
        self::assertSame('promoted_build_unavailable', $writes[1]['body']['failure']['reason']);
        self::assertSame('worker', $writes[1]['body']['lease_owner']);
        self::assertSame(1, $writes[1]['body']['workflow_task_attempt']);
        self::assertSame(2, $writes[2]['body']['workflow_task_attempt']);
        self::assertSame('promoted', $writes[2]['body']['commands'][0]['target_build']);
    }
}
