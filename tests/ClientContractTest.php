<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

final class ClientContractTest extends TestCase
{
    public function testStartUsesControlPlaneHeadersAndOfficialAvroEnvelope(): void
    {
        $transport = new FakeTransport([[
            'workflow_id' => 'order-1',
            'run_id' => 'run-1',
            'workflow_type' => 'order',
        ]]);
        $client = new Client('https://server.example/', transport: $transport, token: 'token', namespace: 'tenant-a');

        $handle = $client->startWorkflow('order', 'order-1', 'workers', [['sku' => 'A']]);

        self::assertSame('run-1', $handle->selectedRunId);
        self::assertSame('https://server.example/api/workflows', $transport->requests[0]['uri']);
        self::assertSame('2', $transport->requests[0]['headers']['X-Durable-Workflow-Control-Plane-Version']);
        self::assertSame('tenant-a', $transport->requests[0]['headers']['X-Namespace']);
        self::assertSame('Bearer token', $transport->requests[0]['headers']['Authorization']);
        self::assertSame('avro', $transport->requests[0]['body']['input']['codec']);
        self::assertSame([['sku' => 'A']], $client->payloadCodec()->decodeEnvelope($transport->requests[0]['body']['input']));
    }

    public function testSelectedRunSignalUsesGuardedRoute(): void
    {
        $transport = new FakeTransport([[]]);
        $client = new Client('https://server.example', transport: $transport);

        $client->workflowHandle('order/1', 'run/2')->signalSelectedRun('approve now', ['Ada']);

        self::assertSame(
            'https://server.example/api/workflows/order%2F1/runs/run%2F2/signal/approve%20now',
            $transport->requests[0]['uri'],
        );
    }

    public function testWorkerRequestsAdvertiseWorkerProtocol(): void
    {
        $transport = new FakeTransport([['task' => null]]);
        $client = new Client('https://server.example', transport: $transport);

        self::assertNull($client->pollActivityTask('worker-1', 'queue', 0));
        self::assertSame('1.20', $transport->requests[0]['headers']['X-Durable-Workflow-Protocol-Version']);
        self::assertSame('php-activity-poll', substr($transport->requests[0]['body']['poll_request_id'], 0, 17));
    }

    public function testWorkerDiscoveryDoesNotRequireOrUseAControlCredential(): void
    {
        foreach ([null, 'control-test'] as $controlToken) {
            $transport = new FakeTransport([['version' => '3.77.0', 'worker_protocol' => ['version' => '1.20']]]);
            $client = new Client('https://server.example', namespace: 'tenant-a', transport: $transport,
                workerToken: 'worker-test', controlToken: $controlToken, workerProtocolVersion: '1.20');

            self::assertSame('1.20', $client->workerClusterInfo()->raw['worker_protocol']['version']);
            $request = $transport->requests[0];
            self::assertSame('GET', $request['method']);
            self::assertSame('https://server.example/api/cluster/info', $request['uri']);
            self::assertSame('Bearer worker-test', $request['headers']['Authorization']);
            self::assertSame('tenant-a', $request['headers']['X-Namespace']);
            self::assertSame('1.20', $request['headers']['X-Durable-Workflow-Protocol-Version']);
            self::assertArrayNotHasKey('X-Durable-Workflow-Control-Plane-Version', $request['headers']);
        }
    }

    public function testWorkerDiscoveryDoesNotAuthorizeOperatorDiagnostics(): void
    {
        $transport = new FakeTransport([[]]);
        $client = new Client('https://server.example', transport: $transport, workerToken: 'worker-test');
        $client->workerClusterInfo();

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('A control credential is required');
        try {
            $client->clusterInfo(includeDiagnostics: true);
        } finally {
            self::assertCount(1, $transport->requests);
        }
    }

    public function testDefaultWorkerRegistrationAdvertisesTheCompletePhpCapabilitySet(): void
    {
        $transport = new FakeTransport([['registered' => true]]);
        $client = new Client('https://server.example', transport: $transport);

        $client->registerWorker('worker-1', 'orders', ['orders.process'], ['orders.charge']);

        self::assertSame([
            'method' => 'POST',
            'uri' => 'https://server.example/api/worker/register',
            'headers' => [
                'Accept' => 'application/json',
                'Content-Type' => 'application/json',
                'X-Namespace' => 'default',
                'X-Durable-Workflow-Protocol-Version' => '1.20',
            ],
            'body' => [
                'worker_id' => 'worker-1',
                'task_queue' => 'orders',
                'runtime' => 'php',
                'sdk_version' => 'durable-workflow-php/source-development',
                'supported_workflow_types' => ['orders.process'],
                'supported_activity_types' => ['orders.charge'],
                'capabilities' => [
                    'query_tasks',
                    'workflow_updates',
                    'message_streams',
                    'memo_upserts',
                    'typed_search_attributes',
                    'durable_selection',
                    'task_delivery_offers',
                ],
                'capability_manifest' => [
                    'local_activities' => [
                        'supported' => false,
                        'minimum_protocol_version' => '1.18',
                        'reason' => 'not_enabled_for_this_worker_registration',
                    ],
                    'worker_sessions' => [
                        'supported' => false,
                        'minimum_protocol_version' => '1.18',
                        'reason' => 'not_enabled_for_this_worker_registration',
                    ],
                    'sticky_execution' => [
                        'supported' => false,
                        'minimum_protocol_version' => '1.18',
                        'reason' => 'not_enabled_for_this_worker_registration',
                    ],
                ],
                'max_concurrent_workflow_tasks' => 1,
                'max_concurrent_activity_tasks' => 1,
                'max_concurrent_worker_sessions' => 10,
                'process_metrics' => ['process_id' => getmypid(), 'process_uptime_seconds' => 0],
            ],
        ], $transport->requests[0]);
    }

    public function testWorkerRegistrationPreservesAnExplicitCapabilityList(): void
    {
        $transport = new FakeTransport([['registered' => true]]);
        $client = new Client('https://server.example', transport: $transport);

        $client->registerWorker(
            'worker-1',
            'orders',
            ['orders.process'],
            ['orders.charge'],
            capabilities: ['query_tasks'],
        );

        self::assertSame(['query_tasks'], $transport->requests[0]['body']['capabilities']);
    }

    public function testExplicitPreviousProtocolPreservesRegistrationAndPollHeaders(): void
    {
        $transport = new FakeTransport([['registered' => true], ['task' => null], []]);
        $client = new Client('https://server.example', transport: $transport, workerProtocolVersion: '1.19');

        $client->registerWorker('worker-1', 'orders', ['orders.process'], []);
        self::assertNull($client->pollWorkflowTask('worker-1', 'orders', 0));
        $client->deregisterWorkerRegistration('worker-1');

        foreach ($transport->requests as $request) {
            self::assertSame('1.19', $request['headers']['X-Durable-Workflow-Protocol-Version']);
            self::assertArrayNotHasKey('X-Durable-Workflow-Control-Plane-Version', $request['headers']);
        }
        self::assertNotContains('cooperative_cancellation', $transport->requests[0]['body']['capabilities']);
    }

    public function testWorkerRegistrationSendsDefinitionFingerprints(): void
    {
        $transport = new FakeTransport([['registered' => true]]);
        $client = new Client('https://server.example', transport: $transport);

        $client->registerWorker(
            'worker-1',
            'orders',
            ['orders.process'],
            [],
            workflowDefinitionFingerprints: ['orders.process' => 'sha256:source-identity'],
        );

        self::assertSame(
            ['orders.process' => 'sha256:source-identity'],
            $transport->requests[0]['body']['workflow_definition_fingerprints'],
        );
    }

    public function testTimedOutWorkerPollsRetryWithTheSameRequestId(): void
    {
        foreach (['pollWorkflowTask', 'pollActivityTask', 'pollQueryTask'] as $method) {
            $transport = new FakeTransport([
                new TransportException('poll timed out', transientConnectionFailure: true),
                ['task' => null],
            ]);
            $client = new Client('https://server.example', transport: $transport);

            self::assertNull($client->{$method}('worker-1', 'queue', 0));
            self::assertCount(2, $transport->requests);
            self::assertSame(
                $transport->requests[0]['body']['poll_request_id'],
                $transport->requests[1]['body']['poll_request_id'],
            );
        }
    }

    public function testWorkerRegistrationAcceptsTypedWorkflowCommandContracts(): void
    {
        $transport = new FakeTransport([['registered' => true]]);
        $client = new Client('https://server.example', transport: $transport);
        $contracts = [
            'orders.process' => [
                'queries' => ['status', 'summary'],
                'query_contracts' => [
                    ['name' => 'status', 'parameters' => []],
                    ['name' => 'summary', 'parameters' => []],
                ],
                'signals' => ['approved'],
                'signal_contracts' => [[
                    'name' => 'approved',
                    'parameters' => [[
                        'name' => 'actor',
                        'position' => 0,
                        'required' => true,
                        'variadic' => false,
                        'default_available' => false,
                        'default' => null,
                        'type' => 'string',
                        'allows_null' => false,
                    ]],
                ]],
                'updates' => ['approve'],
                'update_validators' => [],
                'update_contracts' => [[
                    'name' => 'approve',
                    'parameters' => [[
                        'name' => 'approved',
                        'position' => 0,
                        'required' => true,
                        'variadic' => false,
                        'default_available' => false,
                        'default' => null,
                        'type' => 'bool',
                        'allows_null' => false,
                    ]],
                ]],
            ],
        ];

        $client->registerWorker(
            'worker-1',
            'orders',
            ['orders.process'],
            ['orders.charge'],
            buildId: 'release-a',
            workflowCommandContracts: $contracts,
        );

        self::assertSame('POST', $transport->requests[0]['method']);
        self::assertSame('https://server.example/api/worker/register', $transport->requests[0]['uri']);
        self::assertSame($contracts, $transport->requests[0]['body']['workflow_command_contracts'] ?? null);
        self::assertSame(
            [],
            $transport->requests[0]['body']['workflow_command_contracts']['orders.process']['update_validators'] ?? null,
        );
        self::assertSame('release-a', $transport->requests[0]['body']['build_id'] ?? null);
    }

    public function testWorkerRegistrationRequiresTheValidationCapabilityForValidatorsBeforeTransport(): void
    {
        $transport = new FakeTransport([]);
        $client = new Client('https://server.example', transport: $transport);
        $contracts = [
            'orders.process' => [
                'queries' => ['status'],
                'query_contracts' => [],
                'signals' => [],
                'signal_contracts' => [],
                'updates' => ['approve'],
                'update_validators' => ['approve'],
                'update_contracts' => [],
            ],
        ];

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(
            'Workflow type orders.process declares update validators; advertise the update_validation_tasks capability and poll update_validation tasks.',
        );

        try {
            $client->registerWorker(
                'worker-1',
                'orders',
                ['orders.process'],
                [],
                workflowCommandContracts: $contracts,
            );
        } finally {
            self::assertSame([], $transport->requests);
        }
    }

    public function testWorkerRegistrationSendsValidatorsWithTheValidationCapability(): void
    {
        $transport = new FakeTransport([['registered' => true]]);
        $client = new Client('https://server.example', transport: $transport);
        $contracts = [
            'orders.process' => [
                'queries' => [],
                'query_contracts' => [],
                'signals' => [],
                'signal_contracts' => [],
                'updates' => ['approve'],
                'update_validators' => ['approve'],
                'update_contracts' => [['name' => 'approve', 'parameters' => []]],
            ],
        ];

        $client->registerWorker(
            'worker-1',
            'orders',
            ['orders.process'],
            [],
            ['workflow_updates', 'update_validation_tasks'],
            workflowCommandContracts: $contracts,
        );

        self::assertSame(['approve'], $transport->requests[0]['body']['workflow_command_contracts']['orders.process']['update_validators'] ?? null);
        self::assertContains('update_validation_tasks', $transport->requests[0]['body']['capabilities'] ?? []);
    }

    public function testWorkerRegistrationRejectsValidatorsForUndeclaredUpdatesBeforeTransport(): void
    {
        $transport = new FakeTransport([]);
        $client = new Client('https://server.example', transport: $transport);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Every update validator must name a declared update');

        try {
            $client->registerWorker('worker-1', 'orders', ['orders.process'], [], ['update_validation_tasks'],
                workflowCommandContracts: ['orders.process' => [
                    'queries' => [], 'query_contracts' => [], 'signals' => [], 'signal_contracts' => [],
                    'updates' => [], 'update_validators' => ['approve'], 'update_contracts' => [],
                ]]);
        } finally {
            self::assertSame([], $transport->requests);
        }
    }

    public function testWorkerRegistrationPreservesContractsWithoutUpdateValidatorDeclarations(): void
    {
        $transport = new FakeTransport([['registered' => true]]);
        $client = new Client('https://server.example', transport: $transport);
        $contracts = [
            'orders.process' => [
                'queries' => ['status'],
                'query_contracts' => [['name' => 'status', 'parameters' => []]],
                'signals' => [],
                'signal_contracts' => [],
                'updates' => ['approve'],
                'update_contracts' => [['name' => 'approve', 'parameters' => []]],
            ],
        ];

        $client->registerWorker(
            'worker-1',
            'orders',
            ['orders.process'],
            [],
            workflowCommandContracts: $contracts,
        );

        self::assertCount(1, $transport->requests);
        self::assertSame($contracts, $transport->requests[0]['body']['workflow_command_contracts'] ?? null);
    }

    public function testWorkerRegistrationRejectsMalformedUpdateValidatorsBeforeTransport(): void
    {
        $transport = new FakeTransport([]);
        $client = new Client('https://server.example', transport: $transport);
        $contracts = [
            'orders.process' => [
                'queries' => [],
                'query_contracts' => [],
                'signals' => [],
                'signal_contracts' => [],
                'updates' => [],
                'update_validators' => 'approve',
                'update_contracts' => [],
            ],
        ];

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(
            'update_validators must be a list of update names for workflow type orders.process.',
        );

        try {
            $client->registerWorker(
                'worker-1',
                'orders',
                ['orders.process'],
                [],
                workflowCommandContracts: $contracts,
            );
        } finally {
            self::assertSame([], $transport->requests);
        }
    }

    public function testTaskPollResponseMethodsPreserveTheCompleteEnvelope(): void
    {
        $workflowResponse = [
            'task' => null,
            'poll_status' => 'stale_worker_registration',
            'reason' => 'worker_heartbeat_stale',
            'protocol_version' => '1.13',
            'server_capabilities' => ['worker_heartbeats' => true],
            'worker_id' => 'worker-1',
        ];
        $activityResponse = [
            'task' => null,
            'poll_status' => 'stale_worker_registration',
            'reason' => 'worker_heartbeat_stale',
            'protocol_version' => '1.13',
            'request_metadata' => ['poll_request_replayed' => false],
        ];
        $queryResponse = [
            'task' => null,
            'poll_status' => 'stale_worker_registration',
            'reason' => 'worker_heartbeat_stale',
            'protocol_version' => '1.13',
            'server_capabilities' => ['query_tasks' => true],
        ];
        $transport = new FakeTransport([$workflowResponse, $activityResponse, $queryResponse]);
        $client = new Client('https://server.example', transport: $transport);

        self::assertSame($workflowResponse, $client->pollWorkflowTaskResponse('worker-1', 'queue', 0));
        self::assertArrayNotHasKey('history_page_size', $transport->requests[0]['body']);
        self::assertSame($activityResponse, $client->pollActivityTaskResponse('worker-1', 'queue', 0));
        self::assertSame($queryResponse, $client->pollQueryTaskResponse('worker-1', 'queue', 0));
    }

    public function testWorkflowTaskPollCanRequestBoundedHistory(): void
    {
        $transport = new FakeTransport([['task' => null, 'poll_status' => 'empty']]);
        $client = new Client('https://server.example', transport: $transport);

        $client->pollWorkflowTaskResponse('worker-1', 'queue', 0, 'poll-1', 500);

        self::assertSame(500, $transport->requests[0]['body']['history_page_size']);
        self::assertSame('poll-1', $transport->requests[0]['body']['poll_request_id']);
    }

    public function testWorkflowTaskPollRejectsInvalidHistoryPageSize(): void
    {
        $transport = new FakeTransport([]);
        $client = new Client('https://server.example', transport: $transport);

        $this->expectException(\InvalidArgumentException::class);
        $client->pollWorkflowTaskResponse('worker-1', 'queue', 0, null, 1001);
    }

    public function testTaskOnlyPollMethodsDelegateTaskAndEmptyResponses(): void
    {
        $workflowTask = ['task_id' => 'workflow-task'];
        $activityTask = ['task_id' => 'activity-task'];
        $queryTask = ['query_task_id' => 'query-task'];
        $transport = new FakeTransport([
            ['task' => $workflowTask, 'poll_status' => 'leased'],
            ['task' => $activityTask, 'poll_status' => 'leased'],
            ['task' => $queryTask, 'poll_status' => 'leased'],
            ['task' => null, 'poll_status' => 'empty'],
            ['task' => null, 'poll_status' => 'timeout'],
            ['task' => null, 'poll_status' => 'workflow_task_pending'],
        ]);
        $client = new Client('https://server.example', transport: $transport);

        self::assertSame($workflowTask, $client->pollWorkflowTask('worker-1', 'queue', 0));
        self::assertSame($activityTask, $client->pollActivityTask('worker-1', 'queue', 0));
        self::assertSame($queryTask, $client->pollQueryTask('worker-1', 'queue', 0));
        self::assertNull($client->pollWorkflowTask('worker-1', 'queue', 0));
        self::assertNull($client->pollActivityTask('worker-1', 'queue', 0));
        self::assertNull($client->pollQueryTask('worker-1', 'queue', 0));
    }

    public function testTerminalConflictPollResponseRemainsAnEnvelope(): void
    {
        $response = [
            'task' => null,
            'poll_status' => 'draining',
            'reason' => 'worker_draining',
            'worker_status' => 'draining',
            'drain_intent' => 'draining',
        ];
        $transport = new FakeTransport([
            TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR)),
        ]);
        $client = new Client('https://server.example', transport: $transport);

        self::assertSame($response, $client->pollWorkflowTaskResponse('worker-1', 'queue', 0));
    }

    public function testNonTerminalConflictPollResponseRemainsAnError(): void
    {
        $response = [
            'task' => null,
            'poll_status' => 'no_compatible_worker',
            'reason' => 'build_id_incompatible',
        ];
        $transport = new FakeTransport([
            TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR)),
        ]);
        $client = new Client('https://server.example', transport: $transport);

        $this->expectException(ServerException::class);
        $client->pollWorkflowTaskResponse('worker-1', 'queue', 0);
    }

    public function testEmptyWorkflowTaskCompletionAcknowledgesWaitingForHistory(): void
    {
        $transport = new FakeTransport([['outcome' => 'waiting_for_history']]);
        $client = new Client('https://server.example', transport: $transport);

        $response = $client->completeWorkflowTask('task/1', 'worker-1', 3, []);

        self::assertSame('waiting_for_history', $response['outcome']);
        self::assertSame('POST', $transport->requests[0]['method']);
        self::assertSame('https://server.example/api/worker/workflow-tasks/task%2F1/fail', $transport->requests[0]['uri']);
        self::assertSame([
            'lease_owner' => 'worker-1',
            'workflow_task_attempt' => 3,
            'failure' => [
                'message' => 'Workflow task waiting for scheduled history.',
                'type' => 'WorkflowTaskWaitingForHistory',
            ],
        ], $transport->requests[0]['body']);
    }

    public function testWorkflowTaskFailurePreservesNondeterminismIdentity(): void
    {
        $transport = new FakeTransport([['failed' => true]]);
        $client = new Client('https://server.example', transport: $transport);

        $client->failWorkflowTask(
            'task/1',
            'worker-1',
            3,
            'Parallel group shape changed.',
            'DurableWorkflow\\Exception\\NonDeterministicWorkflow',
            'parallel_group_shape_mismatch',
            7,
        );

        self::assertSame([
            'lease_owner' => 'worker-1',
            'workflow_task_attempt' => 3,
            'failure' => [
                'message' => 'Parallel group shape changed.',
                'type' => 'DurableWorkflow\\Exception\\NonDeterministicWorkflow',
                'reason' => 'parallel_group_shape_mismatch',
                'sequence' => 7,
            ],
        ], $transport->requests[0]['body']);
    }
}
