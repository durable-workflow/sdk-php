<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class StagedWorkflowRegistrationTest extends TestCase
{
    private const HEADER = 'X-Durable-Workflow-Protocol-Version';
    private const TOKEN = '1234567890abcdef1234567890abcdef';
    private const DESCRIPTOR = ['supported' => true, 'minimum_protocol_version' => '1.24'];
    private const CAPABILITIES = [
        'workflow_task_turns' => self::DESCRIPTOR,
        'staged_workflow_patches' => self::DESCRIPTOR,
    ];

    public function testAcknowledgedRegistrationUsesTrackedWorkflowRequestsAndCanReleaseAClaim(): void
    {
        $release = [
            'task_id' => 'task', 'workflow_task_attempt' => 2, 'outcome' => 'released',
            'recorded' => true, 'reason' => 'unsupported_workflow_patch',
        ];
        $transport = new FakeTransport([self::discovery(), self::registration(), [], [], [], $release, []]);
        $client = new Client('https://runtime.test', transport: $transport);

        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: ['rollout']);
        self::assertTrue($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
        self::assertSame(['rollout'], $transport->requests[1]['body']['supported_patch_ids']);
        foreach (self::CAPABILITIES as $capability => $descriptor) {
            self::assertSame($descriptor, $transport->requests[1]['body']['capability_manifest'][$capability]);
        }

        $client->pollWorkflowTaskResponse('worker', 'queue', 0);
        $client->heartbeatWorkflowTask('task', 'worker', 2);
        $client->completeWorkflowTask('task', 'worker', 2, [['type' => 'record_version_marker']]);
        self::assertSame($release, $client->releaseUnsupportedWorkflowPatch('task', 'worker', 2, self::TOKEN, 'rollout', 1));
        $client->pollWorkflowTaskResponse('other-worker', 'queue', 0);
        self::assertSame(['1.20', '1.20', '1.24', '1.20', '1.24', '1.24', '1.20'],
            array_map(static fn (array $request): string => $request['headers'][self::HEADER], $transport->requests));
        self::assertStringEndsWith('/workflow-tasks/task/fail', $transport->requests[5]['uri']);
        self::assertSame(self::TOKEN, $transport->requests[5]['body']['registration_token']);
        self::assertSame('rollout', $transport->requests[5]['body']['failure']['change_id']);
        self::assertSame(1, $transport->requests[5]['body']['failure']['recorded_version']);
    }

    public function testLegacyServerReceivesTheOrdinaryRegistrationAndPoll(): void
    {
        $transport = new FakeTransport([self::discovery([]), self::registration(), []]);
        $client = new Client('https://runtime.test', transport: $transport);

        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: ['rollout']);
        self::assertFalse($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
        $client->pollWorkflowTaskResponse('worker', 'queue', 0);

        self::assertArrayNotHasKey('supported_patch_ids', $transport->requests[1]['body']);
        self::assertArrayNotHasKey('workflow_task_turns', $transport->requests[1]['body']['capability_manifest']);
        self::assertSame('1.20', $transport->requests[2]['headers'][self::HEADER]);
    }

    public function testUnacknowledgedReplacementClearsPreviouslyNegotiatedProtocol(): void
    {
        $replacement = self::registration();
        $replacement['server_capabilities'] = ['workflow_task_turns' => self::DESCRIPTOR];
        $transport = new FakeTransport([self::discovery(), self::registration(), self::discovery(), $replacement, []]);
        $client = new Client('https://runtime.test', transport: $transport);

        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: []);
        self::assertSame([], $transport->requests[1]['body']['supported_patch_ids']);
        self::assertTrue($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
        $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: ['rollout']);
        self::assertFalse($client->stagedWorkflowPatchesNegotiated('worker', 'queue'));
        $client->pollWorkflowTaskResponse('worker', 'queue', 0);
        self::assertSame('1.20', $transport->requests[4]['headers'][self::HEADER]);
    }

    /** @return iterable<string, array{string, string, string, string}> */
    public static function managedReleaseCases(): iterable
    {
        yield 'workflow' => ['workflow', 'task_id', 'workflow_task_attempt', 'workflow-tasks/claim/fail'];
        yield 'query' => ['query', 'query_task_id', 'query_task_attempt', 'query-tasks/claim/fail'];
        yield 'update validation' => ['update_validation', 'update_validation_task_id', 'update_validation_attempt',
            'update-validation-tasks/claim/reject'];
    }

    #[DataProvider('managedReleaseCases')]
    public function testManagedWorkerReleasesAnUnknownPatchBeforeInvokingCallbacks(
        string $kind, string $idField, string $attemptField, string $releasePath,
    ): void {
        $closed = ['turn_sequence' => 1, 'history_start_sequence' => 1, 'history_end_sequence' => 2];
        $open = ['turn_sequence' => 2, 'history_start_sequence' => 2, 'history_end_sequence' => null];
        $task = [
            $idField => 'claim', $attemptField => 2, 'task_kind' => $kind, 'lease_owner' => 'worker',
            'workflow_id' => 'workflow', 'run_id' => 'run', 'workflow_type' => 'flow', 'query_name' => 'status',
            'update_name' => 'advance', 'payload_codec' => 'avro', 'last_history_sequence' => 2,
            'workflow_task_turn_inputs' => [],
            'workflow_task_turns' => $kind === 'workflow' ? [$closed, $open] : [$closed],
            'history_events' => [
                ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []],
                ['sequence' => 2, 'event_type' => 'VersionMarkerRecorded', 'payload' => [
                    'change_id' => 'unknown', 'version' => -1, 'min_supported' => -1, 'max_supported' => 1,
                    'staged_workflow_patch' => true,
                ]],
            ],
        ];
        if ($kind === 'workflow') {
            $task['workflow_task_turn'] = $open;
        }
        $registration = self::registration();
        $registration['server_capabilities']['worker_deregistration_fencing'] = [
            'schema' => 'durable-workflow.v2.worker-deregistration.v1', 'supported' => true,
            'endpoint' => '/worker/registrations/{workerId}/deregister', 'receipt_retention_seconds' => 600,
        ];
        $worker = null;
        $releases = 0;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($task, $kind, $registration, $releasePath, $idField, $attemptField, &$worker, &$releases): array {
                if (str_ends_with($uri, '/cluster/info')) {
                    return self::discovery(self::CAPABILITIES + [
                        'update_validation_tasks' => true,
                        'synchronous_update_validation' => [
                            'supported' => true, 'acceptance_boundary' => 'validator_approved',
                            'worker_capability' => 'update_validation_tasks', 'workflow_contract_field' => 'update_validators',
                            'task_poll' => ['strategy' => 'multiplexed', 'endpoint' => '/worker/workflow-tasks/poll',
                                'request_field' => 'task_kinds', 'task_kinds' => ['workflow', 'update_validation'],
                                'response_discriminator' => 'task.task_kind'],
                        ],
                    ]);
                }
                if (str_ends_with($uri, '/register')) {
                    self::assertSame(['known'], $body['supported_patch_ids'] ?? null);

                    return $registration;
                }
                if (str_ends_with($uri, '/poll')) {
                    $path = $kind === 'query' ? '/query-tasks/poll' : '/workflow-tasks/poll';
                    if (str_ends_with($uri, $path)) {
                        self::assertSame($kind === 'query' ? '1.20' : '1.24', $headers[self::HEADER]);

                        return ['task' => $task, 'poll_status' => 'leased'];
                    }

                    return ['task' => null, 'poll_status' => 'empty'];
                }
                if (str_ends_with($uri, '/workflow-tasks/claim/heartbeat')) {
                    return ['renewed' => true] + $task;
                }
                if (str_ends_with($uri, '/'.$releasePath)) {
                    ++$releases;
                    self::assertSame('1.24', $headers[self::HEADER]);
                    self::assertSame(self::TOKEN, $body['registration_token'] ?? null);
                    self::assertSame('worker', $body['lease_owner'] ?? null);
                    self::assertSame(2, $body[$attemptField] ?? null);
                    self::assertSame('unsupported_workflow_patch', $body['failure']['reason'] ?? null);
                    self::assertSame('unknown', $body['failure']['change_id'] ?? null);
                    self::assertSame(-1, $body['failure']['recorded_version'] ?? null);
                    $worker?->requestShutdown();

                    return [$idField => 'claim', $attemptField => 2, 'outcome' => 'released', 'recorded' => true,
                        'reason' => 'unsupported_workflow_patch'];
                }
                if (str_ends_with($uri, '/deregister')) {
                    return ['worker_id' => 'worker', 'registration_token' => self::TOKEN,
                        'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
                }

                throw new \RuntimeException("Unexpected request {$method} {$uri}.");
            });
        $worker = new Worker(new Client('https://runtime.test', transport: $transport), 'queue',
            workerId: 'worker', supportedPatchIds: ['known']);
        $worker->registerWorkflow('flow', static function (WorkflowContext $context): never {
            self::fail('The incompatible workflow handler ran.');
        });
        $worker->registerQuery('flow', 'status', static function (QueryContext $context): never {
            self::fail('The incompatible query handler ran.');
        });
        $worker->registerUpdate('flow', 'advance', static function (QueryContext $context): never {
            self::fail('The incompatible update handler ran.');
        });
        $worker->registerUpdateValidator('flow', 'advance', static function (QueryContext $context): never {
            self::fail('The incompatible validator ran.');
        });

        $worker->run(0);

        self::assertSame(1, $releases);
    }

    /** @return iterable<string, array{array<string, mixed>, array<string, mixed>}> */
    public static function serversWithoutStagedPatches(): iterable
    {
        yield 'capability absent' => [[], []];
        // Native with DW_WORKFLOW_TURN_ENROLLMENT off still advertises turns but not staged patches.
        yield 'staged patches not offered' => [['workflow_task_turns' => self::DESCRIPTOR], ['workflow_task_turns' => self::DESCRIPTOR]];
        yield 'registration not acknowledged' => [self::CAPABILITIES, []];
    }

    /**
     * @param array<string, mixed> $discovered
     * @param array<string, mixed> $acknowledged
     */
    #[DataProvider('serversWithoutStagedPatches')]
    public function testDeclaredPatchKeepsTheLegacyBranchWhenTheServerDoesNotNegotiateStagedPatches(
        array $discovered, array $acknowledged,
    ): void {
        $completed = self::runLegacyClaims($discovered, $acknowledged, [
            'fresh' => [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []]],
        ]);

        // The undeclared ID keeps ordinary patched() behaviour on the same worker.
        self::assertSame([
            ['type' => 'record_version_marker', 'change_id' => 'ordinary', 'version' => 1, 'min_supported' => -1, 'max_supported' => 1],
        ], array_slice($completed['fresh'], 0, -1));
        self::assertSame('complete_workflow', $completed['fresh'][1]['type']);
        self::assertSame([false, true], (new AvroPayloadCodec())->decodeEnvelope($completed['fresh'][1]['result']));
    }

    /**
     * @param array<string, mixed> $discovered
     * @param array<string, mixed> $acknowledged
     */
    #[DataProvider('serversWithoutStagedPatches')]
    public function testDecisionRecordedByAnEarlierWorkerOnTheSameServerStillReplays(
        array $discovered, array $acknowledged,
    ): void {
        // PHP SDK 3.52.0 recorded ordinary markers for declared patches on these Servers.
        $marker = static fn (int $sequence, string $change, int $version): array => [
            'sequence' => $sequence + 1, 'event_type' => 'VersionMarkerRecorded', 'payload' => [
                'sequence' => $sequence, 'change_id' => $change, 'version' => $version, 'min_supported' => -1, 'max_supported' => 1,
            ],
        ];
        $started = ['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []];
        $completed = self::runLegacyClaims($discovered, $acknowledged, [
            'recorded-new' => [$started, $marker(1, 'rollout', 1), $marker(2, 'ordinary', 1)],
            'recorded-legacy' => [$started, $marker(1, 'rollout', -1), $marker(2, 'ordinary', -1)],
        ]);

        $codec = new AvroPayloadCodec();
        foreach (['recorded-new' => [true, true], 'recorded-legacy' => [false, false]] as $task => $result) {
            self::assertSame(['complete_workflow'], array_column($completed[$task], 'type'), $task);
            self::assertSame($result, $codec->decodeEnvelope($completed[$task][0]['result']), $task);
        }
    }

    public function testDuplicatePatchNamesAreRejectedBeforeDiscovery(): void
    {
        $transport = new FakeTransport();
        $client = new Client('https://runtime.test', transport: $transport);
        $this->expectException(InvalidArgumentException::class);
        try {
            $client->registerWorker('worker', 'queue', ['flow'], [], supportedPatchIds: ['rollout', 'rollout']);
        } finally {
            self::assertSame([], $transport->requests);
        }
    }

    /**
     * Run a managed worker that declares `rollout` against a Server without staged patches.
     *
     * @param array<string, mixed> $discovered
     * @param array<string, mixed> $acknowledged
     * @param array<string, list<array<string, mixed>>> $histories
     * @return array<string, list<array<string, mixed>>>
     */
    private static function runLegacyClaims(array $discovered, array $acknowledged, array $histories): array
    {
        $registration = self::registration();
        $registration['protocol_version'] = '1.20';
        $registration['server_capabilities'] = $acknowledged + ['worker_deregistration_fencing' => [
            'schema' => 'durable-workflow.v2.worker-deregistration.v1', 'supported' => true,
            'endpoint' => '/worker/registrations/{workerId}/deregister', 'receipt_retention_seconds' => 600,
        ]];
        $completed = [];
        $worker = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($discovered, $registration, &$histories, &$completed, &$worker): array {
                if (str_ends_with($uri, '/cluster/info')) {
                    return self::discovery($discovered);
                }
                if (str_ends_with($uri, '/register')) {
                    return $registration;
                }
                if (str_ends_with($uri, '/workflow-tasks/poll')) {
                    self::assertSame('1.20', $headers[self::HEADER]);
                    $id = array_key_first($histories);
                    if ($id === null) {
                        $worker?->requestShutdown();

                        return ['task' => null, 'poll_status' => 'empty'];
                    }
                    $history = $histories[$id];
                    unset($histories[$id]);

                    return ['poll_status' => 'leased', 'task' => [
                        'task_id' => $id, 'workflow_task_attempt' => 1, 'lease_owner' => 'worker',
                        'workflow_id' => "workflow-{$id}", 'run_id' => "run-{$id}", 'workflow_type' => 'flow',
                        'payload_codec' => 'avro', 'history_events' => $history,
                    ]];
                }
                if (str_ends_with($uri, '/activity-tasks/poll') || str_ends_with($uri, '/query-tasks/poll')) {
                    return ['task' => null, 'poll_status' => 'empty'];
                }
                if (preg_match('~/workflow-tasks/([^/]+)/heartbeat$~', $uri, $match) === 1) {
                    return ['task_id' => $match[1], 'workflow_task_attempt' => 1, 'lease_owner' => 'worker', 'renewed' => true];
                }
                if (preg_match('~/workflow-tasks/([^/]+)/complete$~', $uri, $match) === 1) {
                    $completed[$match[1]] = $body['commands'] ?? [];

                    return ['completed' => true];
                }
                if (str_ends_with($uri, '/deregister')) {
                    return ['worker_id' => 'worker', 'registration_token' => self::TOKEN,
                        'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
                }

                throw new \RuntimeException("Unexpected request {$method} {$uri}.");
            });
        $worker = new Worker(new Client('https://runtime.test', transport: $transport), 'queue',
            workerId: 'worker', supportedPatchIds: ['rollout']);
        $worker->registerWorkflow('flow', static fn (WorkflowContext $context): array => [
            $context->patched('rollout'), $context->patched('ordinary'),
        ]);

        $worker->run(0);

        return $completed;
    }

    /** @param array<string, mixed> $capabilities
     * @return array<string, mixed>
     */
    private static function discovery(array $capabilities = self::CAPABILITIES): array
    {
        return ['worker_protocol' => ['version' => '1.20', 'server_capabilities' => $capabilities]];
    }

    /** @return array<string, mixed> */
    private static function registration(): array
    {
        return [
            'registered' => true, 'worker_id' => 'worker', 'namespace' => 'default', 'task_queue' => 'queue',
            'registration_token' => self::TOKEN, 'protocol_version' => '1.24', 'server_capabilities' => self::CAPABILITIES,
        ];
    }
}
