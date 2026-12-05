<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use InvalidArgumentException;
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
