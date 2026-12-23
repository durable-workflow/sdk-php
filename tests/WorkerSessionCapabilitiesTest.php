<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** sdk-php#755: a worker declares what it offers worker sessions, and its session limit. */
final class WorkerSessionCapabilitiesTest extends TestCase
{
    public function testSessionCapabilitiesFollowTheProtocolCapabilitiesOnce(): void
    {
        $body = self::registration(new Worker(
            self::client($transport),
            'documents',
            workerId: 'worker-1',
            sessionCapabilities: ['gpu:nvidia-l4', 'fs:documents', 'gpu:nvidia-l4'],
            maxConcurrentWorkerSessions: 3,
        ), $transport);

        self::assertSame(['gpu:nvidia-l4', 'fs:documents'], array_slice($body['capabilities'], -2));
        self::assertCount(1, array_keys($body['capabilities'], 'gpu:nvidia-l4', true));
        self::assertContains('worker_sessions', $body['capabilities']);
        self::assertSame(3, $body['max_concurrent_worker_sessions']);
        self::assertArrayNotHasKey('gpu:nvidia-l4', $body['capability_manifest']);
    }

    public function testCreateTakesTheSameOptions(): void
    {
        $body = self::registration(Worker::create(
            self::client($transport),
            'documents',
            sessionCapabilities: ['fs:documents'],
            maxConcurrentWorkerSessions: 2,
        ), $transport);

        self::assertSame('fs:documents', $body['capabilities'][array_key_last($body['capabilities'])]);
        self::assertSame(2, $body['max_concurrent_worker_sessions']);
    }

    public function testAWorkerWithoutThemSendsNativesDefaultLimit(): void
    {
        $body = self::registration(new Worker(self::client($transport), 'documents', workerId: 'worker-1'), $transport);

        self::assertSame(10, $body['max_concurrent_worker_sessions']);
        self::assertSame('nexus_cooperative_cancellation', $body['capabilities'][array_key_last($body['capabilities'])]);
    }

    /** Every protocol capability a fully enabled worker declares is refused as a session capability. */
    public function testNoDeclaredProtocolCapabilityIsAcceptedAsASessionCapability(): void
    {
        $declared = self::registration(new Worker(self::client($transport), 'documents', workerId: 'worker-1'), $transport);
        $names = [...$declared['capabilities'], ...array_keys($declared['capability_manifest']),
            'cooperative_cancellation', 'nexus_cooperative_cancellation', 'timeout_cleanup', 'prepared_local_activities',
            'prepared_local_activity_groups', 'prepared_local_activity_cancellation_policies', 'update_validation_tasks',
            'protected_query_tasks_v1', 'protected_update_tasks_v1', 'protected_signal_validation_v1',
            'activity_failure_cause_chain_reader', 'activity_delivery_release_v1', 'workflow_task_turns',
            'staged_workflow_patches', 'sdk_behavior_flags_reader', 'avro_json_workflow_task_responses_v2',
            'avro_json_activity_arguments_v2', 'cancellation_scopes', 'parallel_group_policies'];

        foreach (array_unique($names) as $name) {
            try {
                new Worker(self::client(), 'documents', sessionCapabilities: [$name]);
                self::fail("{$name} was accepted as a session capability.");
            } catch (\InvalidArgumentException $refused) {
                self::assertStringContainsString("[{$name}] is a protocol capability", $refused->getMessage());
            }
        }
    }

    /** @return array<string, array{mixed}> */
    public static function invalidCapabilities(): array
    {
        return [
            'empty' => [''],
            'leading space' => [' gpu'],
            'trailing newline' => ["gpu\n"],
            'too long' => [str_repeat('g', 256)],
            'invalid UTF-8' => ["gpu\xC3"],
            'not a string' => [7],
        ];
    }

    #[DataProvider('invalidCapabilities')]
    public function testMalformedCapabilitiesAreRefusedBeforeRegistration(mixed $capability): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('1 to 255 bytes of UTF-8');

        new Worker(self::client(), 'documents', sessionCapabilities: [$capability]);
    }

    public function testTheLongestCapabilityIsAccepted(): void
    {
        $capability = str_repeat('é', 127).'g';
        $body = self::registration(new Worker(self::client($transport), 'documents', workerId: 'worker-1',
            sessionCapabilities: [$capability]), $transport);

        self::assertSame(255, strlen($capability));
        self::assertContains($capability, $body['capabilities']);
    }

    public function testASessionLimitBelowOneIsRefused(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('worker session limit must be at least 1');

        new Worker(self::client(), 'documents', maxConcurrentWorkerSessions: 0);
    }

    public function testFrameworkConfigurationCarriesBothSettings(): void
    {
        $configuration = ServiceConfiguration::fromArray([
            'endpoint' => 'https://server.example',
            'task_queue' => 'documents',
            'worker' => [
                'session_capabilities' => ['gpu:nvidia-l4', 'fs:documents'],
                'max_concurrent_worker_sessions' => 4,
            ],
        ]);

        self::assertSame(['gpu:nvidia-l4', 'fs:documents'], $configuration->sessionCapabilities);
        self::assertSame(4, $configuration->maxConcurrentWorkerSessions);
        $defaults = ServiceConfiguration::fromArray(['endpoint' => 'https://server.example', 'task_queue' => 'documents']);
        self::assertSame([], $defaults->sessionCapabilities);
        self::assertNull($defaults->maxConcurrentWorkerSessions);
    }

    /** @return array<string, array{array<string, mixed>, string}> */
    public static function invalidConfiguration(): array
    {
        return [
            'map' => [['session_capabilities' => ['gpu' => 'l4']], 'worker.session_capabilities must be a list of strings'],
            'number' => [['session_capabilities' => [7]], 'worker.session_capabilities must be a list of strings'],
            'string' => [['session_capabilities' => 'gpu'], 'worker.session_capabilities must be a list of strings'],
            'zero limit' => [['max_concurrent_worker_sessions' => 0], 'worker.max_concurrent_worker_sessions must be a positive integer'],
            'text limit' => [['max_concurrent_worker_sessions' => '4'], 'worker.max_concurrent_worker_sessions must be a positive integer'],
        ];
    }

    /** @param array<string, mixed> $worker */
    #[DataProvider('invalidConfiguration')]
    public function testFrameworkConfigurationRefusesMalformedSettings(array $worker, string $message): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage($message);

        ServiceConfiguration::fromArray(['endpoint' => 'https://server.example', 'task_queue' => 'documents', 'worker' => $worker]);
    }

    private static function client(?FakeTransport &$transport = null): Client
    {
        $transport = FakeTransport::forWorker([
            ['registered' => true],
            ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'],
        ]);

        return new Client('https://server.example', transport: $transport);
    }

    /** @return array<string, mixed> */
    private static function registration(Worker $worker, ?FakeTransport $transport): array
    {
        $worker->run(0);
        self::assertNotNull($transport);
        $request = $transport->requests[0];
        self::assertSame('https://server.example/api/worker/register', $request['uri']);

        return $request['body'];
    }
}
