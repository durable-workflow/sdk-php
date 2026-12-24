<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

final class ParallelGroupRegistrationTest extends TestCase
{
    public function testAWorkerRegistersTheParallelPoliciesAndSendsThem(): void
    {
        $worker = null;
        $registration = null;
        $commands = null;
        $polls = 0;
        $descriptor = ['supported' => true, 'version' => 1, 'policies' => ['propagate', 'cancel_remaining', 'settle']];
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (
            &$worker, &$registration, &$commands, &$polls,
        ): array {
            if (str_ends_with($uri, '/worker/register')) {
                $registration = $body;
                return [
                    'registered' => true,
                    'worker_id' => 'worker-1',
                    'task_queue' => 'queue',
                    'namespace' => 'default',
                    'capabilities' => $body['capabilities'],
                    'capability_manifest' => $body['capability_manifest'],
                ];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if (++$polls > 1) {
                    $worker?->requestShutdown();

                    return ['task' => null, 'poll_status' => 'empty'];
                }

                return ['poll_status' => 'leased', 'server_time' => gmdate('Y-m-d\\TH:i:s.000000\\Z'), 'task' => [
                    'task_id' => 'task', 'workflow_task_attempt' => 1, 'workflow_id' => 'workflow', 'run_id' => 'run',
                    'workflow_type' => 'grouped', 'lease_owner' => 'worker-1', 'payload_codec' => 'avro', 'history_events' => [],
                    'lease_expires_at' => gmdate('Y-m-d\\TH:i:s.000000\\Z', time() + 30),
                ]];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/complete')) {
                $commands = $body['commands'];
                return ['completed' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/fail')) {
                self::fail('The task failed.');
            }

            return ['task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue',
            workerId: 'worker-1');
        $worker->registerWorkflow('grouped', static fn (WorkflowContext $context): array =>
            $context->all([$context->deferTimer(5)], failurePolicy: 'settle'));

        $worker->run();

        self::assertContains('parallel_group_policies', $registration['capabilities']);
        self::assertSame($descriptor, $registration['capability_manifest']['parallel_group_policies']);
        self::assertSame(['start_timer'], array_column($commands, 'type'));
        self::assertSame('settle', $commands[0]['parallel_group_policy']);
    }
}
