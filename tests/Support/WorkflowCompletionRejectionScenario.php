<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;

final class WorkflowCompletionRejectionScenario
{
    /**
     * @param  list<array<string, mixed>>  $history
     * @return array{commands: list<array<string, mixed>>, polls: int, accepted: list<string>,
     *     failures: int, failure: array<string, mixed>, rejection: array<string, mixed>, healthy_result: mixed}
     */
    public static function run(int $status = 422, array $history = []): array
    {
        $polls = $failures = 0;
        $commands = $accepted = $rejection = $failure = [];
        $worker = null;
        $healthyResult = null;
        $codec = new AvroPayloadCodec();
        $transport = new FakeTransport(handler: static function (
            string $method, string $uri, array $headers, ?array $body,
        ) use (&$worker, &$polls, &$failures, &$failure, &$commands, &$healthyResult, $codec, $status, $history): array {
            if (str_ends_with($uri, '/cluster/info')) {
                return ['implementation' => 'rust', 'version' => '3.77.0'];
            }
            if (str_ends_with($uri, '/worker/register')) {
                return ['registered' => true, 'heartbeat_interval_seconds' => 30];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if (++$polls > 2) {
                    $worker?->requestShutdown();

                    return ['task' => null, 'poll_status' => 'empty'];
                }
                $workflow = $polls === 1 ? 'broken' : 'healthy';

                return ['poll_status' => 'leased', 'task' => [
                    'task_id' => $workflow.'-task', 'workflow_task_attempt' => 1,
                    'workflow_id' => $workflow.'-workflow', 'run_id' => $workflow.'-run',
                    'workflow_type' => 'orders.'.$workflow, 'lease_owner' => 'worker-1',
                    'payload_codec' => 'avro', 'history_events' => $workflow === 'broken' ? $history : [],
                ]];
            }
            if (str_contains($uri, '/workflow-tasks/') && str_ends_with($uri, '/heartbeat')) {
                return [
                    'task_id' => basename(dirname($uri)), 'workflow_task_attempt' => 1,
                    'lease_owner' => 'worker-1', 'renewed' => true,
                ];
            }
            if (str_ends_with($uri, '/workflow-tasks/broken-task/complete')) {
                $commands[] = $body['commands'][0];
                throw new TransportException('The activity timeouts are invalid.', $status, [
                    'reason' => $status === 422 ? 'validation_failed' : 'unauthorized',
                    'errors' => ['commands.0.start_to_close_timeout' => ['Must fit within the schedule deadline.']],
                ]);
            }
            if (str_ends_with($uri, '/workflow-tasks/healthy-task/complete')) {
                $command = $body['commands'][0];
                $commands[] = $command;
                $healthyResult = $codec->decodeEnvelope($command['result']);

                return ['completed' => true];
            }
            if (str_contains($uri, '/workflow-tasks/') && str_ends_with($uri, '/fail')) {
                ++$failures;
                $failure = $body['failure'];
            }

            return ['task' => null, 'poll_status' => 'empty', 'acknowledged' => true];
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport), 'orders',
            workerId: 'worker-1', clock: static fn (): float => 0.0,
            diagnosticListener: static function (string $event, array $context) use (&$rejection): void {
                if ($event === 'worker.handler_failed') {
                    $rejection = $context;
                }
            },
            refusedTokenTimeout: 0.0);
        $worker->observeDeliveredWorkflowHistory(static function (string $phase, string $taskId) use (&$accepted): void {
            if ($phase === 'accepted') {
                $accepted[] = $taskId;
            }
        });
        $worker->registerWorkflow('orders.broken', static fn (WorkflowContext $context): mixed =>
            $context->activity('orders.charge', options: [
                'start_to_close_timeout' => 30,
                'schedule_to_close_timeout' => 15,
            ]));
        $worker->registerWorkflow('orders.healthy', static fn (WorkflowContext $context): string => 'served');
        $worker->run(0);

        return ['commands' => $commands, 'polls' => $polls, 'accepted' => $accepted, 'failures' => $failures, 'failure' => $failure,
            'rejection' => $rejection, 'healthy_result' => $healthyResult];
    }
}
