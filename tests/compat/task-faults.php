<?php

declare(strict_types=1);

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Query;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;

final class TaskFaultHealthyWorkflow
{
    #[Workflow('faults.healthy')]
    public function run(WorkflowContext $context): string
    {
        return 'served';
    }
}

final class TaskFaultRefusedWorkflow
{
    #[Workflow('faults.refused')]
    public function run(WorkflowContext $context): mixed
    {
        return $context->activity('faults.activity');
    }

    #[Query('state')]
    public function state(QueryContext $context): string
    {
        throw new ServerException('Workflow not found.', 404, 'instance_not_found');
    }
}

final class TaskFaultActivities
{
    #[Activity('faults.activity')]
    public function activity(ActivityContext $context): string
    {
        throw new ServerException('Invalid or missing authentication token.', 401, 'unauthorized');
    }
}

/** A Server that leases the faulty tasks first and the healthy workflow last. */
final class TaskFaultTransport implements Transport
{
    /** @var list<string> */
    public array $settled = [];
    /** @var array<string, list<array<string, mixed>>> */
    private array $tasks;

    public function __construct()
    {
        $input = (new AvroPayloadCodec())->envelope([]);
        $workflow = static fn (string $name): array => ['task_id' => $name, 'workflow_task_attempt' => 1, 'workflow_id' => $name,
            'run_id' => $name.'-run', 'workflow_type' => 'faults.'.$name, 'payload_codec' => 'avro', 'history_events' => []];
        $this->tasks = [
            'workflow' => [$workflow('refused'), $workflow('healthy')],
            'activity' => [['task_id' => 'activity', 'activity_attempt_id' => 'attempt', 'workflow_id' => 'refused', 'run_id' => 'refused-run',
                'activity_type' => 'faults.activity', 'attempt_number' => 1, 'payload_codec' => 'avro', 'arguments' => $input]],
            'query' => [['query_task_id' => 'query', 'query_task_attempt' => 1, 'workflow_id' => 'refused', 'run_id' => 'refused-run',
                'workflow_type' => 'faults.refused', 'query_name' => 'state', 'payload_codec' => 'avro', 'query_arguments' => $input, 'history_events' => []]],
        ];
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): array
    {
        if (str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.83.0'];
        }
        if (preg_match('~/(workflow|activity|query)-tasks/poll\z~', $uri, $match) === 1) {
            $task = array_shift($this->tasks[$match[1]]);
            if ($task === null && $match[1] === 'workflow') {
                return ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }

            if ($task !== null && $match[1] === 'query') {
                // The Server says with each query who has it and for how long.
                $time = static fn (int $offset): string => gmdate('Y-m-d\TH:i:s.000000\Z', time() + $offset);
                $task += ['task_queue' => $body['task_queue'] ?? null, 'server_time' => $time(0), 'query_admitted_at' => $time(0),
                    'query_deadline_at' => $time(30), 'lease_expires_at' => $time(30)];
            }

            return ['task' => $task === null ? null : $task + ['lease_owner' => $body['worker_id'] ?? null],
                'poll_status' => $task === null ? 'empty' : 'leased'];
        }
        if (preg_match('~-tasks/([^/]+)/(complete|fail)\z~', $uri, $match) === 1) {
            $this->settled[] = $match[1].' '.$match[2];
            if ($match[1] === 'refused' && $match[2] === 'complete') {
                $refusal = ['message' => 'The queue is too long.', 'reason' => 'validation_failed'];
                throw TransportException::fromResponse(422, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
            }
        }
        if (preg_match('~/workflow-tasks/([^/]+)/heartbeat\z~', $uri, $match) === 1) {
            return ['task_id' => $match[1], 'workflow_task_attempt' => 1, 'lease_owner' => $body['lease_owner'] ?? null, 'renewed' => true];
        }

        return ['registered' => true, 'registration_token' => str_repeat('a', 32)];
    }
}

/**
 * One faulty task never stops a framework worker (.github#881).
 *
 * @param Closure(TaskFaultTransport): void $run Run a worker with the three handler classes above until the transport stops it.
 */
function verifyTaskFaultsAreContained(string $framework, Closure $run): void
{
    // This probe also runs against published SDKs that predate the behavior.
    if (!class_exists(\DurableWorkflow\Worker\TaskFaults::class)) {
        return;
    }
    $transport = new TaskFaultTransport();
    $run($transport);
    $expected = ['refused complete', 'refused fail', 'activity fail', 'query fail', 'healthy complete'];
    if ($transport->settled !== $expected) {
        throw new RuntimeException("A faulty task stopped the {$framework} worker: ".implode(', ', $transport->settled));
    }
}
