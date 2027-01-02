<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Transport\BoundedTransport;

/** A scripted Server with one workflow task, whose run has a cancellation request. */
final class CooperativeWorkerTransport implements BoundedTransport
{
    public string $workflowType = 'cancel';
    public string $leaseOwner = 'worker-1';
    public string $taskId = 'task-1';
    public int $workflowTaskAttempt = 3;
    public bool $stopAuxiliaryPolls = true;
    public array $history;
    public array $observation;
    public array $completions = [];
    public array $deliveries = [];
    public array $failures = [];
    public array $historyRequests = [];
    public array $requests = [];
    public int $heartbeatCount = 0;
    public ?string $serverTime = '2026-10-01T00:00:00Z';
    public bool $renewed = true;
    public mixed $serverVersion = '1.20';
    public mixed $serverCapability = true;
    public bool $requestVisible = true;
    public bool $paginate = false;
    public string $deliveryReply = 'accepted';
    public int $pendingDeliveries = 0;
    public ?string $refreshFault = null;
    public ?\Closure $onHeartbeat = null;
    public ?\Closure $onDelivery = null;
    public ?\Closure $onComplete = null;

    public function supportsBoundedRequests(): bool
    {
        return true;
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        return $this->send($method, $uri, $headers, $body);
    }

    public function __construct()
    {
        $this->observation = ['request_id' => 'request-1', 'requested_at' => '2026-10-01T00:00:00Z',
            'cleanup_deadline_at' => '2026-10-01T00:01:00Z', 'history_refresh_page_token' => 'opaque-start'];
        $this->history = [
            ['event_type' => 'WorkflowStarted', 'payload' => []],
            ['event_type' => 'CooperativeCancellationRequested', 'recorded_at' => $this->observation['requested_at'],
                'payload' => ['workflow_run_id' => 'run-1', 'workflow_command_id' => 'request-1',
                    'cleanup_deadline_at' => $this->observation['cleanup_deadline_at']]],
        ];
    }

    /** @return array<string, mixed> */
    public static function cancellationContext(?string $cause): array
    {
        return ['schema' => 'durable-workflow.cancellation-context/v1', 'request_id' => 'request-1',
            'root_request_id' => 'request-1', 'root_workflow_instance_id' => 'workflow-1', 'root_workflow_run_id' => 'run-1',
            'parent_request_id' => null, 'reason' => 'Workflow work deadline passed; timeout cleanup requested.',
            'requester' => ['type' => 'system', 'id' => 'timeout_cleanup'], 'source' => 'system',
            'requested_at' => '2026-10-01T00:00:00.000000Z', 'cleanup_deadline_at' => '2026-10-01T00:01:00.000000Z',
            'lineage' => [['request_id' => 'request-1', 'workflow_instance_id' => 'workflow-1', 'workflow_run_id' => 'run-1']],
            ...($cause === null ? [] : ['cause' => $cause])];
    }

    /** Record the engine's cancellation context, with an optional cause, on the canonical request. */
    public function useCancellationContext(?string $cause): void
    {
        $this->history[1]['payload']['cancellation'] = self::cancellationContext($cause);
    }

    public function makeRequestVisible(): void
    {
        $this->requestVisible = true;
        $this->history[] = (new self())->history[1];
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): array
    {
        $this->requests[] = compact('method', 'uri', 'headers', 'body');
        if (str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.85.0', 'worker_protocol' => ['version' => $this->serverVersion,
                'server_capabilities' => ['cooperative_cancellation' => $this->serverCapability]]];
        }
        if (str_ends_with($uri, '/worker/register')) {
            return Registration::accepted();
        }
        if (str_ends_with($uri, '/deregister')) {
            return Registration::ended($uri);
        }
        if (str_ends_with($uri, '/workflow-tasks/poll')) {
            return ['task' => ['task_id' => $this->taskId, 'workflow_task_attempt' => $this->workflowTaskAttempt, 'lease_owner' => $this->leaseOwner,
                'workflow_id' => 'workflow-1', 'run_id' => 'run-1', 'workflow_type' => $this->workflowType, 'payload_codec' => 'avro',
                'history_events' => [$this->history[0]],
                ...($this->requestVisible ? ['cancellation_request' => $this->observation] : [])], 'poll_status' => 'leased', 'server_time' => $this->serverTime];
        }
        if (str_ends_with($uri, '/poll')) {
            return $this->stopAuxiliaryPolls
                ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                : ['task' => null, 'poll_status' => 'empty'];
        }
        if (str_ends_with($uri, '/heartbeat')) {
            ++$this->heartbeatCount;
            if ($this->onHeartbeat !== null) { ($this->onHeartbeat)($this); }
            return ['task_id' => $this->taskId, 'lease_owner' => $this->leaseOwner, 'workflow_task_attempt' => $this->workflowTaskAttempt, 'renewed' => $this->renewed,
                ...($this->requestVisible ? ['cancellation_request' => $this->observation] : [])];
        }
        if (str_ends_with($uri, '/history')) {
            $this->historyRequests[] = $body;
            $events = $this->history;
            $next = null;
            if ($this->refreshFault === 'missing request') { $events = [$events[0]]; }
            if ($this->refreshFault === 'missing start') { $events = array_slice($events, 1); }
            if ($this->refreshFault === 'malformed page') { $events = 'invalid'; }
            if ($this->refreshFault === 'malformed event') { $events = ['invalid']; }
            if ($this->refreshFault === 'malformed token') { $next = []; }
            if ($this->refreshFault === 'repeated token') { $next = 'opaque-start'; }
            if ($this->paginate) {
                $events = $body['next_history_page_token'] === 'opaque-start' ? [$this->history[0]] : array_slice($this->history, 1);
                $next = $body['next_history_page_token'] === 'opaque-start' ? 'opaque-next' : null;
            }
            return ['history_events' => $events, 'next_history_page_token' => $next];
        }
        if (str_ends_with($uri, '/deliver-cancellation')) {
            $this->deliveries[] = $body;
            if ($this->onDelivery !== null) { ($this->onDelivery)($this); }
            if ($this->pendingDeliveries > 0) {
                --$this->pendingDeliveries;
                return ['delivered' => false, 'task_id' => $this->taskId, 'reason' => 'cancellation_waiting_for_child', 'claim_released' => true];
            }
            if (!in_array($this->deliveryReply, ['not committed', 'lost uncommitted acknowledgment'], true)) {
                $this->history[] = ['event_type' => 'CooperativeCancellationDelivered', 'payload' => [
                    'workflow_run_id' => 'run-1', 'workflow_command_id' => $body['request_id'], 'sequence' => $body['sequence'],
                    'call_kind' => $body['call_kind'], 'sequence_span' => $body['sequence_span'],
                    ...array_intersect_key($body, array_flip(['operation_sequence', 'operation_sequence_span'])),
                ]];
            }
            if (in_array($this->deliveryReply, ['lost acknowledgment', 'lost uncommitted acknowledgment'], true)) {
                throw new TransportException('Delivery acknowledgment lost.');
            }
            return ['delivered' => true, 'task_id' => $this->taskId, ...array_diff_key($body, array_flip(['lease_owner', 'workflow_task_attempt'])),
                'operation_sequence' => $body['operation_sequence'] ?? null,
                'operation_sequence_span' => $body['operation_sequence_span'] ?? 1,
                ...($this->deliveryReply === 'malformed acknowledgment' ? ['call_kind' => 'invalid'] : [])];
        }
        if (str_ends_with($uri, '/complete')) {
            $this->completions[] = $body;
            if ($this->onComplete !== null) { ($this->onComplete)($this); }
            return ['completed' => true];
        }
        if (str_ends_with($uri, '/fail')) { $this->failures[] = $body; return ['failed' => true]; }
        throw new \RuntimeException('Unexpected request '.$method.' '.$uri);
    }
}
