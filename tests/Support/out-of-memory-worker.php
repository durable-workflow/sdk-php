<?php

declare(strict_types=1);

// A worker whose task needs more memory than PHP may use, so that PHP ends this process.
// The argument says what needs it: a text in a "workflow" or an "activity", or "many" small objects in a workflow.

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;

require dirname(__DIR__, 2).'/vendor/autoload.php';

$case = $argv[1];
$offered = false;
$fill = static function () use ($case): string {
    if ($case !== 'many') {
        return str_repeat('x', 200 * 1024 * 1024);
    }
    for ($pieces = [];;) {
        $pieces[] = new stdClass();
    }
};
$transport = new FakeTransport(handler: static function (string $method, string $uri) use ($case, &$offered): array {
    $capabilities = [DurableWorkflow\Worker\ActivityDelivery::CAPABILITY => ['supported' => true, 'version' => 1, 'receipt_retention_seconds' => 600]];
    if (str_ends_with($uri, '/cluster/info')) {
        return ['version' => '3.77.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $capabilities]];
    }
    if (str_ends_with($uri, '/register')) {
        return ['registered' => true, 'worker_id' => 'worker-1', 'namespace' => 'default', 'task_queue' => 'orders',
            'registration_token' => str_repeat('0123456789abcdef', 2), 'server_capabilities' => $capabilities];
    }
    if (str_ends_with($uri, '/workflow-tasks/task-1/heartbeat')) {
        return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
    }
    $kind = $case === 'activity' ? 'activity' : 'workflow';
    if (!str_ends_with($uri, "/{$kind}-tasks/poll") || $offered) {
        return ['task' => null, 'poll_status' => 'empty', 'server_time' => gmdate('Y-m-d\TH:i:s\Z'), 'ok' => true];
    }
    $offered = true;
    $task = ['task_id' => 'task-1', 'workflow_id' => 'order-1042', 'run_id' => 'run-1', 'lease_owner' => 'worker-1', 'payload_codec' => 'avro',
        'lease_expires_at' => gmdate('Y-m-d\TH:i:s\Z', time() + 60), 'arguments' => null];

    return ['poll_status' => 'leased', 'server_time' => gmdate('Y-m-d\TH:i:s\Z'), 'task' => $task + ($kind === 'activity'
        ? ['activity_type' => 'big', 'activity_attempt_id' => 'attempt-1', 'attempt_number' => 1]
        : ['workflow_type' => 'big', 'workflow_task_attempt' => 1, 'history_events' => [], 'total_history_events' => 0])];
});
$worker = new Worker(new Client('https://server.example', transport: $transport), 'orders', workerId: 'worker-1');
$worker->registerWorkflow('big', static fn (WorkflowContext $context): string => $fill());
$worker->registerActivity('big', static fn (ActivityContext $context): string => $fill());
$worker->run(0);
