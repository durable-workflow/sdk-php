<?php

declare(strict_types=1);

require $argv[1];

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;

$url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
$queue = getenv('DURABLE_WORKFLOW_TASK_QUEUE');
$worker = Worker::create(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN')), $queue)
    ->registerActivity('typed-failure.php-activity', static function (ActivityContext $context): never {
        throw ActivityFailure::nonRetryable('ledger.period_closed', 'closed from PHP', ['period' => '2026-10']);
    })
    ->registerWorkflow('typed-failure.php-workflow', static function (WorkflowContext $context): array {
        try {
            $context->activity('typed-failure.rust-activity', [], [
                'retry_policy' => [
                    'max_attempts' => 3,
                    'backoff_seconds' => [0],
                    'non_retryable_error_types' => ['ledger.period_closed'],
                ],
            ]);
        } catch (ActivityFailed $failure) {
            return ['type' => $failure->failureType, 'non_retryable' => $failure->nonRetryable];
        }
        throw new RuntimeException('expected a Rust activity failure');
    });

$pid = pcntl_fork();
if ($pid === -1) {
    throw new RuntimeException('could not start the PHP worker');
}
if ($pid === 0) {
    $worker->run(1);
    exit(0);
}
try {
    $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN'));
    foreach (['php', 'rust'] as $language) {
        $id = 'typed-failure-'.$language.'-'.bin2hex(random_bytes(8));
        $handle = $client->startWorkflow('typed-failure.'.$language.'-workflow', $id, $queue);
        $result = $handle->result(30, 0.2);
        if (($result['type'] ?? null) !== 'ledger.period_closed' || ($result['non_retryable'] ?? null) !== true) {
            throw new RuntimeException($language.' observed the wrong failure: '.json_encode($result, JSON_THROW_ON_ERROR));
        }
        $history = $client->workflowHistory($id, $handle->selectedRunId, 100);
        $failures = array_values(array_filter($history['events'] ?? $history['history_events'] ?? [],
            static fn (array $event): bool => ($event['event_type'] ?? null) === 'ActivityFailed'));
        $attempt = $failures[0]['payload']['attempt_number'] ?? null;
        if (count($failures) !== 1 || $attempt !== 1) {
            throw new RuntimeException($language.' did not observe exactly one activity attempt');
        }
        echo json_encode(['caller' => $language, 'type' => $result['type'], 'non_retryable' => true, 'attempts' => $attempt],
            JSON_THROW_ON_ERROR), PHP_EOL;
    }
} finally {
    posix_kill($pid, SIGTERM);
    pcntl_waitpid($pid, $status);
}
