<?php

/**
 * PHP roles for the cross-SDK portable activity failure cause runs (Server #1477).
 *
 *   php adapter.php worker {activity,workflow} QUEUE
 *   php adapter.php run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
 *   php adapter.php export WORKFLOW_ID RUN_ID OUT_FILE
 *   php adapter.php replay ENVELOPE_FILE
 *
 * Set DW_REPLAY_ENDPOINT and DW_REPLAY_TOKEN_FILE for the Server. Set
 * DW_PHP_AUTOLOAD to use another Composer installation than this checkout's,
 * and DW_REPLAY_SIGNING_KEY to verify a signed export. The activity raises
 * the shared two-cause fixture under ledger.limit_exceeded with Avro long 7:
 * retryable on attempt 1, non-retryable afterwards. Workers stop on SIGTERM.
 */

declare(strict_types=1);

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Exception\FailureCause;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;

const WORKFLOW = 'conformance.failure.causes.workflow';
const ACTIVITY = 'conformance.failure.causes.activity';

require_once getenv('DW_PHP_AUTOLOAD') ?: dirname(__DIR__, 3).'/vendor/autoload.php';

$workflow = static function (WorkflowContext $context, array $request): array {
    try {
        $context->activity(ACTIVITY, [\DurableWorkflow\Codec\AvroMapValue::fromPairs([])], [
            'queue' => $request['activity_queue'],
            'start_to_close_timeout' => 10,
            'retry_policy' => ['max_attempts' => 3, 'backoff_seconds' => [0],
                'non_retryable_error_types' => ['ledger.storage_busy']],
        ]);
    } catch (ActivityFailed $failure) {
        return [
            'exception_type' => $failure->failureType,
            'message' => $failure->getMessage(),
            'non_retryable' => $failure->nonRetryable,
            'details_value' => (new AvroPayloadCodec())->decodeEnvelope($failure->failure['exception']['details'] ?? null),
            'causes' => array_map(static fn (ActivityFailureCause $cause): array => [
                'type' => $cause->failureType, 'message' => $cause->message,
            ], $failure->causes()),
        ];
    }
    throw new RuntimeException('The conformance activity unexpectedly succeeded.');
};

$command = $argv[1] ?? '';
if ($command === 'replay') {
    $result = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory($workflow,
        (string) file_get_contents($argv[2]), 'replay', getenv('DW_REPLAY_SIGNING_KEY') ?: null);
    $complete = array_values(array_filter($result->commands,
        static fn (array $command): bool => ($command['type'] ?? null) === 'complete_workflow'));
    if (count($complete) !== 1) {
        throw new RuntimeException('Replay did not complete the workflow.');
    }
    echo json_encode(['observed' => (new AvroPayloadCodec())->decodeEnvelope($complete[0]['result'])],
        JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES), PHP_EOL;
    exit(0);
}

$client = new Client((string) getenv('DW_REPLAY_ENDPOINT'),
    token: trim((string) file_get_contents((string) getenv('DW_REPLAY_TOKEN_FILE'))));

if ($command === 'worker') {
    $worker = Worker::create($client, $argv[3], diagnosticListener: static function (string $event, array $context): void {
        if (in_array($event, ['worker.activity_failure_causes_refused', 'worker.claim_aborted', 'worker.handler_failed'], true)) {
            unset($context['exception']);
            fwrite(STDERR, json_encode(['event' => $event] + $context, JSON_UNESCAPED_SLASHES).PHP_EOL);
        }
    });
    if ($argv[2] === 'activity') {
        $worker->registerActivity(ACTIVITY, static function (ActivityContext $context, mixed ...$arguments): never {
            throw new ActivityFailure('ledger.limit_exceeded', 'The ledger limit was exceeded', 7,
                nonRetryable: $context->attemptNumber > 1,
                previous: new FailureCause('ledger.storage_busy', 'Storage busy at "café/账本".',
                    new FailureCause('ledger.connection_reset', "Connection reset at worker\\pool.\nRetry later.")));
        });
    } elseif ($argv[2] === 'workflow') {
        $worker->registerWorkflow(WORKFLOW, $workflow);
    } else {
        throw new InvalidArgumentException('unknown worker role');
    }
    if (function_exists('pcntl_async_signals')) {
        pcntl_async_signals(true);
    }
    $worker->run(1);
} elseif ($command === 'run') {
    [, , $workflowQueue, $activityQueue, $workflowId] = $argv;
    $handle = $client->startWorkflow(WORKFLOW, $workflowId, $workflowQueue, [['activity_queue' => $activityQueue]]);
    $observed = $handle->resultOfSelectedRun(60, 0.2);
    echo json_encode([
        'workflow_id' => $handle->workflowId,
        'run_id' => $handle->selectedRunId,
        'observed' => $observed,
    ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES), PHP_EOL;
} elseif ($command === 'export') {
    [, , $workflowId, $runId, $out] = $argv;
    file_put_contents($out, $client->exportPortableWorkflowHistory($workflowId, $runId, getenv('DW_REPLAY_SIGNING_KEY') ?: null));
    echo json_encode(['ok' => true]), PHP_EOL;
} else {
    throw new InvalidArgumentException('unknown adapter command');
}
