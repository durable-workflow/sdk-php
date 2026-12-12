<?php

declare(strict_types=1);

// Live check for a declared staged patch on a Server with or without staged
// patch support (#671). Each subcommand runs in its own process, so an older
// SDK installation can record a run and this one can resume it.
//
//   worker  <autoload> <url> <token> <queue> <declared-ids-json>
//   start   <autoload> <url> <token> <queue> <workflow-id> <sleep-seconds>
//   inspect <autoload> <url> <token> <workflow-id> [--wait]
//
// The workflow calls patched('rollout'), sleeps, and calls it again, so a
// worker can be replaced while the run waits on its timer. inspect prints the
// run status, every version marker and, with --wait, the result.

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;

[$script, $command, $autoload, $url, $token] = $argv;
require_once $autoload;

const WORKFLOW_TYPE = 'qualification.staged-patch-fallback';
const CHANGE_ID = 'rollout';

$client = new Client($url, token: $token);

if ($command === 'worker') {
    [$queue, $declared] = array_slice($argv, 5);
    $ids = json_decode($declared, true, flags: JSON_THROW_ON_ERROR);
    $worker = new Worker($client, $queue, workerId: $queue.'-'.getmypid(), supportedPatchIds: $ids,
        diagnosticListener: static function (string $event, array $context = []): void {
            fwrite(STDERR, json_encode(['event' => $event] + $context, JSON_PARTIAL_OUTPUT_ON_ERROR)."\n");
        });
    $worker->registerWorkflow(WORKFLOW_TYPE, static function (WorkflowContext $context, int $sleep): array {
        $first = $context->patched(CHANGE_ID);
        $context->sleep($sleep);

        return ['first' => $first, 'second' => $context->patched(CHANGE_ID)];
    });
    $worker->run(1);
    exit(0);
}

if ($command === 'start') {
    [$queue, $workflowId, $sleep] = array_slice($argv, 5);
    $handle = $client->startWorkflow(WORKFLOW_TYPE, $workflowId, $queue, [(int) $sleep]);
    echo json_encode(['workflow_id' => $handle->workflowId, 'run_id' => $handle->selectedRunId], JSON_THROW_ON_ERROR)."\n";
    exit(0);
}

if ($command === 'inspect') {
    $workflowId = $argv[5];
    $execution = $client->describeWorkflow($workflowId);
    $runId = $execution->runId;
    $events = [];
    $page = null;
    do {
        $read = $client->workflowHistory($workflowId, $runId, 100, $page);
        array_push($events, ...($read['events'] ?? $read['history_events'] ?? []));
        $page = $read['next_page_token'] ?? null;
    } while (is_string($page) && $page !== '');
    $markers = [];
    foreach ($events as $event) {
        if (($event['event_type'] ?? null) === 'VersionMarkerRecorded') {
            $payload = $event['payload'] ?? [];
            $markers[] = ['change_id' => $payload['change_id'] ?? null, 'version' => $payload['version'] ?? null,
                'staged' => ($payload['staged_workflow_patch'] ?? false) === true];
        }
    }
    $report = ['workflow_id' => $workflowId, 'run_id' => $runId, 'status' => $execution->status, 'markers' => $markers,
        'event_types' => array_column($events, 'event_type')];
    if (in_array('--wait', $argv, true)) {
        $report['result'] = $client->workflowResult($workflowId, $runId, 60.0, 0.5, true);
    }
    echo json_encode($report, JSON_THROW_ON_ERROR)."\n";
    exit(0);
}

fwrite(STDERR, "Unknown command {$command}.\n");
exit(2);
