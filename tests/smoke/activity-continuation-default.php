<?php

declare(strict_types=1);

/*
 * Server #1435: which activity completion path a managed Worker takes against a real native
 * Server, for each value of enableActivityContinuation, and whether the recorded histories
 * replay. The script uses only APIs that released SDKs share, so one file drives the source
 * checkout and an installed published SDK alike.
 *
 *   php tests/smoke/activity-continuation-default.php <vendor/autoload.php> start|work|replay <state.json>
 *
 * start   starts WORKFLOWS five-step runs, records them in the state file, then works them.
 * work    runs a Worker until every recorded run closes, or until it has executed
 *         STOP_AFTER_ACTIVITIES activities. Then it shuts down and deregisters, leaving the
 *         remaining runs in flight for the next Worker.
 * replay  replays every recorded run's history with this SDK's Replayer. Each prefix that ends
 *         in an ActivityCompleted must produce the command the Server recorded next.
 *
 * Environment: DURABLE_WORKFLOW_SERVER_URL, DURABLE_WORKFLOW_AUTH_TOKEN, CONTINUATION_OPTION
 * (omitted, true or false), WORKFLOWS (default 3), STOP_AFTER_ACTIVITIES (default 0, run to
 * completion), ACTIVITY_SLEEP_MS (default 0), WORK_SECONDS (default 120), TASK_QUEUE and
 * WORKER_LABEL. Prints one JSON receipt.
 */

use Composer\InstalledVersions;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use Psr\Http\Message\RequestInterface;

[$script, $autoload, $phase, $statePath] = $argv + [null, null, null, null];
if (!is_string($autoload) || !is_file($autoload) || !in_array($phase, ['start', 'work', 'replay'], true) || !is_string($statePath)) {
    fwrite(STDERR, "Usage: php {$script} <vendor/autoload.php> start|work|replay <state.json>\n");
    exit(2);
}
require $autoload;

const WORKFLOW_TYPE = 'tests.php-continuation-default.five-steps';
const ACTIVITY_TYPE = 'tests.php-continuation-default.step';
const STEPS = 5;

$url = rtrim((string) (getenv('DURABLE_WORKFLOW_SERVER_URL') ?: 'http://127.0.0.1:8080'), '/');
$token = (string) (getenv('DURABLE_WORKFLOW_AUTH_TOKEN') ?: 'test-token');
$queue = (string) (getenv('TASK_QUEUE') ?: 'php-continuation-default');
$option = (string) (getenv('CONTINUATION_OPTION') ?: 'omitted');
if (!in_array($option, ['omitted', 'true', 'false'], true)) {
    throw new InvalidArgumentException('CONTINUATION_OPTION must be omitted, true or false.');
}
$control = new Client($url, token: $token);
$workflow = static function (WorkflowContext $context): int {
    $total = 0;
    for ($step = 1; $step <= STEPS; $step++) {
        $total += $context->activity(ACTIVITY_TYPE, [$step]);
    }

    return $total;
};
$expectedResult = array_sum(array_map(static fn (int $step): int => $step * 10, range(1, STEPS)));

$state = is_file($statePath) ? json_decode((string) file_get_contents($statePath), true, flags: JSON_THROW_ON_ERROR)
    : ['workflows' => []];
if ($phase === 'start') {
    $count = (int) (getenv('WORKFLOWS') ?: 3);
    for ($index = 0; $index < $count; $index++) {
        $workflowId = 'php-continuation-default-'.bin2hex(random_bytes(6));
        $control->startWorkflow(WORKFLOW_TYPE, $workflowId, $queue);
        $state['workflows'][] = $workflowId;
    }
    file_put_contents($statePath, json_encode($state, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT)."\n");
}

$sdk = class_exists(InstalledVersions::class) && InstalledVersions::isInstalled('durable-workflow/sdk')
    ? ['version' => InstalledVersions::getPrettyVersion('durable-workflow/sdk'),
        'reference' => InstalledVersions::getReference('durable-workflow/sdk')]
    : ['version' => 'source', 'reference' => null];
$serverVersion = $control->clusterInfo()->raw['version'] ?? null;
$receipt = ['phase' => $phase, 'sdk' => $sdk, 'server_version' => $serverVersion, 'option' => $option,
    'worker' => getenv('WORKER_LABEL') ?: null];

if ($phase === 'replay') {
    $codec = new AvroPayloadCodec();
    $runs = [];
    foreach ($state['workflows'] as $workflowId) {
        $description = $control->describeWorkflow($workflowId);
        $runId = (string) $description->runId;
        $history = [];
        foreach ($control->iterateWorkflowHistory($workflowId, $runId) as $event) {
            $history[] = $event;
        }
        $types = array_column($history, 'event_type');
        $checked = 0;
        foreach ($history as $index => $event) {
            if (($event['event_type'] ?? null) !== 'ActivityCompleted') {
                continue;
            }
            $prefix = array_slice($history, 0, $index + 1);
            $result = (new Replayer($codec))->replay($workflow, $prefix, [], $queue,
                ['workflow_type' => WORKFLOW_TYPE, 'workflow_id' => $workflowId, 'run_id' => $runId]);
            if ($result->terminalFailure !== null || count($result->commands) !== 1) {
                throw new RuntimeException("Replay of {$workflowId} through sequence {$event['sequence']} did not produce one command.");
            }
            $command = $result->commands[0];
            $recordedNext = null;
            foreach (array_slice($history, $index + 1) as $later) {
                if (in_array($later['event_type'] ?? null, ['ActivityScheduled', 'WorkflowCompleted'], true)) {
                    $recordedNext = $later;
                    break;
                }
            }
            if ($recordedNext === null) {
                throw new RuntimeException("History of {$workflowId} has no command after sequence {$event['sequence']}.");
            }
            if ($recordedNext['event_type'] === 'ActivityScheduled') {
                $recordedType = $recordedNext['payload']['activity_type'] ?? null;
                if (($command['type'] ?? null) !== 'schedule_activity' || ($command['activity_type'] ?? null) !== $recordedType) {
                    throw new RuntimeException("Replay of {$workflowId} diverged after sequence {$event['sequence']}.");
                }
            } elseif (($command['type'] ?? null) !== 'complete_workflow'
                || $codec->decodeEnvelope($command['result']) !== $expectedResult) {
                throw new RuntimeException("Replay of {$workflowId} did not complete with the recorded result.");
            }
            $checked++;
        }
        $runs[] = ['workflow_id' => $workflowId, 'status' => strtolower((string) $description->status),
            'result' => $control->workflowResult($workflowId, timeoutSeconds: 5),
            'activity_completed' => count(array_keys($types, 'ActivityCompleted', true)),
            'replayed_prefixes' => $checked];
        if ($checked !== STEPS || end($runs)['result'] !== $expectedResult) {
            throw new RuntimeException("Run {$workflowId} did not replay every step to the recorded result.");
        }
    }
    $receipt['runs'] = $runs;
    echo json_encode($receipt, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT), "\n";
    exit(0);
}

$requests = ['workflow_completions' => 0, 'workflow_completions_with_tail' => 0, 'continuation_history' => 0,
    'continuation_complete_v1' => 0, 'continuation_complete_v2' => 0, 'ordinary_activity_completions' => 0];
$worker = null;
$deadline = microtime(true) + (float) (getenv('WORK_SECONDS') ?: 120);
$checkedAt = 0.0;
$closed = static function () use ($control, $state): bool {
    foreach ($state['workflows'] as $workflowId) {
        if (in_array(strtolower((string) $control->describeWorkflow($workflowId)->status), ['running', 'waiting', 'pending'], true)) {
            return false;
        }
    }

    return true;
};
$stack = HandlerStack::create();
$stack->push(Middleware::tap(static function (RequestInterface $request) use (&$requests, &$worker, &$checkedAt, $deadline, $closed): void {
    $path = $request->getUri()->getPath();
    $body = json_decode((string) $request->getBody(), true);
    if (preg_match('~/workflow-tasks/[^/]+/complete$~', $path) === 1) {
        $requests['workflow_completions']++;
        $requests['workflow_completions_with_tail'] += isset($body['continuation_tail']) ? 1 : 0;
    } elseif (str_ends_with($path, '/continuation/history')) {
        $requests['continuation_history']++;
    } elseif (str_ends_with($path, '/continuation/complete')) {
        $requests['continuation_complete_v'.(int) ($body['continuation']['version'] ?? 0)]++;
    } elseif (preg_match('~/activity-tasks/[^/]+/complete$~', $path) === 1) {
        $requests['ordinary_activity_completions']++;
    } elseif (str_ends_with($path, '/workflow-tasks/poll') && microtime(true) - $checkedAt > 0.5) {
        $checkedAt = microtime(true);
        if (microtime(true) > $deadline || $closed()) {
            $worker?->requestShutdown();
        }
    }
}));
// The activity lease helper process builds its own default client from this bootstrap.
$bootstrap = (string) tempnam(sys_get_temp_dir(), 'php-continuation-default-');
file_put_contents($bootstrap, '<?php return new \\DurableWorkflow\\Client('.var_export($url, true)
    .', token: '.var_export($token, true).');');
$client = (new Client($url, token: $token,
    transport: new Psr18Transport(new GuzzleClient(['http_errors' => false, 'handler' => $stack]))))
    ->withActivityLeaseBootstrap($bootstrap);

$decisions = [];
$activities = 0;
$stopAfter = (int) (getenv('STOP_AFTER_ACTIVITIES') ?: 0);
$sleepMicroseconds = 1000 * (int) (getenv('ACTIVITY_SLEEP_MS') ?: 0);
$arguments = ['workerId' => 'php-continuation-default-'.bin2hex(random_bytes(4)), 'buildId' => 'php-continuation-default',
    'diagnosticListener' => static function (string $event, array $context) use (&$decisions): void {
        if ($event === 'worker.activity_continuation' || $event === 'worker.activity_continuation_refused') {
            $key = $event === 'worker.activity_continuation'
                ? 'v'.($context['version'] ?? '?').':'.($context['outcome'] ?? '?').($context['reason'] ?? null ? ':'.$context['reason'] : '')
                : 'refused:'.($context['reason'] ?? '?');
            $decisions[$key] = ($decisions[$key] ?? 0) + 1;
        }
    }];
if ($option !== 'omitted') {
    $arguments['enableActivityContinuation'] = $option === 'true';
}
$worker = new Worker($client, $queue, ...$arguments);
$worker->registerWorkflow(WORKFLOW_TYPE, $workflow);
$worker->registerActivity(ACTIVITY_TYPE, static function (ActivityContext $context, int $step) use (&$activities, &$worker, $stopAfter, $sleepMicroseconds): int {
    usleep($sleepMicroseconds);
    if ($stopAfter > 0 && ++$activities >= $stopAfter) {
        $worker->requestShutdown();
    } elseif ($stopAfter === 0) {
        $activities++;
    }

    return $step * 10;
});
try {
    $worker->run(1);
} finally {
    unlink($bootstrap);
}

$runs = [];
foreach ($state['workflows'] as $workflowId) {
    $runs[$workflowId] = strtolower((string) $control->describeWorkflow($workflowId)->status);
}
$receipt += ['activities_executed' => $activities, 'requests' => $requests, 'continuation_decisions' => $decisions,
    'runs' => $runs];
echo json_encode($receipt, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT), "\n";
