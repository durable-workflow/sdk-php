<?php

declare(strict_types=1);

// Installed-package fixture for the shared worker lifecycle cases (.github#536).
// run.py starts one process per role and reads its JSON lines. Usage:
//   php lifecycle-worker.php <autoload> workflows <queue> <worker-id> <cooperative>
//   php lifecycle-worker.php <autoload> activity <queue> <worker-id> <mode> <cooperative>
//   php lifecycle-worker.php <autoload> control
// LIFECYCLE_ENDPOINT, LIFECYCLE_TOKEN and LIFECYCLE_CONTROL configure every role.

use Composer\InstalledVersions;
use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;

require_once $argv[1];

const WORKFLOW = 'lifecycle.workflow';
const ACTIVITY = 'lifecycle.activity';
// The shared fixture: two attempts and no configured non-retryable types.
const RETRY_POLICY = ['max_attempts' => 2, 'backoff_seconds' => [0], 'non_retryable_error_types' => []];
// The provisional delivery cells (.github#668) allow one application attempt: a released or
// expired reservation must reach its replacement as attempt one, never as a retry.
const SINGLE_ATTEMPT_POLICY = ['max_attempts' => 1, 'backoff_seconds' => [0], 'non_retryable_error_types' => []];

function emit(array $line): void
{
    fwrite(STDOUT, json_encode($line, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES)."\n");
    fflush(STDOUT);
}

function client(): Client
{
    $endpoint = (string) getenv('LIFECYCLE_ENDPOINT');
    if (preg_match('#^http://127\.0\.0\.1:[0-9]+$#D', $endpoint) !== 1) {
        throw new RuntimeException('The lifecycle fixture only talks to an isolated loopback runtime.');
    }

    return new Client($endpoint, token: (string) getenv('LIFECYCLE_TOKEN'));
}

function control(string $name): string
{
    return rtrim((string) getenv('LIFECYCLE_CONTROL'), '/').'/'.$name;
}

/** Wait for run.py to create a control file, bounded so a lost runner cannot leave work behind. */
function awaitControl(string $name, float $limitSeconds = 120.0): void
{
    $until = hrtime(true) / 1e9 + $limitSeconds;
    while (!is_file(control($name))) {
        if (hrtime(true) / 1e9 >= $until) {
            throw new RuntimeException("Control file {$name} was not released.");
        }
        usleep(10_000);
    }
}

function worker(string $queue, string $workerId, bool $cooperative): Worker
{
    $hooked = false;

    return new Worker(client(), $queue, workerId: $workerId, enableCooperativeCancellation: $cooperative,
        diagnosticListener: static function (string $event, array $context) use (&$hooked): void {
            if ($event === 'worker.registered' && !$hooked) {
                // run() has installed the SDK's own SIGTERM handler. Only observe the
                // moment it starts draining, then hand the signal to that handler.
                $hooked = true;
                $sdk = pcntl_signal_get_handler(SIGTERM);
                pcntl_signal(SIGTERM, static function (int $signal, mixed $info = null) use ($sdk): void {
                    emit(['event' => 'drain_started']);
                    if (is_callable($sdk)) {
                        $sdk($signal, $info);
                    }
                });
            }
            $line = ['event' => 'diagnostic', 'name' => $event];
            foreach (['reason', 'outcome', 'cause_reason', 'task_kind', 'activity_attempt_id', 'status'] as $key) {
                if (is_scalar($context[$key] ?? null)) {
                    $line[$key] = $context[$key];
                }
            }
            if (($context['exception'] ?? null) instanceof Throwable) {
                $line['exception'] = $context['exception']::class;
            }
            emit($line);
        });
}

function runWorkflows(string $queue, string $workerId, bool $cooperative): int
{
    $worker = worker($queue, $workerId, $cooperative);
    $worker->registerWorkflow(WORKFLOW, static function (WorkflowContext $context, string $case, string $activityQueue): string {
        try {
            // Activities use their own queue, so only the activity worker under test can claim them.
            $policy = str_starts_with($case, 'shutdown_provisional_') ? SINGLE_ATTEMPT_POLICY : RETRY_POLICY;

            return (string) $context->activity(ACTIVITY, [$case], ['queue' => $activityQueue, 'retry_policy' => $policy]);
        } catch (ActivityFailed $failure) {
            // The terminal report case: the workflow records the activity failure it observed.
            return 'activity-failed:'.$failure->failureType;
        }
    });
    emit(['event' => 'ready']);
    $worker->run(2);
    emit(['event' => 'exit']);

    return 0;
}

function runActivity(string $queue, string $workerId, string $mode, bool $cooperative): int
{
    $worker = worker($queue, $workerId, $cooperative);
    $worker->registerActivity(ACTIVITY, static function (ActivityContext $context, string $case) use ($mode): string {
        $fence = ['task_id' => $context->taskId, 'attempt_id' => $context->activityAttemptId,
            'number' => $context->attemptNumber, 'owner' => $context->leaseOwner,
            'activity_id' => $context->activityExecutionId, 'case' => $case];
        if ($mode === 'cancel') {
            // The callback runs in its own process. Its lock is released when that process stops.
            $lock = fopen(control('callback.lock'), 'c');
            if ($lock === false || !flock($lock, LOCK_EX)) {
                throw new RuntimeException('Could not take the callback lock.');
            }
            emit(['event' => 'callback_started'] + $fence);
            $until = hrtime(true) / 1e9 + 120;
            while (hrtime(true) / 1e9 < $until) {
                usleep(50_000);
            }
            throw new RuntimeException('The cancellation was never delivered to the running callback.');
        }
        emit(['event' => 'callback_started'] + $fence);
        if ($mode === 'fail') {
            emit(['event' => 'outcome_selected'] + $fence);
            // wrapped_non_retryable_failure from the shared failure fixture.
            $failure = ActivityFailure::nonRetryable('ledger.period_closed', 'The ledger period is closed');
            throw new RuntimeException('Failed to post invoice',
                previous: new RuntimeException('Failed to commit posting', previous: $failure));
        }
        if ($mode === 'hold') {
            awaitControl('release-'.$context->attemptNumber);
        }
        emit(['event' => 'callback_stopped'] + $fence);

        return 'lifecycle-result';
    });
    emit(['event' => 'ready']);
    $worker->run(2);
    emit(['event' => 'exit']);

    return 0;
}

/** Long-lived control-plane client so every observation uses the same installed SDK. */
function runControl(): int
{
    $client = client();
    while (($line = fgets(STDIN)) !== false) {
        $request = json_decode($line, true, flags: JSON_THROW_ON_ERROR);
        try {
            $result = match ($request['op']) {
                'identity' => (static function () use ($client): array {
                    $name = 'durable-workflow/sdk';
                    $root = realpath((string) InstalledVersions::getInstallPath($name));
                    $implementation = realpath((string) (new ReflectionClass(Worker::class))->getFileName());
                    $info = $client->clusterInfo();

                    return ['version' => InstalledVersions::getPrettyVersion($name),
                        'reference' => InstalledVersions::getReference($name),
                        'installed_package' => $root !== false && $implementation !== false
                            && str_starts_with($implementation, $root.'/') && !is_dir($root.'/.git'),
                        'php' => PHP_VERSION, 'pcntl' => extension_loaded('pcntl'),
                        'server_version' => $info->version, 'implementation' => $info->raw['implementation'] ?? null,
                        'worker_protocol' => \DurableWorkflow\Version::WORKER_PROTOCOL];
                })(),
                'start' => (static function () use ($client, $request): array {
                    $handle = $client->startWorkflow(WORKFLOW, $request['workflow_id'], $request['queue'],
                        [$request['case'], $request['activity_queue']], executionTimeoutSeconds: 600, runTimeoutSeconds: 600);

                    return ['workflow_id' => $handle->workflowId, 'run_id' => $handle->selectedRunId];
                })(),
                'cancel' => $client->workflowHandle($request['workflow_id'], $request['run_id'])
                    ->requestSelectedRunCancellation('lifecycle cancellation latency', 60),
                'history' => iterator_to_array($client->iterateWorkflowHistory($request['workflow_id'],
                    $request['run_id'], pageSize: 100), false),
                'describe' => ['status' => $client->describeWorkflow($request['workflow_id'], $request['run_id'])->status],
                'status' => $client->activityTaskStatus($request['task_id'], $request['attempt_id'], $request['owner']),
                default => throw new InvalidArgumentException('Unknown control operation.'),
            };
            emit(['ok' => true, 'result' => $result]);
        } catch (Throwable $error) {
            emit(['ok' => false, 'error' => $error::class, 'message' => $error->getMessage(),
                'status' => $error instanceof DurableWorkflow\Exception\ServerException ? $error->status : null,
                'reason' => $error instanceof DurableWorkflow\Exception\ServerException ? $error->reason : null]);
        }
    }

    return 0;
}

exit(match ($argv[2] ?? null) {
    'workflows' => runWorkflows($argv[3], $argv[4], $argv[5] === '1'),
    'activity' => runActivity($argv[3], $argv[4], $argv[5], $argv[6] === '1'),
    'control' => runControl(),
    default => throw new InvalidArgumentException('Unknown lifecycle role.'),
});
