<?php

// One worker process. Every start and end of an activity goes to its log at once.

declare(strict_types=1);

require __DIR__.'/shared.php';

use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;

$who = $argv[1];
$log = static fn (array $line): mixed => put("worker-{$who}.jsonl", ['who' => $who] + $line);
$processes = setting('PROCESSES') === '1';
// The run that this worker replays right now. Sometimes the worker cancels it just as it prepares the delivery of a scope's
// cancellation: no driver would hit that moment.
$current = '';
$tasks = []; // The Server refuses some requests before the workflow's code runs, so the run of a refusal comes from its task.
$client = client(static function (string $path, bool $before) use (&$current, $log): void {
    if (str_ends_with($path, '/cancellation-scopes/prepare') && random_int(0, 99) < 15) {
        $log(['ev' => 'cancels', 'id' => $current, 'before' => $before]);
        try {
            client()->cancelWorkflow($current, 'stop', cleanupTimeoutSeconds: 600);
        } catch (DurableWorkflow\Exception\DurableWorkflowException $error) {
            $log(['ev' => 'refused', 'why' => mb_substr($error->getMessage(), 0, 300)]);
        }
    }
}, static function (string $path, array $answer) use (&$current, &$tasks, $log): void {
    // The worker reports only some refusals, and goes on after others without a word.
    $task = preg_match('~/workflow-tasks/([^/]+)/~', $path, $match) === 1 ? $tasks[$match[1]] ?? [$current, null] : [null, null];
    $log(['ev' => '409', 'path' => $path, 'current' => $task[0], 'run' => $task[1], 'reason' => $answer['reason'] ?? null,
        'answer' => array_diff_key($answer, ['history_events' => 1, 'server_capabilities' => 1])]);
}, static function (array $task) use (&$tasks): void {
    $tasks = array_slice($tasks, -20, null, true) + [$task['task_id'] => [$task['workflow_id'], $task['run_id']]];
});
$worker = new Worker($client, QUEUE, stickyCacheCapacity: setting('COLD') === '1' ? 1 : 100,
    diagnosticListener: static function (string $event, array $fields) use (&$current, $log): void {
        $error = $fields['exception'] ?? null;
        $log(['ev' => 'log', 'event' => $event, 'run' => $fields['run_id'] ?? null, 'current' => $current, 'why' => mb_substr(($fields['message'] ?? '').' '.($fields['reason'] ?? '')
            .($error instanceof Throwable ? ' '.$error::class.': '.$error->getMessage() : ''), 0, 500)]);
    },
    activityProcesses: $processes);
// The driver cancels only these scopes: the SDK opens some of its own.
Interpreter::$opened = static fn (string $scope): mixed => put('scopes.jsonl', ['id' => $scope]);
$worker->registerWorkflow('program', static function (WorkflowContext $context, array $program) use (&$current): array {
    $current = $context->workflowId;

    return Interpreter::run($context, $program);
});
$worker->declareSignal('program', 'go', static fn (int $n): mixed => null);
$worker->registerUpdate('program', 'cut', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'the driver', 60));
$worker->registerWorkflow('kid', static function (WorkflowContext $context, int $o, bool $long = false) use (&$current): string {
    $current = $context->workflowId;
    $x = $context->sideEffect(static fn (): int => random_int(0, 99));
    try {
        if ($long) {
            $context->sleep(3600); // Only a cancellation ends it, so a run that doesn't send one stands still for good.
        } elseif ($x >= 30) {
            $context->sleep($x < 70 ? 1 : ($x < 90 ? 3 : 20));
        }
    } catch (WorkflowCancelled $cancelled) {
        $context->cancellationShield(static fn (): mixed => $context->sleep(1));
        throw $cancelled;
    }

    return $x >= 60 && $x < 70 ? throw new RuntimeException('kid failed') : "kid {$x}";
});
// Sometimes the run is cancelled just before the workflow cancels a scope itself.
$worker->registerActivity('stop', static function (ActivityContext $context, string $id) use ($log): void {
    if (random_int(0, 1) === 1) {
        $log(['ev' => 'cancels', 'id' => $id, 'early' => true]);
        client()->cancelWorkflow($id, 'stop', cleanupTimeoutSeconds: 600);
    }
});
$worker->registerActivity('a', static function (ActivityContext $context, string $x, ?string $time = null) use ($log): string {
    $call = bin2hex(random_bytes(6));
    // Some activities send no heartbeat, so the Server may give them to another worker.
    $mute = random_int(0, 99) < 5;
    $log(['ev' => 'start', 'call' => $call, 'run' => $context->runId, 'x' => $x, 'attempt' => $context->attemptNumber, 'mute' => $mute, 'id' => $context->activityExecutionId]);
    $how = 'threw';
    try {
        $end = microtime(true) + random_int(0, 900) / 1000 + ($mute ? 3 : 0);
        while (microtime(true) < $end) {
            usleep(100_000);
            if (!$mute) {
                $context->heartbeat();
            }
        }
        if (random_int(0, 99) < 10) {
            throw new RuntimeException('unlucky');
        }
        $how = 'returned';

        return "did {$x}";
    } catch (Throwable $error) {
        $how = 'threw '.$error::class;
        throw $error;
    } finally {
        $log(['ev' => 'end', 'call' => $call, 'how' => $how]);
    }
});
// The driver asks a worker that doesn't end why, and memory.php asks what the worker still holds.
pcntl_signal(SIGUSR2, static function () use ($worker, $log): void {
    $of = static fn (string $name): mixed => (new ReflectionProperty(Worker::class, $name))->getValue($worker);
    gc_collect_cycles();
    $log(['ev' => 'asked', 'memory' => memory_get_usage(), 'shutdownRequested' => $of('shutdownRequested'), 'shutdownByRequest' => $of('shutdownByRequest'), 'at' => microtime(true), 'requestedAt' => $of('shutdownRequestedAt'),
        'now' => hrtime(true) / 1e9, 'draining' => $of('drainingCarriedLease'), 'stale' => $of('staleRegistrationObserved'), 'handler' => get_debug_type(pcntl_signal_get_handler(SIGTERM)),
        'trace' => array_map(static fn (array $frame): string => ($frame['function'] ?? '').':'.($frame['line'] ?? ''), debug_backtrace(DEBUG_BACKTRACE_IGNORE_ARGS))]);
});
$log(['ev' => 'up', 'pid' => getmypid()]);
try {
    $worker->run(1);
    $log(['ev' => 'down']);
} catch (Throwable $error) {
    $log(['ev' => 'crash', 'why' => (string) $error]);
    exit(1);
}
