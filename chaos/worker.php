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
$worker = new Worker(client(), QUEUE, stickyCacheCapacity: setting('COLD') === '1' ? 1 : 100,
    diagnosticListener: static function (string $event, array $fields) use ($log): void {
        $error = $fields['exception'] ?? null;
        $log(['ev' => 'log', 'event' => $event, 'run' => $fields['run_id'] ?? null, 'why' => mb_substr(($fields['message'] ?? '').' '.($fields['reason'] ?? '')
            .($error instanceof Throwable ? ' '.$error::class.': '.$error->getMessage() : ''), 0, 500)]);
    },
    activityProcesses: $processes, enablePreparedLocalActivities: $processes, supportedPatchIds: setting('TURNS') === 'true' ? [] : null);
$worker->registerWorkflow('program', static fn (WorkflowContext $context, array $program): array => Interpreter::run($context, $program));
$worker->declareSignal('program', 'go', static fn (int $n): mixed => null);
$worker->registerUpdate('program', 'cut', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'the driver', 60));
$worker->registerWorkflow('kid', static function (WorkflowContext $context, int $o): string {
    $x = $context->sideEffect(static fn (): int => random_int(0, 99));
    try {
        if ($x >= 30) {
            $context->sleep($x < 70 ? 1 : ($x < 90 ? 3 : 20));
        }
    } catch (WorkflowCancelled $cancelled) {
        $context->cancellationShield(static fn (): mixed => $context->sleep(1));
        throw $cancelled;
    }

    return $x >= 60 && $x < 70 ? throw new RuntimeException('kid failed') : "kid {$x}";
});
$worker->registerActivity('a', static function (ActivityContext $context, string $x) use ($log): string {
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
// The driver asks a worker that doesn't end why.
pcntl_signal(SIGUSR2, static function () use ($worker, $log): void {
    $of = static fn (string $name): mixed => (new ReflectionProperty(Worker::class, $name))->getValue($worker);
    $log(['ev' => 'asked', 'shutdownRequested' => $of('shutdownRequested'), 'shutdownByRequest' => $of('shutdownByRequest'), 'at' => microtime(true), 'requestedAt' => $of('shutdownRequestedAt'),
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
