<?php

// The conditions, over what drive.php and the workers wrote: check.php DIR...

declare(strict_types=1);

require __DIR__.'/shared.php';

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;

$sum = [];
/** How a run ends that throws this error. */
function howItFailed(Throwable $error): array
{
    return match (true) {
        $error instanceof DurableWorkflow\Exception\WorkflowCancelled => ['cancelled', null],
        $error instanceof DurableWorkflow\Exception\NonDeterministicWorkflow => ['nondeterministic', $error->getMessage()],
        default => ['failed', $error::class.': '.$error->getMessage()],
    };
}

$faults = 0;
$count = static function (string $what) use (&$sum): void {
    $sum[$what] = ($sum[$what] ?? 0) + 1;
};
$fault = static function (string $what) use (&$faults): void {
    if (++$faults <= 60) {
        echo 'FAULT ', mb_substr($what, 0, 900), "\n";
    }
};
$lines = static fn (string $file): array => array_map(static fn (string $line): array => json_decode($line, true) ?? [], file($file, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: []);
$codec = new AvroPayloadCodec();
/** @return array{string, mixed} */
$replay = static function (array $run, array $history, ?int $length = null) use ($codec): array {
    $history = array_slice($history, 0, $length);
    $start = $history[0]['payload'];
    $history = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $history);
    $workflow = static fn (WorkflowContext $context, array $program): array => Interpreter::run($context, $program);
    try {
        $result = (new Replayer($codec))->replay($workflow, $history, [$run['program']], QUEUE,
            ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'program', 'run_id' => $start['workflow_run_id'],
                'replay_clock' => ['schema' => 'durable-workflow.worker-replay-clock/v1', 'source' => 'run_started_at',
                    'started_at' => $start['command']['applied_at'], 'workflow_run_id' => $start['workflow_run_id']]]);
    } catch (Throwable $error) {
        return howItFailed($error);
    }
    if ($result->cancellationDelivery !== null || $result->cancellationScopeDelivery !== null || $result->cancellationScopeOpening !== null) {
        return ['has a delivery or a scope to send', null];
    }
    $commands = $result->commands;
    // The Server records no cancel() of a step that has just ended.
    $types = array_values(array_diff(array_column($commands, 'type'), ['cancel_selection_operation']));
    if ($types === [] && $result->terminalFailure !== null) {
        return howItFailed($result->terminalFailure);
    }

    return in_array('complete_workflow', $types, true) ? ['completed', $codec->decodeEnvelope(end($commands)['result'])] : ($types === [] ? ['waits', null] : ['has steps to send', implode(' ', $types)]);
};
/** @param array<string, mixed> $event */
function recordedAt(array $event): float
{
    return (float) (new DateTimeImmutable($event['recorded_at']))->format('U.u');
}

/**
 * Why the Server may refuse this, read from the history of the run. Each reason has its own condition.
 *
 * @param array<string, mixed> $line
 * @param list<array<string, mixed>> $history
 * @param list<array<string, mixed>> $earlier What the Server refused the same worker for the same task before this.
 * @param array<string, float> $ended When the Server ended each attempt of an activity, the task of an attempt that hadn't begun, or a run together with its parent, by the ID.
 * @param array<string, mixed> $worker When it was told to stop, and when its last activity began if that sends no heartbeat.
 * @param \Closure(float): bool $lostSince Whether a worker that had this run was killed or frozen since then.
 */
function explained(array $line, array $history, array $earlier, array $ended, array $worker, \Closure $lostSince): ?string
{
    $reason = $line['reason'] ?? null;
    if ($reason === 'cancellation_requested' && str_contains($line['path'] ?? '', '/local-activities/')
        && array_filter($earlier, static fn (array $refusal): bool => $refusal['path'] === $line['path'] && $refusal['reason'] === $reason) !== []) {
        return null; // Once can be a race with the cancellation. The next replay has it.
    }
    if ($reason === 'task_not_leased' && $earlier !== [] && $line['at'] - end($earlier)['at'] < 5) {
        return 'the refusal before it had ended the claim';
    }
    // The answer comes after the event, but a cancellation can be recorded while the Server still answers.
    $until = static fn (float $at, string ...$types): array => array_values(array_filter($history, static fn (array $event): bool =>
        in_array($event['type'], $types, true) && recordedAt($event) <= $at));
    $before = static fn (string ...$types): array => $until($line['at'] + 0.2, ...$types);
    $of = static fn (array $events, string $id): array => array_map(static fn (array $event): string => (string) ($event['payload'][$id] ?? ''), $events);
    $recent = static fn (array $events): bool => $events !== [] && recordedAt(end($events)) > $line['at'] - 30;

    return match (true) {
        $reason === 'cancellation_scope_child_completion_not_established' => array_diff($of($before('ChildWorkflowScheduled'), 'child_workflow_run_id'),
            $of($until($line['at'], 'ChildRunCompleted', 'ChildRunFailed', 'ChildRunCancelled', 'ChildRunTerminated'), 'child_workflow_run_id')) !== [] ? 'a child is still open' : null,
        $reason === 'cancellation_scope_activity_stop_not_acknowledged' => array_diff($of($before('ActivityCancelled'), 'activity_execution_id'),
            $of($before('ActivityCancellationAcknowledged'), 'activity_execution_id')) !== [] ? 'an activity still stops' : null,
        // A worker asks before it begins an activity, and doesn't run it after a no.
        $reason === 'task_not_leased' && preg_match('~/activity-tasks/([^/]+)/admit$~', $line['path'] ?? '', $task) === 1 =>
            $line['at'] >= ($ended[$task[1]] ?? INF) && $line['at'] - $ended[$task[1]] < 1 ? 'the activity was cancelled before it began' : null,
        // The Server keeps an activity back while the run's cancellation is on its way to the workflow, which decides what to do with it.
        $reason === 'activity_delivery_cancelled' && preg_match('~/activity-tasks/([^/]+)/admit$~', $line['path'] ?? '', $task) === 1 =>
            $recent($until($line['at'], 'CooperativeCancellationRequested')) && $until($line['at'], 'CooperativeCancellationDelivered') === []
            && !in_array($task[1], array_map(static fn (array $event): ?string => $event['payload']['task']['id'] ?? null, $until($line['at'], 'ActivityStarted')), true)
                ? 'a cancellation was on its way to the workflow' : null,
        // Server 3.85.0 answers condition_wait_ended here (durable-workflow/server#2393). Delete this when the tests use it.
        $reason === 'condition_wait_not_open' && str_ends_with($line['path'] ?? '', '/cancellation-scopes/checkpoint') =>
            array_intersect($of(array_filter($until($line['at'], 'SelectionResolved'), static fn (array $event): bool => recordedAt($event) > $line['at'] - 1), 'selection_group_id'),
                array_filter($of($until($line['at'], 'ConditionWaitOpened'), 'parallel_group_id'))) !== [] ? 'another member had just decided the race' : null,
        in_array($reason, ['task_not_leased', 'claim_released', 'cancellation_requested'], true) =>
            $recent($before('CooperativeCancellationRequested', 'CancelRequested')) ? 'the run was cancelled during the task' : null,
        $reason === 'condition_wait_ended' => 'a condition had ended',
        in_array($reason, ['stale_attempt', 'run_closed', 'run_cancelled'], true) && str_contains($line['path'] ?? '', '/activity-tasks/') =>
            ($ended[$line['answer']['activity_attempt_id'] ?? ''] ?? INF) <= $line['at'] ? 'the Server had ended this attempt' : null,
        $reason === 'local_activity_previous_attempt_live' => array_filter($until($line['at'], 'ActivityStarted'), static fn (array $event): bool =>
            ($event['payload']['execution_mode'] ?? null) === 'local' && $lostSince(recordedAt($event))
            && !in_array($event['payload']['activity_attempt_id'], $of($until($line['at'], 'ActivityCompleted', 'ActivityFailed', 'ActivityCancelled', 'ActivityTimedOut', 'ActivityRetryScheduled'),
                'activity_attempt_id'), true)) !== [] ? 'the attempt of a lost worker is still open' : null,
        $reason === 'operation_cancellation_delivery_reserved' && str_ends_with($line['path'] ?? '', '/complete') =>
            array_filter($until($line['at'], 'CancellationScopeDeliveryPrepared'), static fn (array $event): bool =>
                !in_array($event['payload']['request_id'], $of($until($line['at'], 'CancellationScopeDelivered'), 'request_id'), true)
            ) !== [] && array_diff($of($until($line['at'], 'UpdateAccepted'), 'update_id'), $of($until($line['at'], 'UpdateCompleted'), 'update_id')) !== []
                ? 'an update has no answer yet while a cancellation waits' : null,
        str_ends_with($line['why'] ?? '', ' attempt_closed') =>
            array_filter($until($line['at'], 'ActivityCancelled'), static fn (array $event): bool => recordedAt($event) > $line['at'] - 1) !== []
                ? 'the activity was cancelled before it began' : null,
        str_ends_with($line['why'] ?? '', ' activity_execution_budget_expired') =>
            $line['at'] - ($worker['mute'] ?? INF) >= 3 && $line['at'] - $worker['mute'] < 6 ? 'an activity without a heartbeat reached its limit' : null,
        $reason === 'run_closed' && str_contains($line['path'] ?? '', '/workflow-tasks/') && ($line['answer']['run_status'] ?? null) === 'terminated' =>
            abs($line['at'] - ($ended[$line['run'] ?? $line['answer']['run_id'] ?? ''] ?? INF)) < 5 ? 'the run was terminated with its parent during the task' : null,
        str_contains($line['why'] ?? '', 'the PHP process that keeps its workflow task could not start') =>
            ($worker['told'] ?? INF) <= $line['at'] ? 'its worker had been told to stop' : null,
        str_ends_with($line['why'] ?? '', ' worker_shutdown') => ($worker['told'] ?? INF) <= $line['at'] ? 'its worker had been told to stop' : null,
        default => null,
    };
}

$refused = [];
foreach (array_slice($argv, 1) as $dir) {
    $driver = $lines("{$dir}/driver.jsonl");
    $log = [];
    foreach (glob("{$dir}/worker-*.jsonl") ?: [] as $file) {
        array_push($log, ...$lines($file));
    }
    usort($log, static fn (array $a, array $b): int => $a['at'] <=> $b['at']);
    // When a worker counts as lost: from a kill on, and while it's frozen.
    $lost = [];
    $frozen = [];
    $state = []; // Of each worker, for explained().
    foreach ($driver as $event) {
        if ($event['ev'] === 'term') {
            $state[$event['who']]['told'] = $event['at'];
        }
        $count("did {$event['ev']}".(isset($event['why']) ? ' '.preg_replace(['/[0-9A-Z]{26}|program-\d+/', '/\d+/'], ['<id>', '#'], $event['why']) : ''));
        if ($event['ev'] === 'freeze') {
            $frozen[$event['who']] = $event['at'];
        } elseif ($event['ev'] === 'kill' || $event['ev'] === 'thaw') {
            $lost[$event['who']][] = [$frozen[$event['who']] ?? $event['at'], $event['ev'] === 'kill' ? INF : $event['at'] + 10];
            unset($frozen[$event['who']]);
        } elseif ($event['ev'] === 'exit' && ($event['code'] ?? 0) > 0 && $event['signal'] === null) {
            $fault("{$event['who']} ended by itself with {$event['code']}: ".mb_substr((string) @file_get_contents("{$dir}/out-{$event['who']}.txt"), 0, 300));
        } elseif ($event['ev'] === 'still there') {
            $fault("{$event['who']} doesn't end after SIGTERM");
        }
    }
    $starts = [];
    $ends = [];
    $said = [];
    $failed = [];
    $wrong = [];
    $isLost = static fn (array $line): bool => array_filter($lost[$line['who']] ?? [], static fn (array $time): bool => $time[0] <= $line['at'] && $time[1] >= $line['at']) !== [];
    // Each history by its workflow ID and its run ID.
    $byRun = [];
    $ended = [];
    $next = []; // The task of an activity's next attempt.
    foreach (json_decode((string) file_get_contents("{$dir}/runs.json"), true, flags: JSON_THROW_ON_ERROR) as $run) {
        $byRun[$run['id']] = $byRun[$run['history'][0]['payload']['workflow_run_id'] ?? ''] = $run['history'];
        foreach ($run['history'] as $event) {
            if (isset($event['payload']['task']['id'])) { // For a worker that asks about an activity: it doesn't know the run yet.
                $byRun[$event['payload']['task']['id']] = $run['history'];
            }
            if (in_array($event['type'], ['ActivityCancelled', 'ActivityTimedOut', 'ActivityRetryScheduled'], true) && isset($event['payload']['activity_attempt_id'])) {
                $ended[$event['payload']['activity_attempt_id']] ??= recordedAt($event);
            }
            if ($event['type'] === 'ActivityRetryScheduled') {
                $next[$event['payload']['activity_execution_id']] = $event['payload']['retry_task_id'];
            } elseif ($event['type'] === 'ActivityCancelled') {
                $ended[$next[$event['payload']['activity_execution_id']] ?? $event['payload']['task']['id'] ?? ''] = recordedAt($event);
            }
            if ($event['type'] === 'ParentClosePolicyApplied' && $event['payload']['policy'] === 'terminate') {
                $ended[$event['payload']['child_run_id']] = recordedAt($event);
            }
            if ($event['type'] === 'ChildCancellationRequested') { // The history of a child isn't exported.
                $byRun[$event['payload']['child_workflow_instance_id']][] = ['type' => 'CooperativeCancellationRequested'] + $event;
            }
        }
    }
    $earlier = [];
    $last = [];
    foreach ($log as $line) {
        if ($line['ev'] === 'start') {
            $state[$line['who']]['mute'] = $line['mute'] ? $line['at'] : null;
        }
        // What the Server refused, and what the SDK refused of the Server's answers. The run mostly goes on, so nothing else shows it.
        $own = $line['ev'] === 'log' && (str_contains($line['why'], 'WorkflowClaimAborted') || $line['event'] === 'worker.claim_aborted');
        if ($line['ev'] === '409' || $own) {
            $what = $own ? 'the SDK: '.preg_replace('/^.*?WorkflowClaimAborted: /', '', $line['why'])
                : '409 '.($line['reason'] ?? 'without a reason').' '.preg_replace('~/[^/]*\d[^/]*(?=/|$)~', '/<id>', preg_replace('~^/api~', '', $line['path']));
            $task = preg_match('~/workflow-tasks/([^/]+)/~', $line['path'] ?? '', $match) === 1 ? "{$line['who']} {$match[1]}" : null;
            $refusal = $last[$line['who']] ?? ['at' => 0, 'reason' => '-'];
            if ($own && $line['at'] - $refusal['at'] < 2 && ($line['event'] === 'worker.claim_aborted' || str_ends_with($line['why'], " {$refusal['reason']}."))) {
                $why = $refusal['why'] === 'NOT EXPLAINED' ? 'after a refusal that is not explained' : 'after a refusal: '.$refusal['why'];
            } else {
                $why = $isLost($line) ? 'its worker was frozen'
                    : explained($line, $byRun[$line['current'] ?? $line['run'] ?? (preg_match('~/activity-tasks/([^/]+)/~', $line['path'] ?? '', $match) === 1 ? $match[1] : '')] ?? [], $earlier[$task ?? ''] ?? [], $ended, $state[$line['who']] ?? [],
                        static fn (float $since): bool => array_filter($log, static fn (array $other): bool => $other['who'] !== $line['who'] && ($other['current'] ?? '') === ($line['current'] ?? null)
                            && $other['at'] >= $since - 1 && $other['at'] <= $line['at'] && array_filter($lost[$other['who']] ?? [], static fn (array $time): bool => $time[0] >= $other['at'] && $time[0] <= $line['at']) !== []) !== []) ?? 'NOT EXPLAINED';
            }
            if (!$own) {
                $last[$line['who']] = ['at' => $line['at'], 'why' => $why, 'reason' => $line['reason'] ?? '-'];
                $earlier[$task ?? ''][] = $line;
            }
            $refused[$what][$why] = ($refused[$what][$why] ?? 0) + 1;
            if ($why === 'NOT EXPLAINED') {
                ++$faults;
                if ($refused[$what][$why] <= 5) {
                    echo 'FAULT refusal ', basename($dir), ' ', $line['who'], ' ', $line['at'], ' ', $what, ' ', $line['current'] ?? $line['run'] ?? '', ' ', json_encode($line['answer'] ?? null), "\n";
                }
            }
        }
    }
    foreach ($log as $line) {
        if ($line['ev'] === 'start') {
            $starts["{$line['run']} {$line['x']}"][] = $line;
            $count('activity starts');
        } elseif ($line['ev'] === 'end') {
            $ends[$line['call']] = $line;
        } elseif ($line['ev'] === 'crash') {
            $fault("{$line['who']} crashed: {$line['why']}");
        } elseif ($line['ev'] === 'log') {
            $text = $line['event'].' '.preg_replace(['/[0-9A-Z]{26}/', '/\d+/'], ['<id>', '#'], $line['why']);
            $said[mb_substr($text, 0, 260)] = ($said[mb_substr($text, 0, 260)] ?? 0) + 1;
            $failed[$line['run'] ?? ''][] = $line['at'];
            // A worker that was frozen has lost its task, and the Server says so.
            $late = str_contains($line['why'], 'claim_mismatch')
                && array_filter($lost[$line['who']] ?? [], static fn (array $time): bool => $time[0] <= $line['at'] && $time[1] >= $line['at']) !== [];
            if (!$late && $line['event'] !== 'worker.cancellation_scope_delivery_waiting' && preg_match('/ondeterministic|Refused|cancellation_scope_|Pending scope|Committed/', $line['why']) === 1) {
                $wrong["run {$line['run']} says {$text}"] = true;
            }
        }
    }
    array_map($fault, array_keys($wrong));
    arsort($said);
    foreach (array_slice($said, 0, 30) as $text => $times) {
        echo str_pad((string) $times, 7, ' ', STR_PAD_LEFT), ' ', $text, "\n";
    }
    foreach ($starts as $key => $all) {
        foreach (array_slice($all, 1) as $i => $again) {
            $before = $all[$i];
            $end = $ends[$before['call']] ?? null;
            $worker = array_filter($lost[$before['who']] ?? [], static fn (array $time): bool => $time[0] <= min($again['at'], ($end['at'] ?? INF) + 10) && $time[1] >= $before['at']);
            $why = match (true) {
                $worker !== [] => 'worker lost',
                ($end['how'] ?? '') !== 'returned' && $end !== null => 'it failed',
                $before['mute'] => 'no heartbeat',
                array_filter($failed[$before['run']] ?? [], static fn (float $at): bool => $at >= $before['at'] - 1 && $at <= $again['at']) !== [] => 'its workflow task failed',
                default => 'WITHOUT A REASON',
            };
            $count("again: {$why}");
            if ($why === 'WITHOUT A REASON') {
                $fault("an activity runs twice {$key} ".json_encode([$before, $end, $again]));
            }
        }
    }
    foreach (json_decode((string) file_get_contents("{$dir}/runs.json"), true, flags: JSON_THROW_ON_ERROR) as $run) {
        $name = basename($dir).' '.$run['id'];
        $history = $run['history'];
        $types = array_column($history, 'type');
        // Reports of steps can come after the end.
        $ends = array_filter($history, static fn (array $event): bool => preg_match('/^Workflow(Completed|Failed|Cancelled|Terminated|TimedOut)$/', $event['type']) === 1);
        $closed = $ends !== [];
        $last = $closed ? end($ends) : end($history);
        $count("ended {$last['type']}");
        if ($run['stuck']) {
            [$how, $why] = $replay($run, $run['before']);
            $fault("{$name} stands still, the replay {$how} {$why}, last ".implode(' ', array_map(static fn (array $event): string => $event['type'].'#'.($event['payload']['sequence'] ?? ''), array_slice($run['before'], -5))));
        }
        if (!$closed) {
            $fault("{$name} isn't closed after the cancellation: ".json_encode($replay($run, $run['history'])));
            continue;
        }
        $texts = json_encode($last['payload']);
        if (preg_match('/FAULT[^"]*/', (string) $texts, $said) === 1) {
            $fault("{$name} {$said[0]}");
        }
        $delivered = count(array_keys($types, 'CooperativeCancellationDelivered', true));
        $requests = array_map(static fn (array $event): mixed => $event['payload']['workflow_command_id'] ?? null,
            array_filter($history, static fn (array $event): bool => $event['type'] === 'CooperativeCancellationRequested'));
        if ($delivered > 1) {
            $fault("{$name} got its cancellation {$delivered} times");
        }
        $cleaned = array_filter($history, static fn (array $event): bool => $event['type'] === 'ActivityScheduled'
            && ($codec->decodeEnvelope($event['payload']['arguments'] ?? $event['payload']['activity']['arguments'] ?? []) ?? [])[0] === 'cleaned up');
        if ($delivered === 1 && !$run['stuck']) {
            $count('cleanups');
            if ($cleaned === [] && ($last['type'] !== 'WorkflowFailed')) {
                $fault("{$name} lost its cleanup: {$last['type']} ".mb_substr((string) $texts, 0, 300));
            }
        }
        // Once as the last worker had it, and once as a finished run.
        foreach (['replay before the end' => (int) array_key_last($ends), 'whole replay' => null] as $which => $length) {
            [$how, $what] = $replay($run, $run['history'], $length);
            $count("{$which} {$how} of {$last['type']}");
            // The Server ends a run itself when no worker has taken it yet, or when the time for its cleanup is over.
            $expected = in_array('CancelRequested', $types, true) ? $how : ['WorkflowCompleted' => 'completed', 'WorkflowCancelled' => 'cancelled', 'WorkflowFailed' => 'failed'][$last['type']] ?? $how;
            // The Server closes such a run as cancelled although the workflow never got the cancellation (durable-workflow/server#2315).
            $onlyAScope = $delivered === 0 && $last['type'] === 'WorkflowCancelled' && $how === 'completed' && array_filter($history, static fn (array $event): bool =>
                $event['type'] === 'CancellationScopeDelivered' && in_array($event['payload']['cancellation']['root_context']['request_id'] ?? null, $requests, true)) !== [];
            if ($onlyAScope) {
                $count('server#2315: only a scope got the cancellation');
                echo "server#2315 {$name} closed as cancelled, the {$which} completed\n";
            } elseif ($how !== $expected && !($how === 'failed' && $last['type'] === 'WorkflowCancelled')) {
                $fault("{$name} {$last['type']}, but the {$which} {$how} ".json_encode($what));
            } elseif ($how === 'completed') {
                $output = $last['payload']['output'] ?? $last['payload']['result'] ?? null;
                if (is_array($output) && $codec->decodeEnvelope($output) !== $what) {
                    $fault("{$name} returned something else than its {$which}: ".json_encode(array_diff($codec->decodeEnvelope($output), $what)).' / '.json_encode(array_diff($what, $codec->decodeEnvelope($output))));
                }
            }
        }
    }
}
ksort($refused);
foreach ($refused as $what => $reasons) {
    foreach ($reasons as $why => $times) {
        echo str_pad((string) $times, 7, ' ', STR_PAD_LEFT), " refused, {$why}: {$what}\n";
    }
}
ksort($sum);
foreach ($sum as $what => $times) {
    echo str_pad((string) $times, 7, ' ', STR_PAD_LEFT), ' ', $what, "\n";
}
echo "FAULTS {$faults}\n";
