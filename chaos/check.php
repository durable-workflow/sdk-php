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
$replay = static function (array $run, array $export, ?int $length = null) use ($codec): array {
    $history = array_slice($export['history_events'], 0, $length);
    $start = $history[0]['payload'];
    if (isset($export['why'])) {
        return ['not exported', $export['why']];
    }
    $history = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], $history);
    $workflow = static fn (WorkflowContext $context, array $program): array => Interpreter::run($context, $program);
    try {
        // A run with logical turns can only be replayed whole.
        $result = isset($export['portable']) ? (new Replayer($codec))->replayPortableHistory($workflow, $export['portable'], QUEUE)
            : (new Replayer($codec))->replay($workflow, $history, [$run['program']], QUEUE,
                ['workflow_id' => $start['workflow_instance_id'], 'workflow_type' => 'program', 'run_id' => $start['workflow_run_id']]);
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
    foreach ($driver as $event) {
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
        $history = $run['history']['history_events'];
        $types = array_column($history, 'type');
        // Reports of steps can come after the end.
        $ends = array_filter($history, static fn (array $event): bool => preg_match('/^Workflow(Completed|Failed|Cancelled|Terminated|TimedOut)$/', $event['type']) === 1);
        $closed = $ends !== [];
        $last = $closed ? end($ends) : end($history);
        $count("ended {$last['type']}");
        if ($run['stuck']) {
            [$how, $why] = $replay($run, $run['before']);
            $fault("{$name} stands still, the replay {$how} {$why}, last ".implode(' ', array_map(static fn (array $event): string => $event['type'].'#'.($event['payload']['sequence'] ?? ''), array_slice($run['before']['history_events'], -5))));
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
        [$how, $what] = $replay($run, $run['history'], (int) array_key_last($ends));
        $count("replay {$how} of {$last['type']}");
        // The Server ends a run itself when no worker has taken it yet, or when the time for its cleanup is over.
        $expected = in_array('CancelRequested', $types, true) ? $how : ['WorkflowCompleted' => 'completed', 'WorkflowCancelled' => 'cancelled', 'WorkflowFailed' => 'failed'][$last['type']] ?? $how;
        if ($how !== $expected && !($how === 'failed' && $last['type'] === 'WorkflowCancelled')) {
            $fault("{$name} {$last['type']}, but the replay {$how} ".json_encode($what));
        } elseif ($how === 'completed') {
            $output = $last['payload']['output'] ?? $last['payload']['result'] ?? null;
            if (is_array($output) && $codec->decodeEnvelope($output) !== $what) {
                $fault("{$name} returned something else than its replay: ".json_encode(array_diff($codec->decodeEnvelope($output), $what)).' / '.json_encode(array_diff($what, $codec->decodeEnvelope($output))));
            }
        }
    }
}
ksort($sum);
foreach ($sum as $what => $times) {
    echo str_pad((string) $times, 7, ' ', STR_PAD_LEFT), ' ', $what, "\n";
}
echo "FAULTS {$faults}\n";
