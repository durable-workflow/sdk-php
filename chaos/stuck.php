<?php

// Each run that stands still or that failed a task: the error, the program and the steps in its history. stuck.php DIR... [SEED]

declare(strict_types=1);

require __DIR__.'/shared.php';

$seed = is_numeric(end($argv)) ? (int) array_pop($argv) : null;
foreach (array_slice($argv, 1) as $dir) {
    if (!is_file("{$dir}/runs.json")) {
        continue;
    }
    $errors = [];
    foreach (glob("{$dir}/worker-*.jsonl") ?: [] as $file) {
        foreach (file($file) ?: [] as $line) {
            $line = json_decode($line, true);
            if (($line['ev'] ?? '') === 'log' && preg_match('/ClaimAborted|NonDeterministic|Refused/', $line['why']) === 1) {
                $why = preg_replace(['/ If this run began.*/', '/DurableWorkflow.\w+.(\w+): /'], ['', '$1: '], $line['why']);
                $errors[$line['run']][$why] = ($errors[$line['run']][$why] ?? 0) + 1;
            }
        }
    }
    foreach (json_decode((string) file_get_contents("{$dir}/runs.json"), true) as $run) {
        if ($seed !== null ? $run['program']['seed'] !== $seed : !$run['stuck']) {
            continue;
        }
        echo "=== {$dir} {$run['program']['seed']} ", json_encode($errors[$run['run']] ?? [], JSON_UNESCAPED_SLASHES), "\n";
        if ($seed !== null) {
            echo json_encode($run['program']), "\n";
            $events = $run['before'] ?? $run['history'];
            foreach ($events['history_events'] ?? $events as $event) {
                $type = $event['type'] ?? $event['event_type'];
                if (preg_match('/^(Signal|MessageCursor|ActivityHeart|ActivityStarted|ChildRunStarted|UpdateApplied|UpdateAccepted)/', $type) === 0) {
                    $payload = $event['payload'];
                    echo substr($event['recorded_at'] ?? $event['timestamp'], 14, 9), " {$type}#", $payload['sequence'] ?? '', ' ', $payload['call_kind'] ?? '', isset($payload['operation_sequence']) ? "({$payload['operation_sequence']})" : '',
                        isset($payload['scope_id']) ? ' s'.substr($payload['scope_id'], -4) : '', isset($payload['parent_scope_id']) ? ' in '.substr($payload['parent_scope_id'], -4) : '',
                        isset($payload['cancellation_scope_id']) ? ' of s'.substr($payload['cancellation_scope_id'], -4) : '', ($payload['shield_parent'] ?? false) === true ? ' shielded' : '', "\n";
                }
            }
        }
    }
}
