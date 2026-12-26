<?php

// Starts the programs and WORKERS processes. For FOR seconds it stops, kills and freezes these at random, sends signals, and cancels
// runs and scopes. Then healthy workers finish the runs. It writes what it did and the histories.

declare(strict_types=1);

require __DIR__.'/shared.php';

const ENDED = ['completed', 'failed', 'cancelled', 'terminated', 'timed_out'];
$dir = setting('LOGDIR', 'chaos-out');
@mkdir($dir, 0o777, true);
$client = client();
$acts = static fn (string $ev, string $who, array $more = []): mixed => put('driver.jsonl', ['ev' => $ev, 'who' => $who] + $more);
$made = 0;
$up = static function () use (&$made, $acts, $dir): array {
    $who = 'w'.++$made;
    $process = proc_open([PHP_BINARY, '-d', 'memory_limit=512M', __DIR__.'/worker.php', $who], [['file', '/dev/null', 'r'], ['file', "{$dir}/out-{$who}.txt", 'w'], ['file', "{$dir}/out-{$who}.txt", 'a']], $pipes);
    $acts('up', $who);

    return ['who' => $who, 'process' => $process, 'pid' => proc_get_status($process)['pid'], 'next' => microtime(true) + random_int(10, 150) / 10, 'frozen' => false];
};
$gone = static function (array $worker) use ($acts): bool {
    $status = proc_get_status($worker['process']);
    if ($status['running']) {
        return false;
    }
    $acts('exit', $worker['who'], ['code' => $status['exitcode'], 'signal' => $status['signaled'] ? $status['termsig'] : null]);

    return true;
};
$slots = array_map($up, range(1, (int) setting('WORKERS', '5')));
$ending = [];
$runs = [];
$from = (int) setting('FROM', '1');
foreach (range($from, $from + (int) setting('N', '60') - 1) as $seed) {
    $program = Program::of($seed, setting('MIX', 'all'));
    $id = "program-{$seed}";
    $client->startWorkflow('program', $id, QUEUE, [$program]);
    $runs[$id] = ['id' => $id, 'run' => $client->describeWorkflow($id)->runId, 'program' => $program, 'open' => true, 'cancelled' => false, 'stuck' => false];
}
$history = static fn (array $run): array => array_map(static fn (array $event): array => $event + ['type' => $event['event_type'], 'recorded_at' => $event['timestamp'] ?? ''],
    iterator_to_array($client->iterateWorkflowHistory($run['id'], $run['run']), false));
$export = static function (array $run) use ($client, $history): array {
    try {
        // A run that began before a worker was there has no logical turns.
        return array_intersect_key($client->exportWorkflowHistory($run['id'], $run['run']), ['history_events' => 1]);
    } catch (DurableWorkflow\Exception\DurableWorkflowException) {
    }
    try {
        return ['history_events' => $history($run), 'portable' => $client->exportPortableWorkflowHistory($run['id'], $run['run'])];
    } catch (DurableWorkflow\Exception\DurableWorkflowException $error) {
        return ['history_events' => $history($run), 'why' => $error->getMessage()]; // It has an open turn.
    }
};
$open = static function () use (&$runs): array {
    return array_values(array_filter($runs, static fn (array $run): bool => $run['open']));
};
$quietly = static function (Closure $request): mixed {
    try {
        return $request();
    } catch (DurableWorkflow\Exception\DurableWorkflowException $error) {
        put('driver.jsonl', ['ev' => 'refused', 'who' => '', 'why' => mb_substr($error->getMessage(), 0, 300)]);

        return $error;
    }
};
$looked = 0.0;
$look = static function () use (&$runs, &$looked, $client): void {
    if (microtime(true) - $looked > 2.5) {
        foreach ($runs as $id => $run) {
            if ($run['open'] && in_array($client->describeWorkflow($id)->status, ENDED, true)) {
                $runs[$id]['open'] = false;
            }
        }
        $looked = microtime(true);
    }
};
$until = microtime(true) + (float) setting('FOR', '120');
while (microtime(true) < $until && $open() !== []) {
    $run = $open()[array_rand($open())];
    $y = random_int(0, 999);
    if ($y < 40) {
        $runs[$run['id']]['cancelled'] = true;
        $quietly(static fn (): mixed => $client->cancelWorkflow($run['id'], 'stop', cleanupTimeoutSeconds: 600));
    } elseif ($y < 120) {
        $scopes = array_values(array_filter($history($run), static fn (array $event): bool => $event['type'] === 'CancellationScopeOpened'));
        if ($scopes !== []) {
            $quietly(static fn (): mixed => $client->updateWorkflow($run['id'], 'cut', [$scopes[array_rand($scopes)]['payload']['scope_id']], 'accepted', 1));
        }
    } elseif ($y < 400) {
        $quietly(static fn (): mixed => $client->signalWorkflow($run['id'], 'go', [random_int(1, 9)]));
    }
    foreach ($slots as $i => $worker) {
        $ending = array_filter($ending, static fn (array $old): bool => !$gone($old));
        if (microtime(true) < $worker['next']) {
            continue;
        }
        $z = setting('STOPS') === '1' ? 40 : random_int(0, 99); // or only stop signals
        if ($worker['frozen'] && $z < 75) {
            $acts('thaw', $worker['who']);
            posix_kill($worker['pid'], SIGCONT);
            $slots[$i] = ['frozen' => false, 'next' => microtime(true) + random_int(10, 150) / 10] + $worker;
        } elseif ($worker['frozen'] || $z < 35) {
            $acts('kill', $worker['who']);
            posix_kill($worker['pid'], SIGKILL);
            $ending[] = $worker;
            $slots[$i] = $up();
        } elseif ($z < 55) {
            $acts('term', $worker['who']);
            posix_kill($worker['pid'], SIGTERM);
            $ending[] = $worker;
            $slots[$i] = $up();
        } else {
            $acts('freeze', $worker['who']);
            posix_kill($worker['pid'], SIGSTOP);
            $slots[$i] = ['frozen' => true, 'next' => microtime(true) + ($z < 78 ? random_int(5, 65) : random_int(80, 280)) / 10] + $worker;
        }
    }
    $look();
    usleep(90_000);
}
foreach ($slots as $worker) {
    if ($worker['frozen']) {
        $acts('thaw', $worker['who']);
        posix_kill($worker['pid'], SIGCONT);
    }
}
$acts('calm', '');
echo 'calm, open ', count($open()), ' of ', count($runs), "\n";
$until = microtime(true) + (float) setting('REST', '180');
$turn = 0;
while (microtime(true) < $until && $open() !== []) {
    $run = $open()[$turn++ % count($open())];
    $quietly(static fn (): mixed => $client->signalWorkflow($run['id'], 'go', [random_int(1, 9)]));
    $look();
    usleep(max(40_000, intdiv(1_500_000, max(1, count($open())))));
}
foreach ($open() as $run) {
    $runs[$run['id']]['stuck'] = true;
    $runs[$run['id']]['before'] = $export($run);
    $quietly(static fn (): mixed => $client->cancelWorkflow($run['id'], 'time is over', cleanupTimeoutSeconds: 30));
}
echo 'open at the end ', count($open()), "\n";
$until = microtime(true) + 50;
while (microtime(true) < $until && $open() !== []) {
    $look();
    sleep(1);
}
foreach ($runs as $id => $run) {
    $runs[$id]['history'] = $export($run);
}
foreach ($slots as $worker) {
    posix_kill($worker['pid'], SIGTERM);
    $ending[] = $worker;
}
for ($i = 0; $i < 40 && $ending !== []; ++$i) {
    $ending = array_filter($ending, static fn (array $old): bool => !$gone($old));
    sleep(1);
}
foreach ($ending as $worker) {
    posix_kill($worker['pid'], SIGUSR2);
}
sleep($ending === [] ? 0 : 3);
foreach ($ending as $worker) {
    $acts('still there', $worker['who']);
    posix_kill($worker['pid'], SIGKILL);
}
file_put_contents("{$dir}/runs.json", json_encode(array_values($runs), JSON_THROW_ON_ERROR));
