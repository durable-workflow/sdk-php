<?php

// One worker finishes 50, 200 and 400 programs. Each time nothing is open any more, this asks the worker for its memory. What the worker
// keeps for a finished run would add up, so the last two may differ by no more than the limit.

declare(strict_types=1);

require __DIR__.'/shared.php';

const RESTS = [50, 200, 400];
// Measured with the cache off: shortly before 3.80.0, the last 200 programs took 0.3 MB more, and with the leak from before #1013 11.8 MB.
const LIMIT_MB = 2;

$dir = setting('LOGDIR', 'random-programs-out');
@mkdir($dir, 0o777, true);
$client = client();
// With the arguments of each call in an error's trace, as PHP does without a php.ini, a kept error keeps the whole history of its run.
$worker = proc_open([PHP_BINARY, '-d', 'memory_limit=512M', '-d', 'zend.exception_ignore_args=0', __DIR__.'/worker.php', 'one'], [['file', '/dev/null', 'r'], ['file', "{$dir}/out-one.txt", 'w'], ['file', "{$dir}/out-one.txt", 'a']], $pipes);
$pid = proc_get_status($worker)['pid'];
$from = (int) setting('FROM', '1');
$asked = static fn (): array => array_values(array_filter(array_map(static fn (string $line): array => json_decode($line, true), file("{$dir}/worker-one.jsonl") ?: []),
    static fn (array $line): bool => $line['ev'] === 'asked'));
$stop = static function (string $why) use ($dir): never {
    echo $why, "\n", implode('', array_slice(file("{$dir}/worker-one.jsonl") ?: [], -3)), mb_substr((string) file_get_contents("{$dir}/out-one.txt"), -2000), "\n";
    exit(1);
};
$open = $used = [];
$next = $done = 0;
foreach (RESTS as $rest) {
    while ($done < $rest) {
        if (!proc_get_status($worker)['running']) {
            $stop("The worker ended after {$done} programs.");
        }
        for (; count($open) < 10 && $next < $rest; ++$next) {
            $id = 'memory-'.($from + $next);
            $client->startWorkflow('program', $id, QUEUE, [Program::of($from + $next, setting('MIX', 'all'))]);
            $open[$id] = microtime(true);
        }
        foreach ($open as $id => $since) {
            if (in_array($client->describeWorkflow($id)->status, ['completed', 'failed', 'cancelled', 'terminated', 'timed_out'], true)) {
                unset($open[$id]);
                ++$done;
                continue;
            }
            try {
                microtime(true) - $since > 60 ? $client->cancelWorkflow($id, 'long enough', cleanupTimeoutSeconds: 20) : $client->signalWorkflow($id, 'go', [random_int(1, 9)]);
            } catch (DurableWorkflow\Exception\DurableWorkflowException) { // The run has just ended.
            }
        }
        sleep(1);
    }
    sleep(8);
    posix_kill($pid, SIGUSR2);
    for ($i = 0; $i < 30 && count($asked()) <= count($used); ++$i) {
        sleep(1);
    }
    $used[] = ($asked()[count($used)] ?? $stop("The worker doesn't answer after {$done} programs."))['memory'] / 1048576;
    printf("%d programs finished, %.1f MB in use\n", $done, end($used));
}
posix_kill($pid, SIGTERM);
proc_close($worker);
$more = $used[2] - $used[1];
printf("%.1f MB more for the last 200 programs, at most %d allowed\n%s\n", $more, LIMIT_MB, $more > LIMIT_MB ? 'TOO MUCH' : 'OK');
exit($more > LIMIT_MB ? 1 : 0);
