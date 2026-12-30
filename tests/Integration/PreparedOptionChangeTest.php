<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\LocalActivityFormsWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** All workers are replaced in the middle of a run, and `enablePreparedLocalActivities` changes (sdk-php#942). */
final class PreparedOptionChangeTest extends TestCase
{
    #[TestWith([true])]
    #[TestWith([false])]
    public function testTheRunKeepsItsLocalActivities(bool $prepared): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'option-'.bin2hex(random_bytes(6));
        $log = (string) tempnam(sys_get_temp_dir(), 'option');
        $workers = [$this->startWorker($url, $queue, $log, $prepared), $this->startWorker($url, $queue, $log, $prepared)];
        try {
            $runs = [];
            foreach ([...LocalActivityFormsWorkflow::PLACES, ...($prepared ? LocalActivityFormsWorkflow::PREPARED_PLACES : [])] as $place) {
                $runs[$place] = $id = $queue.'-'.count($runs);
                $client->startWorkflow('forms', $id, $queue, [$id, $place]);
            }
            $this->until(static fn (): bool => count((array) file($log)) === count($runs), 'the first local activity of each run');
            $workers = $this->stop($workers, SIGTERM);
            self::assertCount(count($runs), (array) file($log), 'No other local activity may start before the workers are replaced.');
            $workers = [$this->startWorker($url, $queue, $log, !$prepared), $this->startWorker($url, $queue, $log, !$prepared)];

            $results = [];
            $until = microtime(true) + 45;
            foreach ($runs as $place => $id) {
                while (($status = $client->describeWorkflow($id)->status) !== 'completed' && microtime(true) < $until) {
                    usleep(300_000);
                }
                $calls = array_values(array_filter((array) file($log, FILE_IGNORE_NEW_LINES), static fn (string $line): bool => str_starts_with($line, $id.' ')));
                sort($calls);
                $results[$place] = [$status, ...$calls];
            }
            self::assertSame(array_map(static fn (string $id): array => ['completed', "{$id} 1", "{$id} 2", "{$id} 3"], $runs), $results);
        } finally {
            $this->stop($workers, SIGKILL);
            unlink($log);
        }
    }

    /**
     * @param list<int> $workers
     * @return array{}
     */
    private function stop(array $workers, int $signal): array
    {
        foreach ($workers as $worker) {
            posix_kill($worker, $signal);
        }
        foreach ($workers as $worker) {
            pcntl_waitpid($worker, $status);
        }

        return [];
    }

    private function startWorker(string $url, string $queue, string $log, bool $prepared): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                activityProcesses: $prepared, enablePreparedLocalActivities: $prepared);
            $worker->registerWorkflow('forms', LocalActivityFormsWorkflow::run(...));
            $worker->registerActivity('mark', static function (ActivityContext $context, string $call) use ($log): string {
                file_put_contents($log, $call."\n", FILE_APPEND);

                return $call;
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    private function until(callable $holds, string $what): void
    {
        $deadline = microtime(true) + 60;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in time: {$what}");
            usleep(100_000);
        }
    }
}
