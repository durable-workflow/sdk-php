<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\LocalActivityPlacesWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A workflow can call a local activity in a group and in a scope, with a worker's default settings (sdk-php#951). */
final class LocalActivityPlacesTest extends TestCase
{
    #[TestWith([false])]
    #[TestWith([true])]
    public function testEachLocalActivityRunsOnce(bool $processes): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $prefix = 'places-'.bin2hex(random_bytes(6));
        $log = (string) tempnam(sys_get_temp_dir(), 'places');
        $calls = static fn (string $id): array => array_values(array_map(static fn (string $line): string => substr($line, strlen($id) + 1),
            preg_grep("/^{$id} /", (array) file($log, FILE_IGNORE_NEW_LINES)) ?: []));
        $workers = $runs = $expected = $seen = [];
        try {
            foreach ([...LocalActivityPlacesWorkflow::PLACES, ...array_combine(array_map(static fn (string $place): string => "{$place}, cancelled",
                array_keys(LocalActivityPlacesWorkflow::CANCELLED)), LocalActivityPlacesWorkflow::CANCELLED)] as $form => $activities) {
                $id = $prefix.'-'.count($runs);
                [$place, $cancelled] = [str_replace(', cancelled', '', $form), str_contains($form, 'cancelled')];
                $workers[$id] = $this->startWorker($url, $id, $log, $processes);
                // The lease of a workflow task is 60 seconds long.
                $seconds = $cancelled ? ['a' => 8] : (str_starts_with($place, 'lost') ? ['b' => 5] : ['a' => $place === 'long' ? 65 : 0]);
                $client->startWorkflow('places', $id, $id, [$id, $place, $seconds]);
                $runs[$form] = $id;
                $expected[$form] = [$cancelled ? 'cancelled' : 'completed', ...$activities, 'replayed'];
            }
            foreach ($runs as $form => $id) {
                if (str_contains($form, 'cancelled')) {
                    $this->until(static fn (): bool => $calls($id) === ['first', 'a'], $form);
                    $client->cancelWorkflow($id, 'enough', cleanupTimeoutSeconds: 60);
                }
                if (str_starts_with($form, 'lost')) {
                    $this->until(static fn (): bool => in_array('b', $calls($id), true), $form);
                    $this->kill($workers[$id]);
                    $workers[$id] = $this->startWorker($url, $id, $log, $processes);
                }
            }
            $until = microtime(true) + 100;
            foreach ($runs as $form => $id) {
                while (($run = $client->describeWorkflow($id))->status !== $expected[$form][0] && microtime(true) < $until) {
                    usleep(300_000);
                }
                $seen[$form] = [$run->status, ...$calls($id)];
                if ($run->status === $expected[$form][0]) {
                    $seen[$form][] = $this->replay($client->exportPortableWorkflowHistory($id, (string) $run->runId));
                }
                if ($seen[$form] !== $expected[$form]) {
                    foreach ($client->iterateWorkflowHistory($id, $run->runId) as $event) {
                        $seen[$form][] = "{$event['timestamp']} {$event['event_type']} ".($event['payload']['sequence'] ?? '');
                    }
                }
            }
            self::assertSame($expected, $seen);
        } finally {
            array_map($this->kill(...), $workers);
            unlink($log);
        }
    }

    private function replay(string $export): string
    {
        try {
            (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(LocalActivityPlacesWorkflow::run(...), $export, 'queue');
        } catch (WorkflowCancelled) {
        } catch (\Throwable $error) {
            return $error->getMessage();
        }

        return 'replayed';
    }

    private function kill(int $worker): void
    {
        posix_kill($worker, SIGKILL);
        pcntl_waitpid($worker, $status);
    }

    private function startWorker(string $url, string $queue, string $log, bool $processes): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue,
                activityProcesses: $processes);
            $worker->registerWorkflow('places', LocalActivityPlacesWorkflow::run(...));
            $worker->registerActivity('mark', static function (ActivityContext $context, string $id, string $name, int $seconds) use ($log): string {
                file_put_contents($log, "{$id} {$name}\n", FILE_APPEND);
                if ($seconds > 60) {
                    sleep($seconds); // Without a heartbeat, only the worker can keep the task.
                } else {
                    for ($end = microtime(true) + $seconds; microtime(true) < $end; usleep(300_000)) {
                        $context->heartbeat();
                    }
                }
                if ($name === 'a' && $context->attemptNumber === 1 && self::fails($id)) {
                    throw new \RuntimeException('The first attempt fails.');
                }

                return $name;
            });
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    /** Whether this is the run whose first attempt of `a` fails. */
    private static function fails(string $id): bool
    {
        return str_ends_with($id, '-'.array_search('group with a retry', array_keys(LocalActivityPlacesWorkflow::PLACES), true));
    }

    private function until(callable $holds, string $what): void
    {
        $deadline = microtime(true) + 30;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in time: {$what}");
            usleep(100_000);
        }
    }
}
