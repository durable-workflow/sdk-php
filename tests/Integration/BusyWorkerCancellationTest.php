<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\BusyWorkerWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A run is cancelled while its only worker runs its activity (durable-workflow/server#2300). */
final class BusyWorkerCancellationTest extends TestCase
{
    #[TestWith(['try_cancel'])]
    #[TestWith(['wait_cancellation_completed'])]
    public function testTheActivityStopsAndTheCleanupRuns(string $policy): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $prefix = 'busy-'.bin2hex(random_bytes(6));
        $log = (string) tempnam(sys_get_temp_dir(), 'busy');
        $calls = static fn (string $id): array => array_values(array_map(static fn (string $line): string => substr($line, strlen($id) + 1),
            preg_grep("/^{$id} /", (array) file($log, FILE_IGNORE_NEW_LINES)) ?: []));
        $workers = $runs = $expected = $seen = [];
        try {
            foreach ([...BusyWorkerWorkflow::STOPS, ...BusyWorkerWorkflow::RUNS_ON] as $form) {
                $runs[$form] = $id = $prefix.'-'.count($runs);
                $workers[] = $this->startWorker($url, $id, $log);
                $client->startWorkflow('busy', $id, $id, [$id, $form, $policy]);
                if ($form === 'after a signal') {
                    $client->signalWorkflow($id, 'go');
                }
                // Each child has a cleanup of its own.
                $undone = array_fill(0, 1 + substr_count($form, 'child'), 'undo');
                $expected[$form] = ['cancelled', 'began', in_array($form, BusyWorkerWorkflow::STOPS, true) ? 'stopped' : 'ran on', ...$undone, 'replayed'];
            }
            foreach ($runs as $form => $id) {
                $this->until(static fn (): bool => $calls($id) === ['began'], $form);
            }
            sleep(1);
            foreach ($runs as $id) {
                $client->cancelWorkflow($id, 'enough', cleanupTimeoutSeconds: 60);
            }
            $until = microtime(true) + 40;
            foreach ($runs as $form => $id) {
                while (($run = $client->describeWorkflow($id))->status !== 'cancelled' && microtime(true) < $until) {
                    usleep(300_000);
                }
                $seen[$form] = [$run->status, ...$calls($id)];
                if ($run->status === 'cancelled') {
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
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
            unlink($log);
        }
    }

    private function replay(string $export): string
    {
        try {
            (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(BusyWorkerWorkflow::run(...), $export, 'queue');
        } catch (WorkflowCancelled) {
            return 'replayed';
        } catch (\Throwable $error) {
            return $error->getMessage();
        }

        return 'not cancelled in the replay';
    }

    private function startWorker(string $url, string $queue, string $log): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $say = static fn (string $line): mixed => file_put_contents($log, $line."\n", FILE_APPEND);
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
            $worker->registerWorkflow('busy', BusyWorkerWorkflow::run(...));
            $worker->declareSignal('busy', 'go', static fn (): mixed => null);
            $worker->registerActivity('quick', static fn (ActivityContext $context): string => 'done');
            $worker->registerActivity('undo', static fn (ActivityContext $context, string $id): mixed => $say("{$id} undo"));
            $worker->registerActivity('export', static function (ActivityContext $context, string $id) use ($say): void {
                $say("{$id} began");
                try {
                    for ($end = microtime(true) + 12; microtime(true) < $end; usleep(300_000)) {
                        $context->heartbeat();
                    }
                } catch (ActivityCancelled $cancelled) {
                    $say("{$id} stopped");
                    throw $cancelled;
                }
                $say("{$id} ran on");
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
        $deadline = microtime(true) + 20;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in time: {$what}");
            usleep(100_000);
        }
    }
}
