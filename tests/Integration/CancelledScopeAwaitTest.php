<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\CancelledScopeAwaitReplayTest;
use DurableWorkflow\Tests\Support\CancelledScopeAwaitWorkflow as Awaits;
use DurableWorkflow\Worker;
use PHPUnit\Framework\TestCase;

/**
 * Awaiting something in a scope that is cancelled, live and in a replay of the recorded run.
 *
 * DURABLE_WORKFLOW_AWAITS_EXPORTS names a file that receives the runs that {@see CancelledScopeAwaitReplayTest} replays.
 */
final class CancelledScopeAwaitTest extends TestCase
{
    /** @var list<int> */
    private array $workers = [];

    protected function tearDown(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
    }

    public function testEachStepAtEachPlace(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $queue = 'awaits-'.bin2hex(random_bytes(6));
        for ($process = 0; $process < 4; ++$process) {
            $this->startWorker($url, $queue);
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $runs = $seen = $replayed = $exports = [];
        $expected = CancelledScopeAwaitReplayTest::expected();
        foreach (array_keys($expected) as $number => $name) {
            [$step, $place] = explode(', ', $name, 2);
            $client->startWorkflow('awaits', $runs[$name] = "{$queue}-{$number}", $queue, [$step, $place]);
            $client->signalWorkflow($runs[$name], 'go', []);
        }
        $until = microtime(true) + 100;
        while (count($seen) < count($runs) && microtime(true) < $until) {
            foreach (array_diff_key($runs, $seen) as $name => $id) {
                $run = $client->describeWorkflow($id);
                if (in_array($run->status, ['completed', 'failed', 'cancelled'], true)) {
                    $exports[$name] = $client->exportPortableWorkflowHistory($id, (string) $run->runId);
                    $seen[$name] = $run->status === 'completed' ? $client->workflowResult($id, timeoutSeconds: 5) : $run->status;
                    $replayed[$name] = CancelledScopeAwaitReplayTest::replayed($exports[$name]);
                }
            }
            usleep(300_000);
        }
        $file = getenv('DURABLE_WORKFLOW_AWAITS_EXPORTS');
        if (is_string($file)) {
            file_put_contents($file, json_encode(array_map(static fn (string $export): array => json_decode($export, true, 512, JSON_THROW_ON_ERROR), $exports),
                JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
        $standsStill = array_map(static fn (): string => 'stands still', $runs);
        self::assertSame($expected, array_replace($standsStill, $seen));
        self::assertSame($expected, array_replace($standsStill, $replayed));
    }

    private function startWorker(string $url, string $queue): void
    {
        $process = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $process);
        if ($process !== 0) {
            $this->workers[] = $process;

            return;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
            Awaits::register($worker);
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
