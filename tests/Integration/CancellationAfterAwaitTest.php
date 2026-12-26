<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\WentOnWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** The workflow awaited a step it had started before, went on, and is cancelled at the next step (durable-workflow/.github#1036). */
final class CancellationAfterAwaitTest extends TestCase
{
    public function testTheNextStepGetsTheCancellation(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'went-on-'.bin2hex(random_bytes(6));
        $workers = array_map(fn (): int => $this->startWorker($url, $queue), range(1, 5));
        try {
            $runs = [];
            foreach (['run' => ['root', 'scope'], 'update' => ['scope']] as $by => $places) {
                foreach ($places as $place) {
                    foreach (WentOnWorkflow::BEFORE as $before) {
                        foreach (WentOnWorkflow::NEXT as $next) {
                            $form = [$place, $before, $next];
                            $runs["{$place}, {$before}, {$next}, cancelled by the {$by}"] = [$id = $queue.'-'.count($runs), $by, $form];
                            $client->startWorkflow('went on', $id, $queue, $form);
                        }
                    }
                }
            }
            foreach ($runs as [$id, , [, $before]]) {
                $this->until(static fn (): bool => in_array($before === 'lost condition' ? 'TimerFired' : 'WorkflowStarted',
                    array_column(self::history($client, $id), 'event_type'), true), $id);
                if ($before === 'lost condition') {
                    $client->signalWorkflow($id, 'go');
                }
            }
            sleep(3);
            foreach ($runs as [$id, $by]) {
                if ($by === 'run') {
                    $client->cancelWorkflow($id, 'test', cleanupTimeoutSeconds: 60);
                    continue;
                }
                $opened = array_filter(self::history($client, $id), static fn (array $event): bool => $event['event_type'] === 'CancellationScopeOpened');
                $client->updateWorkflow($id, 'stop', [reset($opened)['payload']['scope_id'] ?? ''], 'accepted');
            }
            $until = microtime(true) + 45;
            $open = $runs;
            while ($open !== [] && microtime(true) < $until) {
                usleep(500_000);
                $open = array_filter($open, static fn (array $run): bool => !in_array($client->describeWorkflow($run[0])->status, ['failed', 'cancelled'], true));
            }
            self::assertSame([], array_map(static fn (array $run): string => implode(' ', array_column(self::history($client, $run[0]), 'event_type')), $open));

            $wrong = [];
            foreach ($runs as $name => [$id, , $form]) {
                $history = $client->exportWorkflowHistory($id, (string) $client->describeWorkflow($id)->runId)['history_events'];
                $cleanups = array_filter($history, static fn (array $event): bool => $event['type'] === 'ActivityCompleted'
                    && ($event['payload']['activity_type'] ?? null) === 'cleanup');
                if (count($cleanups) !== 1) {
                    $wrong[$name] = implode(' ', array_column($history, 'type'));
                }
                $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
                if (is_string($records) && $records !== '') {
                    file_put_contents($records.'/'.str_replace([', ', ' '], '-', $name).'.json', json_encode(['form' => $form, 'history' => $history], JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES)."\n");
                }
            }
            self::assertSame([], $wrong);
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }
    }

    private function startWorker(string $url, string $queue): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            // Almost every task replays its run from the start.
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, stickyCacheCapacity: 1);
            $worker->registerWorkflow('went on', WentOnWorkflow::run(...));
            $worker->registerWorkflow('sleeps', static fn (WorkflowContext $context, int $seconds): mixed => $context->sleep($seconds));
            $worker->registerActivity('slow', static fn (ActivityContext $context): bool => time_sleep_until(microtime(true) + 1.5));
            $worker->registerActivity('cleanup', static fn (ActivityContext $context): string => 'cleaned up');
            $worker->declareSignal('went on', 'go', static fn (): mixed => null);
            $worker->registerUpdate('went on', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'enough', 60));
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    /** @return list<array<string, mixed>> */
    private static function history(Client $client, string $id): array
    {
        return iterator_to_array($client->iterateWorkflowHistory($id, $client->describeWorkflow($id)->runId), false);
    }

    private function until(callable $holds, string $what): void
    {
        $deadline = microtime(true) + 60;
        while (!$holds()) {
            self::assertLessThan($deadline, microtime(true), "It did not happen in time: {$what}");
            usleep(300_000);
        }
    }
}
