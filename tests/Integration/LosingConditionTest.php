<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\LosingConditionWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A condition loses a race in a scope, the workflow awaits it later, and the scope is cancelled (sdk-php#946). */
final class LosingConditionTest extends TestCase
{
    #[TestWith([100])]
    #[TestWith([1])] // Every task replays its run from the start.
    public function testTheAwaitGetsTheCancellationAndTheWorkflowGoesOn(int $cached): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'loses-'.bin2hex(random_bytes(6));
        $workers = [$this->startWorker($url, $queue, $cached), $this->startWorker($url, $queue, $cached)];
        try {
            $runs = [];
            foreach (LosingConditionWorkflow::CANCELLED as $cancelled) {
                foreach (LosingConditionWorkflow::PLACES as $place) {
                    foreach ([null, 300] as $limit) {
                        $id = $queue.'-'.count($runs);
                        $runs["{$cancelled}, {$place}, ".($limit ?? 'no').' limit'] = [$id, [$cancelled, $place, $limit]];
                        $client->startWorkflow('loses', $id, $queue, [$cancelled, $place, $limit]);
                    }
                }
            }
            foreach ($runs as $name => [$id, [$cancelled]]) {
                if ($cancelled === 'by an update') {
                    // The race opens the condition's wait, and the await() opens it anew.
                    $this->until(static fn (): bool => count(self::events($client, $id, 'ConditionWaitOpened')) === 2, $name);
                    $client->updateWorkflow($id, 'stop', [self::events($client, $id, 'CancellationScopeOpened')[0]['payload']['scope_id']], 'accepted');
                }
            }
            $results = [];
            $until = microtime(true) + 60;
            foreach ($runs as $name => [$id, $form]) {
                while (($run = $client->describeWorkflow($id))->status !== 'completed' && microtime(true) < $until) {
                    usleep(300_000);
                }
                $results[$name] = [$run->status, array_map(static fn (array $event): mixed => $event['payload']['activity_type'] ?? null, self::events($client, $id, 'ActivityCompleted'))];
                if ($run->status !== 'completed') {
                    continue;
                }
                $export = $client->exportPortableWorkflowHistory($id, (string) $run->runId);
                $results[$name][] = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(LosingConditionWorkflow::run(...), $export, $queue)->commands[0]['type'] ?? null;
            }
            self::assertSame(array_fill_keys(array_keys($runs), ['completed', ['cleanup', 'next'], 'complete_workflow']), $results);
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }
    }

    private function startWorker(string $url, string $queue, int $cached): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue, stickyCacheCapacity: $cached);
            $worker->registerWorkflow('loses', LosingConditionWorkflow::run(...));
            $worker->registerActivity('cleanup', static fn (ActivityContext $context): string => 'cleaned up');
            $worker->registerActivity('next', static fn (ActivityContext $context): string => 'went on');
            $worker->registerUpdate('loses', 'stop', static fn (QueryContext $context, string $scope): mixed => $context->requestScopeCancellation($scope, 'enough', 60));
            $worker->run(1);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }

    /** @return list<array<string, mixed>> */
    private static function events(Client $client, string $id, string $type): array
    {
        return array_values(array_filter(iterator_to_array($client->iterateWorkflowHistory($id, $client->describeWorkflow($id)->runId), false),
            static fn (array $event): bool => $event['event_type'] === $type));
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
