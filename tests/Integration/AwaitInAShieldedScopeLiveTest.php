<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\AwaitInAShieldedScopeWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A scope that is shielded from its parent holds the run's cancellation back, also where the workflow awaits a child from outside the scope. */
final class AwaitInAShieldedScopeLiveTest extends TestCase
{
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testTheAwaitGivesTheStepsResultAndTheCancellationArrivesAfterTheScope(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'shielded-scope-'.bin2hex(random_bytes(6));
        $workers = $runs = $seen = $histories = [];
        try {
            for ($worker = 0; $worker < 4; ++$worker) {
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            foreach (AwaitInAShieldedScopeWorkflow::FORMS as $form) {
                $runs[$form] = $client->startWorkflow('shielded scope', $queue.'-'.count($runs), $queue, [$form]);
            }
            foreach ($runs as $run) {
                for ($until = microtime(true) + 30; !self::waitsInTheScope($client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events']); usleep(100_000)) {
                    self::assertLessThan($until, microtime(true), "The workflow didn't get into its scope.");
                }
                $client->cancelWorkflow($run->workflowId, 'enough', cleanupTimeoutSeconds: 60);
            }
            foreach ($runs as $form => $run) {
                try {
                    $run->result(40);
                    self::fail("{$form}: The run wasn't cancelled.");
                } catch (WorkflowCancelled) {
                    $histories[$form] = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
                }
                $noted = array_search('ActivityCompleted', array_column($histories[$form], 'type'), true);
                $seen[$form] = (new AvroPayloadCodec())->decodeEnvelope($histories[$form][$noted]['payload']['result']);
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        self::assertSame(array_fill_keys(AwaitInAShieldedScopeWorkflow::FORMS, AwaitInAShieldedScopeWorkflow::SEEN), $seen);
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/await-in-a-shielded-scope.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    /** @param list<array<string, mixed>> $history */
    private static function waitsInTheScope(array $history): bool
    {
        return array_filter($history, static fn (array $event): bool => $event['type'] === 'TimerScheduled' && (int) ($event['payload']['delay_seconds'] ?? 0) === 3) !== [];
    }

    private function startWorker(string $url, string $queue, ?int $maxTasks): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            do {
                $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
                $worker->registerWorkflow('shielded scope', AwaitInAShieldedScopeWorkflow::run(...));
                $worker->registerWorkflow('brief', static function (WorkflowContext $context, int $seconds): string {
                    $context->sleep($seconds);

                    return 'ended';
                });
                $worker->registerActivity('echo', static fn (ActivityContext $context, mixed $seen): mixed => $seen);
                $worker->run(1, maxTasks: $maxTasks);
            } while ($maxTasks !== null);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
