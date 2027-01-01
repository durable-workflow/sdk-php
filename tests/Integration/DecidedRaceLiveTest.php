<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowStillRunning;
use DurableWorkflow\Tests\Support\DecidedRaceWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** A run stood still for good if its workflow cancelled a scope and then raced a step against a condition without time. */
final class DecidedRaceLiveTest extends TestCase
{
    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testARaceThatIsOverAtOnceTakesTheCancellationLikeItsConditionAlone(?int $maxTasks): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'decided-race-'.bin2hex(random_bytes(6));
        $workers = $runs = $histories = [];
        try {
            foreach (array_keys(DecidedRaceWorkflow::SEEN) as $index => $form) {
                $runs[$form] = $client->startWorkflow('decided race', $queue.'-'.$index, str_starts_with($form, 'run') ? $queue.'-'.$index : $queue, [$form]);
                if (str_starts_with($form, 'run')) {
                    // This worker stops after the task that records the condition. Then the run is cancelled, and another worker goes on.
                    pcntl_waitpid($this->startWorker($url, $queue.'-'.$index, 1, true), $status);
                    $client->cancelWorkflow($runs[$form]->workflowId, 'enough', cleanupTimeoutSeconds: 60);
                    $workers[] = $this->startWorker($url, $queue.'-'.$index, $maxTasks);
                }
            }
            for ($worker = 0; $worker < 5; ++$worker) {
                $workers[] = $this->startWorker($url, $queue, $maxTasks);
            }
            $until = microtime(true) + 30;
            foreach ($runs as $form => $run) {
                try {
                    $run->result(max(0.1, $until - microtime(true)));
                } catch (WorkflowCancelled|WorkflowStillRunning) {
                }
                $histories[$form] = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId)['history_events'];
            }
        } finally {
            foreach ($workers as $worker) {
                posix_kill($worker, SIGKILL);
                pcntl_waitpid($worker, $status);
            }
        }

        $seen = array_map(static function (array $history): mixed {
            $noted = array_search('ActivityCompleted', array_column($history, 'type'), true);

            return $noted === false ? 'stands still' : (new AvroPayloadCodec())->decodeEnvelope($history[$noted]['payload']['result']);
        }, $histories);
        self::assertSame(DecidedRaceWorkflow::SEEN, $seen);
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/decided-race.json', json_encode($histories, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    private function startWorker(string $url, string $queue, ?int $maxTasks, bool $once = false): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            return $pid;
        }
        try {
            do {
                $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue);
                $worker->registerWorkflow('decided race', DecidedRaceWorkflow::run(...));
                $worker->registerActivity('echo', static fn (ActivityContext $context, string $seen): string => $seen);
                $worker->run(1, maxTasks: $maxTasks);
            } while ($maxTasks !== null && !$once);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
