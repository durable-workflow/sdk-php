<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowFailed;
use DurableWorkflow\Tests\Support\AwaitClockWorkflow;
use DurableWorkflow\Tests\Support\ReplayClockWorkflow;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

/** replayNow() after await() on a handle, and where no time is available (sdk-php#1024). */
final class AwaitClockLiveTest extends TestCase
{
    private string $queue;

    /** @var list<int> */
    private array $workers = [];

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        $this->queue = 'await-clock-'.bin2hex(random_bytes(6));
    }

    protected function tearDown(): void
    {
        $this->stopWorkers();
    }

    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testTheTimeIsTheEndOfTheAwaitedStepAndNeverGoesBack(?int $maxTasks): void
    {
        $client = self::client();
        for ($i = 0; $i < 6; ++$i) {
            $this->startWorker(AwaitClockWorkflow::register(...), $maxTasks);
        }
        $runs = [];
        foreach (array_keys(AwaitClockWorkflow::FORMS) as $form) {
            $runs[$form] = $client->startWorkflow('await clock', $this->queue.'-'.count($runs), $this->queue, [$form]);
        }
        sleep(5);
        foreach (['condition', 'condition that won'] as $form) {
            $client->signalWorkflow($runs[$form]->workflowId, 'go');
        }
        foreach ($runs as $form => $run) {
            $times = $run->result(40);
            $history = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId);
            $this->record($form, $history);
            AwaitClockWorkflow::check($form, $history['history_events'], $times);
        }
    }

    #[TestWith([null], 'warm')]
    #[TestWith([1], 'a new worker for each task')]
    public function testEveryReplayReadsTheSameTimes(?int $maxTasks): void
    {
        $client = self::client();
        for ($i = 0; $i < 3; ++$i) {
            $this->startWorker(ReplayClockWorkflow::register(...), $maxTasks);
        }
        $runs = [];
        foreach (array_diff(array_keys(ReplayClockWorkflow::FORMS), ['redriven']) as $form) {
            $runs[$form] = $client->startWorkflow('replay clock', $this->queue.'-'.count($runs), $this->queue, [$form]);
        }
        sleep(2);
        $client->cancelWorkflow($runs['cleanup in a cancelled run']->workflowId, 'enough', cleanupTimeoutSeconds: 120);
        self::sendAnUpdate($client, $runs['steps']->workflowId, (string) $runs['steps']->selectedRunId);
        // Only a run that began while its worker was there can be redriven.
        $redriven = $client->startWorkflow('replay clock', $this->queue.'-redriven', $this->queue, ['redriven']);
        try {
            $redriven->result(40);
            self::fail('The first run fails.');
        } catch (WorkflowFailed) {
        }
        $client->redriveWorkflow($redriven->workflowId, (string) $redriven->selectedRunId);
        $runs['redriven'] = $client->workflowHandle($redriven->workflowId, $client->describeWorkflow($redriven->workflowId)->runId);
        $codec = new AvroPayloadCodec();
        foreach ($runs as $form => $run) {
            try {
                $run->result(60);
                self::assertStringEndsNotWith('cancelled run', $form);
            } catch (WorkflowCancelled) {
                self::assertStringEndsWith('cancelled run', $form);
            }
            $history = $client->exportWorkflowHistory($run->workflowId, (string) $run->selectedRunId);
            $this->record($form, $history);
            $ends = array_filter($history['history_events'], static fn (array $event): bool => $event['type'] === 'ActivityCompleted');
            ReplayClockWorkflow::check($form, $history['history_events'], $codec->decodeEnvelope(end($ends)['payload']['result']));
            (new Replayer($codec))->replayPortableHistory(ReplayClockWorkflow::run(...), $client->exportPortableWorkflowHistory($run->workflowId, (string) $run->selectedRunId), $this->queue);
        }
    }

    /** While the workflow waits for its second activity with heartbeats. */
    private static function sendAnUpdate(Client $client, string $workflowId, string $runId): void
    {
        $deadline = microtime(true) + 40;
        do {
            self::assertLessThan($deadline, microtime(true), 'The activity never started.');
            usleep(100_000);
            $started = array_filter(iterator_to_array($client->iterateWorkflowHistory($workflowId, $runId), false), static fn (array $event): bool => ($event['event_type'] ?? $event['type'] ?? null) === 'ActivityScheduled');
        } while (count($started) < 4);
        self::assertSame('noted', $client->updateWorkflow($workflowId, 'note'));
    }

    public function testIfAConditionReadsTheTimeTheTaskFailsAndTheRunGoesOnWithCorrectedCode(): void
    {
        $client = self::client();
        $run = $client->startWorkflow('times', $this->queue, $this->queue);
        $this->startWorker(static fn (Worker $worker) => $worker->registerWorkflow('times', static function (WorkflowContext $context): string {
            $context->waitCondition(static fn (): bool => $context->replayNow() < new \DateTimeImmutable('2100-01-01'), 'early');

            return 'never';
        }));
        $deadline = microtime(true) + 30;
        do {
            self::assertLessThan($deadline, microtime(true), 'No task has failed.');
            usleep(200_000);
            $said = $client->workflowDiagnostics($this->queue, (string) $run->selectedRunId)['latest_workflow_task_failure'] ?? null;
        } while ($said === null);
        self::assertStringContainsString('not in a condition', $said['message'] ?? '');
        self::assertSame('pending', $client->describeWorkflow($this->queue)->status);

        $this->stopWorkers();
        $this->startWorker(static fn (Worker $worker) => $worker->registerWorkflow('times', static function (WorkflowContext $context): string {
            $now = $context->replayNow();
            $context->waitCondition(static fn (): bool => $now < new \DateTimeImmutable('2100-01-01'), 'early');

            return $now->format('Y');
        }));
        self::assertMatchesRegularExpression('/^\d{4}$/', $run->result(60));
    }

    /** @param array<string, mixed> $history */
    private function record(string $form, array $history): void
    {
        $records = getenv('DURABLE_WORKFLOW_RECORD_HISTORIES');
        if (is_string($records) && $records !== '') {
            file_put_contents($records.'/'.str_replace([', ', ' '], '-', $form).'.json', json_encode(['form' => $form, 'history' => $history], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES));
        }
    }

    private static function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
    }

    private function stopWorkers(): void
    {
        foreach ($this->workers as $worker) {
            posix_kill($worker, SIGKILL);
            pcntl_waitpid($worker, $status);
        }
        $this->workers = [];
    }

    /** @param callable(Worker): mixed $register */
    private function startWorker(callable $register, ?int $maxTasks = null): void
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid !== 0) {
            $this->workers[] = $pid;

            return;
        }
        try {
            do {
                $worker = new Worker(new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->queue);
                $register($worker);
                $worker->run(1, maxTasks: $maxTasks);
            } while ($maxTasks !== null);
        } catch (\Throwable $failure) {
            fwrite(STDERR, "{$failure}\n");
        }
        posix_kill(posix_getpid(), SIGKILL); // Without PHPUnit's own shutdown.
        throw new \LogicException('This process has ended.');
    }
}
