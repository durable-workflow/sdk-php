<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Model\WorkflowExecution;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * A run has a start input or a recorded value that its worker can't decode. The run stays open and says why it
 * stands still, and it goes on once a worker that can decode the value takes over. Each worker is its
 * own process, so the second one replays the run from the start.
 */
final class UndecodableHistoryTest extends TestCase
{
    private const VALUE = ['amount' => 5];

    private string $url;
    private string $id;
    /** @var list<int> */
    private array $workers = [];

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->url = $url;
        $this->id = 'undecodable-'.bin2hex(random_bytes(6));
    }

    protected function tearDown(): void
    {
        array_map($this->stop(...), $this->workers);
    }

    /** @return iterable<string, array{string, string}> */
    public static function values(): iterable
    {
        yield 'a signal' => ['signal', 'SignalReceived'];
        yield 'an update' => ['update', 'UpdateAccepted'];
        yield 'the result of an activity' => ['activity', 'ActivityCompleted'];
        yield 'the result of a child workflow' => ['child', 'ChildRunCompleted'];
    }

    #[DataProvider('values')]
    public function testARunSaysWhyItStandsStillAndGoesOnWithAWorkerThatCanDecode(string $value, string $event): void
    {
        $client = new Client($this->url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        if ($value === 'child') {
            $this->worker('leaf', ActivityResultKind::Map);
        }
        $first = $this->worker($value, ActivityResultKind::Long);
        $run = $client->startWorkflow('undecodable.'.$value, $this->id, $this->id);
        // The first task tells the Server which updates the run accepts.
        $waits = ['signal' => 'ConditionWaitOpened', 'update' => 'TimerScheduled', 'activity' => 'ActivityScheduled', 'child' => 'ChildWorkflowScheduled'][$value];
        $this->eventually(fn (): ?int => $this->sequence($client, $run, $waits), "The run doesn't wait yet");
        if ($value === 'signal') {
            $client->signalWorkflow($this->id, 'value', [self::VALUE]);
        } elseif ($value === 'update') {
            self::assertSame(self::VALUE, $client->updateWorkflow($this->id, 'value', [self::VALUE]));
        }

        $sequence = $this->eventually(fn (): ?int => $this->sequence($client, $run, $event), "{$event} isn't in the history");
        $recorded = $this->history($client, $run);
        $failure = $this->eventually(fn (): ?array => $client->workflowDiagnostics($this->id, $run->selectedRunId)['latest_workflow_task_failure'] ?? null,
            'The worker decoded the value');
        self::assertSame(['payload_type_mismatch', $sequence], [$failure['reason'], $failure['sequence']]);
        self::assertStringContainsString($event, $failure['message']);
        $seen = $client->describeWorkflow($this->id, $run->selectedRunId);
        self::assertSame('running', $seen->statusBucket);
        self::assertSame($failure['message'], $seen->raw['task_attention']['message'] ?? null, "The description doesn't say why the run stands still");
        self::assertNotEmpty($seen->raw['task_attention']['next_step']);
        self::assertContains($this->id, array_map(static fn (WorkflowExecution $one): string => $one->workflowId,
            $client->listWorkflows(taskAttention: true)->executions));

        $this->stop($first);
        $this->worker($value, ActivityResultKind::Map);
        self::assertSame(self::VALUE, $run->result(90, 0.2));
        $history = $this->history($client, $run);
        self::assertSame($recorded, array_slice($history, 0, count($recorded)));
        self::assertCount(1, array_keys(array_column($history, 'event_type'), $event));
    }

    public function testARunWhoseStartInputCantBeReadGoesOnWithAWorkerThatHasTheKey(): void
    {
        $key = static fn (string $name): PayloadProtection => new PayloadProtection([$name => str_repeat($name[0], 32)], $name);
        $client = new Client($this->url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client', payloadProtection: $key('used'));
        $first = $this->worker('input', ActivityResultKind::Map, $key('other'));
        $run = $client->startWorkflow('undecodable.input', $this->id, $this->id, [self::VALUE]);
        $failure = $this->eventually(fn (): ?array => $client->workflowDiagnostics($this->id, $run->selectedRunId)['latest_workflow_task_failure'] ?? null,
            'The worker read the input');
        self::assertSame('payload_type_mismatch', $failure['reason']);

        $this->stop($first);
        $this->worker('input', ActivityResultKind::Map, $key('used'));
        self::assertSame(self::VALUE, $run->result(90, 0.2));
    }

    /** @return list<array<string, mixed>> */
    private function history(Client $client, WorkflowHandle $run): array
    {
        $export = $client->exportWorkflowHistory($this->id, (string) $run->selectedRunId);

        return array_map(static fn (array $event): array => ['event_type' => $event['event_type'] ?? $event['type']] + $event,
            $export['history_events'] ?? $export['events']);
    }

    private function sequence(Client $client, WorkflowHandle $run, string $event): ?int
    {
        foreach ($this->history($client, $run) as $recorded) {
            if ($recorded['event_type'] === $event) {
                return $recorded['sequence'];
            }
        }

        return null;
    }

    /**
     * @template T
     * @param \Closure(): ?T $look
     * @return T
     */
    private function eventually(\Closure $look, string $otherwise): mixed
    {
        $deadline = hrtime(true) + 15_000_000_000;
        while (($found = $look()) === null) {
            self::assertLessThan($deadline, hrtime(true), $otherwise);
            usleep(100_000);
        }

        return $found;
    }

    private function worker(string $value, ActivityResultKind $kind, ?PayloadProtection $protection = null): int
    {
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid > 0) {
            return $this->workers[] = $pid;
        }
        $client = new Client($this->url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker', payloadProtection: $protection);
        $worker = new Worker($client, $value === 'leaf' ? $this->id.'-leaf' : $this->id);
        $worker->registerWorkflow('undecodable.'.$value, match ($value) {
            'input' => static fn (WorkflowContext $context, array $value): array => $value,
            'leaf' => static fn (WorkflowContext $context): array => self::VALUE,
            'signal' => static function (WorkflowContext $context) use ($kind): mixed {
                $context->waitCondition(static fn (): bool => $context->signals('value', $kind) !== [], 'value');

                return $context->signals('value', $kind)[0][0];
            },
            'update' => static function (WorkflowContext $context) use ($kind): mixed {
                $context->sleep(3);

                return $context->updates('value', $kind)[0][0];
            },
            'activity' => static fn (WorkflowContext $context): mixed => $context->activity('undecodable.activity', resultKind: $kind),
            'child' => static fn (WorkflowContext $context): mixed => $context->childWorkflow('undecodable.leaf', [],
                ['queue' => $context->workflowId.'-leaf'], resultKind: $kind),
        });
        if ($value === 'signal') {
            $worker->declareSignal('undecodable.signal', 'value', static function (array $value): void {});
        } elseif ($value === 'update') {
            $worker->registerUpdate('undecodable.update', 'value', static fn (QueryContext $context, mixed $value): mixed => $value);
        } elseif ($value === 'activity') {
            $worker->registerActivity('undecodable.activity', static fn (ActivityContext $context): array => self::VALUE);
        }
        $worker->run(1);
        exit(0);
    }

    private function stop(int $pid): void
    {
        if (!in_array($pid, $this->workers, true)) {
            return;
        }
        $this->workers = array_values(array_diff($this->workers, [$pid]));
        posix_kill($pid, SIGTERM);
        for ($tries = 0; $tries < 250; ++$tries) {
            if (pcntl_waitpid($pid, $status, WNOHANG) !== 0) {
                return;
            }
            usleep(20_000);
        }
        posix_kill($pid, SIGKILL);
        pcntl_waitpid($pid, $status);
    }
}
