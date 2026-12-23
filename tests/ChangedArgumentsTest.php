<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Testing\WorkerTestHarness;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ArgumentComparison;
use DurableWorkflow\Worker\ChangedArguments;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** A replay test reports a step whose arguments changed (.github#879). */
final class ChangedArgumentsTest extends TestCase
{
    private AvroPayloadCodec $codec;

    protected function setUp(): void
    {
        $this->codec = new AvroPayloadCodec();
    }

    /**
     * A copy of conformance/argument-comparison/cases-v1.json in durable-workflow/.github.
     *
     * @return iterable<string, array{array{recorded_blob: string, current_blob: string, differences: list<string>}}>
     */
    public static function cases(): iterable
    {
        $file = json_decode((string) file_get_contents(__DIR__.'/fixtures/shared/argument-comparison-cases.json'), true, flags: JSON_THROW_ON_ERROR);
        foreach ($file['cases'] as $case) {
            yield $case['name'] => [$case];
        }
    }

    /** @param array{recorded_blob: string, current_blob: string, differences: list<string>} $case */
    #[DataProvider('cases')]
    public function testArgumentsCountAsChangedLikeInEveryOtherSdk(array $case): void
    {
        foreach ([[$case['recorded_blob'], $case['current_blob']], [$case['current_blob'], $case['recorded_blob']]] as [$recorded, $current]) {
            self::assertSame($case['differences'], array_column(ArgumentComparison::between($recorded, $current)->differences, 'path'));
        }
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function steps(): iterable
    {
        yield 'completed activity' => [false, true];
        yield 'open activity' => [false, false];
        yield 'completed local activity' => [true, true];
    }

    #[DataProvider('steps')]
    public function testAChangedArgumentFailsTheReplay(bool $local, bool $resolved): void
    {
        $history = $this->history(['order' => 'o-1', 'amount' => 4200], $local, $resolved);
        (new Replayer($this->codec))->replay(self::charge(4200, $local), $history, [], 'orders');
        try {
            (new Replayer($this->codec))->replay(self::charge(0, $local), $history, [], 'orders');
            self::fail('The replay must fail.');
        } catch (NonDeterministicWorkflow $error) {
            $kind = $local ? 'local activity' : 'activity';
            self::assertSame(['activity_identity_mismatch', 1], [$error->reason, $error->sequence]);
            self::assertStringContainsString("The arguments of {$kind} \"charge\" (step 1) differ from the recorded ones (recorded -> now):\n"
                ."  [0].amount: 4200 -> 0\n", $error->getMessage());
            self::assertStringContainsString("acceptChangedArguments: ['charge']", $error->getMessage());
            self::assertSame('ChangedArgumentsTest.php', $error->workflowSource()['file'] ?? null);
        }
    }

    public function testAnAcceptedChangeReplays(): void
    {
        $history = $this->history(['order' => 'o-1', 'amount' => 4200]);
        $result = (new Replayer($this->codec))->replay(self::charge(0), $history, [], 'orders', acceptChangedArguments: ['charge']);
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));

        $this->expectException(NonDeterministicWorkflow::class);
        (new Replayer($this->codec))->replay(self::charge(0), $history, [], 'orders', acceptChangedArguments: ['refund']);
    }

    public function testTheSameMeaningIsNoChange(): void
    {
        $history = $this->history(['note' => null, 'amount' => 4200.0, 'order' => 'o-1']);
        $result = (new Replayer($this->codec))->replay(self::charge(4200), $history, [], 'orders');
        self::assertSame([], $result->argumentsNotCompared);
    }

    public function testUnreadableArgumentsAreNamedAndDoNotFailTheReplay(): void
    {
        $history = $this->history([]);
        $history[1]['payload']['activity']['arguments'] = ['codec' => 'avro', 'external_storage' => ['uri' => 'payload://1']];
        $result = (new Replayer($this->codec))->replay(self::charge(4200), $history, [], 'orders');
        self::assertSame(['complete_workflow'], array_column($result->commands, 'type'));
        self::assertCount(1, $result->argumentsNotCompared);
        self::assertStringStartsWith('activity "charge" (step 1): ', $result->argumentsNotCompared[0]);
    }

    public function testAParallelMemberIsCompared(): void
    {
        $workflow = static fn (int $second): Closure => static fn (WorkflowContext $context): array => $context->all([
            $context->deferActivity('charge', [1]), $context->deferActivity('charge', [$second]),
        ]);
        $history = [['event_type' => 'WorkflowStarted', 'payload' => []]];
        foreach ((new Replayer($this->codec))->replay($workflow(2), [], [], 'orders')->commands as $offset => $command) {
            $group = array_intersect_key($command, array_flip(['parallel_group_id', 'parallel_group_kind', 'parallel_group_mode',
                'parallel_group_base_sequence', 'parallel_group_size', 'parallel_group_index', 'parallel_group_path']));
            $history[] = ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => $offset + 1, 'activity_type' => 'charge',
                'activity' => ['type' => 'charge', 'arguments' => $command['arguments']]] + $group];
        }
        (new Replayer($this->codec))->replay($workflow(2), $history, [], 'orders');
        $this->expectExceptionMessage('The arguments of activity "charge" (step 2) differ from the recorded ones (recorded -> now):');
        (new Replayer($this->codec))->replay($workflow(3), $history, [], 'orders');
    }

    public function testASignalToAnotherWorkflowIsComparedByTheSameRules(): void
    {
        $workflow = static fn (mixed $amount): Closure => static fn (WorkflowContext $context): mixed
            => $context->signalExternalWorkflow('order-1', 'pay', [$amount])->outcome->value;
        $request = ['sequence' => 1, 'target_workflow_instance_id' => 'order-1', 'signal_name' => 'pay',
            'arguments' => $this->codec->envelope([4200])];
        $history = [['event_type' => 'ExternalSignalRequested', 'payload' => $request]];

        (new Replayer($this->codec))->replay($workflow(4200.0), $history, [], 'orders');
        (new Replayer($this->codec))->replay($workflow(0), $history, [], 'orders', acceptChangedArguments: ['pay']);
        $this->expectExceptionMessage("The arguments of signal \"pay\" (step 1) differ from the recorded ones (recorded -> now):\n  [0]: 4200 -> 0\n");
        (new Replayer($this->codec))->replay($workflow(0), $history, [], 'orders');
    }

    public function testTheTestHarnessComparesToo(): void
    {
        $worker = new Worker(new Client('http://server.test', transport: FakeTransport::forWorker()), 'orders');
        $worker->registerWorkflow('order', self::charge(0));
        $harness = new WorkerTestHarness($worker);
        $history = $this->history(['order' => 'o-1', 'amount' => 4200]);
        $harness->runWorkflow('order', history: $history, acceptChangedArguments: ['charge']);
        $this->expectExceptionMessage('[0].amount: 4200 -> 0');
        $harness->runWorkflow('order', history: $history);
    }

    /** @return iterable<string, array{ChangedArguments}> */
    public static function settings(): iterable
    {
        foreach (ChangedArguments::cases() as $setting) {
            yield $setting->value => [$setting];
        }
    }

    #[DataProvider('settings')]
    public function testARunningWorkerFollowsItsSetting(ChangedArguments $setting): void
    {
        $polls = 0;
        $reports = [];
        $worker = null;
        $history = $this->history(['order' => 'o-1', 'amount' => 4200]);
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$polls, &$reports, &$worker, $history): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if (++$polls > 2) {
                    $worker?->requestShutdown();

                    return ['task' => null, 'poll_status' => 'empty'];
                }

                return ['poll_status' => 'leased', 'task' => ['task_id' => 'task', 'workflow_task_attempt' => 1, 'workflow_id' => 'order-1',
                    'run_id' => 'run-1', 'workflow_type' => 'order', 'lease_owner' => 'worker-1', 'payload_codec' => 'avro', 'history_events' => $history]];
            }
            if (preg_match('#/workflow-tasks/task/(complete|fail)$#', $uri, $match) === 1) {
                $reports[] = [$match[1], $body['failure'] ?? []];

                return $match[1] === 'complete' ? ['completed' => true] : ['failed' => true];
            }

            return ['registered' => true, 'heartbeat_interval_seconds' => 30, 'acknowledged' => true, 'worker_id' => 'worker-1',
                'task_id' => 'task', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
        });
        $logger = new class extends AbstractLogger {
            /** @var list<string> */
            public array $warnings = [];

            /** @param array<mixed> $context */
            public function log($level, string|\Stringable $message, array $context = []): void
            {
                if (str_contains((string) $message, 'the arguments of')) {
                    $this->warnings[] = (string) $message;
                }
            }
        };
        $worker = new Worker(new Client('http://server.test', transport: $transport), 'orders', workerId: 'worker-1', logger: $logger,
            changedArguments: $setting);
        $worker->registerWorkflow('order', self::charge(0));
        $worker->run(0);

        self::assertCount(2, $reports);
        if ($setting === ChangedArguments::Block) {
            self::assertSame(['fail', 'fail'], array_column($reports, 0));
            self::assertSame('activity_identity_mismatch', $reports[0][1]['reason'] ?? null);
            self::assertStringContainsString('The arguments of activity "charge" (step 1) differ from the recorded ones at [0].amount.', $reports[0][1]['message']);
            self::assertStringNotContainsString('4200', $reports[0][1]['message']);
        } else {
            self::assertSame(['complete', 'complete'], array_column($reports, 0));
        }
        self::assertSame($setting === ChangedArguments::Warn
            ? ['Workflow order-1, run run-1: the arguments of activity "charge" (step 1) differ from the recorded ones at [0].amount. '
                .'The run goes on with the recorded result.'] : [], $logger->warnings);
    }

    private static function charge(int $amount, bool $local = false): Closure
    {
        return static function (WorkflowContext $context) use ($amount, $local): mixed {
            $arguments = [['order' => 'o-1', 'amount' => $amount]];

            return $local ? $context->localActivity('charge', $arguments) : $context->activity('charge', $arguments);
        };
    }

    /**
     * @param array<string, mixed> $argument
     * @return list<array<string, mixed>>
     */
    private function history(array $argument, bool $local = false, bool $resolved = true): array
    {
        $activity = ['sequence' => 1, 'activity_type' => 'charge', 'activity' => ['id' => 'activity-1', 'type' => 'charge',
            'arguments' => $this->codec->envelope([$argument])]] + ($local ? ['execution_mode' => 'local', 'local_activity' => true] : []);
        $history = [
            ['event_type' => 'WorkflowStarted', 'payload' => []],
            ['event_type' => 'ActivityScheduled', 'payload' => $activity],
            ['event_type' => 'ActivityCompleted', 'payload' => $activity + ['result' => $this->codec->envelope('paid')]],
        ];

        return $resolved ? $history : array_slice($history, 0, 2);
    }
}
