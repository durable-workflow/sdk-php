<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use PHPUnit\Framework\TestCase;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use WeakReference;

/**
 * A replay leaves nothing behind, whatever the workflow waits for. PHP's garbage
 * collector can't free a Fiber that is reachable from the value it suspended with,
 * or from an error that waits for a `finally` block. So the worker kept the history
 * of such a workflow for good.
 */
final class WorkflowFiberMemoryTest extends TestCase
{
    /** @param Closure(WorkflowContext): mixed $workflow
     * @param list<array<string, mixed>> $history
     */
    #[DataProvider('waits')]
    public function testAReplayIsFreedWhateverItWaitsFor(Closure $workflow, array $history = []): void
    {
        /** @var list<WeakReference<WorkflowContext>> $contexts */
        $contexts = [];
        $handler = static function (WorkflowContext $context) use ($workflow, &$contexts): mixed {
            $contexts[] = WeakReference::create($context);

            return $workflow($context);
        };
        // PHP's own default. With it, an error keeps the arguments of every call in its trace.
        $ignored = ini_set('zend.exception_ignore_args', '0');
        $replayer = new Replayer(new AvroPayloadCodec());
        for ($replay = 0; $replay < 5; ++$replay) {
            try {
                $replayer->replay($handler, $history, [], 'php-workers', ['run_id' => 'run-1'],
                    localActivityExecutor: static fn (): array => ['status' => 'completed', 'result' => null]);
            } catch (\DomainException) {
                // The failed run.
            }
        }
        ini_set('zend.exception_ignore_args', (string) $ignored);
        unset($replayer);
        gc_collect_cycles();

        self::assertCount(5, $contexts);
        self::assertSame(0, count(array_filter($contexts, static fn (WeakReference $context): bool => $context->get() !== null)));
    }

    /** @return iterable<string, array{0: Closure(WorkflowContext): mixed, 1?: list<array<string, mixed>>}> */
    public static function waits(): iterable
    {
        $signalled = static fn (WorkflowContext $context): Closure => static fn (): bool => $context->signals('go') !== [];
        $updated = static fn (WorkflowContext $context): Closure => static fn (): bool => $context->updates('go') !== [];
        yield 'signal condition' => [static fn (WorkflowContext $context): bool => $context->waitCondition($signalled($context), 'go')];
        yield 'signal condition with a timeout' => [static fn (WorkflowContext $context): bool => $context->waitCondition($signalled($context), 'go', 30)];
        yield 'update condition' => [static fn (WorkflowContext $context): bool => $context->waitCondition($updated($context), 'go')];
        yield 'condition without the context' => [static fn (WorkflowContext $context): bool => $context->waitCondition(static fn (): bool => false, 'go')];
        yield 'activity' => [static fn (WorkflowContext $context): mixed => $context->activity('work', [])];
        yield 'timer' => [static fn (WorkflowContext $context) => $context->sleep(30)];
        yield 'child' => [static fn (WorkflowContext $context): mixed => $context->childWorkflow('child', [])];
        yield 'started child' => [static fn (WorkflowContext $context): mixed => $context->awaitChildWorkflow($context->startChildWorkflow('child', []))];
        yield 'group' => [static fn (WorkflowContext $context): array => $context->all([
            $context->deferActivity('work'), $context->deferCondition($signalled($context), 'go')])];
        yield 'group of closures' => [static fn (WorkflowContext $context): array => $context->all([
            static fn () => $context->activity('work', []), static fn () => $context->sleep(30)])];
        yield 'selection' => [static fn (WorkflowContext $context): mixed => $context->select([
            'work' => $context->deferActivity('work'), 'go' => $context->deferCondition($signalled($context), 'go')])];
        yield 'selection of closures' => [static fn (WorkflowContext $context): mixed => $context->select([
            'work' => static fn () => $context->activity('work', []), 'late' => static fn () => $context->sleep(30)])];
        yield 'side effect, then a condition' => [static function (WorkflowContext $context) use ($signalled): void {
            $context->sideEffect(static fn (): string => $context->runId);
            $context->waitCondition($signalled($context), 'go');
        }];
        yield 'local activity, then a condition' => [static function (WorkflowContext $context) use ($signalled): void {
            $context->localActivity('work', []);
            $context->waitCondition($signalled($context), 'go');
        }];
        yield 'signal to another workflow' => [static fn (WorkflowContext $context): mixed => $context->signalExternalWorkflow('other', 'go')];
        yield 'search attributes, then a condition' => [static function (WorkflowContext $context) use ($signalled): void {
            $context->upsertSearchAttributes(['state' => 'waiting']);
            $context->waitCondition($signalled($context), 'go');
        }];
        yield 'new cancellation scope' => [static fn (WorkflowContext $context): mixed => $context->cancellationScope(
            static fn (): bool => $context->waitCondition($signalled($context), 'go'))];
        yield 'condition in a cancellation scope' => [static fn (WorkflowContext $context): mixed => $context->cancellationScope(
            static fn (): bool => $context->waitCondition($signalled($context), 'go')),
            [['id' => 'event-2', 'sequence' => 2, 'namespace' => 'tenant'] + self::event('CancellationScopeOpened', [
                'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-1', 'sequence' => 1,
                'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false])]];
        $race = static fn (WorkflowContext $context): mixed => $context->select([
            'slow' => $context->deferActivity('slow'), 'fast' => $context->deferActivity('fast')]);
        yield 'handle of a selection that has a winner' => [
            static fn (WorkflowContext $context): mixed => $race($context)->handles['slow']->await(), self::selected($race)];
        yield 'cancelled handle of a selection' => [
            static fn (WorkflowContext $context) => $race($context)->handles['slow']->cancel(), self::selected($race)];
        yield 'continue as new' => [static fn (WorkflowContext $context) => $context->continueAsNew([])];
        yield 'completed run' => [static fn (WorkflowContext $context): int => 1];
        yield 'failed run' => [static fn (WorkflowContext $context) => throw new \DomainException('failed')];
        yield 'exception thrown into the run, then a condition' => [static function (WorkflowContext $context) use ($signalled): void {
            try {
                $context->activity('work', []);
                self::fail('The recorded failure was not delivered.');
            } catch (ActivityFailed) {
                $context->waitCondition($signalled($context), 'go');
            }
        }, [self::event('ActivityFailed', ['sequence' => 1, 'activity_type' => 'work', 'message' => 'broken'])]];
        yield 'cancellation thrown into a condition, then a condition' => [static function (WorkflowContext $context) use ($signalled): void {
            try {
                $context->waitCondition($signalled($context), 'go');
                self::fail('The recorded cancellation was not delivered.');
            } catch (WorkflowCancelled) {
                $context->waitCondition($signalled($context), 'cleanup');
            }
        }, self::cancelledAtACondition()];
        yield 'unfinished finally block' => [static function (WorkflowContext $context) use ($signalled): void {
            try {
                $context->waitCondition($signalled($context), 'go');
            } finally {
                $context->activity('cleanup', []);
            }
        }];
        $failing = static fn (WorkflowContext $context) => throw new \DomainException('failed');
        yield 'error that waits for a finally block' => [static function (WorkflowContext $context) use ($failing): void {
            try {
                $failing($context);
            } finally {
                $context->activity('cleanup', []);
            }
        }];
        yield 'error that waits for a finally block in a later task' => [static function (WorkflowContext $context) use ($failing): void {
            try {
                $context->activity('work', []);
                $failing($context);
            } finally {
                $context->activity('cleanup', []);
            }
        }, [self::event('ActivityCompleted', ['sequence' => 1, 'activity_type' => 'work', 'result' => (new AvroPayloadCodec())->envelope(1)])]];
    }

    /** The garbage collector comes late, so the history of a finished replay must not wait for it. */
    public function testTheFiberEndsWithTheReplay(): void
    {
        $fiber = null;
        $replayer = new Replayer(new AvroPayloadCodec());
        gc_disable();
        try {
            $replayer->replay(static function (WorkflowContext $context) use (&$fiber): void {
                $fiber = WeakReference::create(\Fiber::getCurrent());
                $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go');
            }, [], [], 'php-workers', ['run_id' => 'run-1']);

            self::assertNotNull($fiber);
            self::assertNull($fiber->get());
        } finally {
            gc_enable();
        }
    }

    /** @param Closure(int): void $task */
    #[DataProvider('workloads')]
    public function testMemoryStaysLevel(Closure $task): void
    {
        for ($warmUp = 0; $warmUp < 20; ++$warmUp) {
            $task($warmUp);
        }
        gc_collect_cycles();
        $before = memory_get_usage();
        for ($number = 20; $number < 220; ++$number) {
            $task($number);
        }
        gc_collect_cycles();

        self::assertLessThan(262_144, memory_get_usage() - $before);
    }

    /** @return iterable<string, array{Closure(int): void}> */
    public static function workloads(): iterable
    {
        $codec = new AvroPayloadCodec();
        $workflow = static fn (WorkflowContext $context): bool => $context->waitCondition(
            static fn (): bool => $context->signals('go') !== [], 'go');
        $updates = array_map(static fn (int $number): array => self::event('UpdateApplied', ['update_id' => 'update-'.$number,
            'update_name' => 'add', 'arguments' => $codec->envelope([str_repeat('x', 100)])]), range(1, 200));
        $replayer = new Replayer($codec);
        yield 'many tasks of one long run' => [static function () use ($replayer, $workflow, $updates): void {
            $replayer->replay($workflow, $updates, [], 'php-workers', ['run_id' => 'run-1']);
        }];
        $other = new Replayer($codec);
        yield 'many short runs' => [static function (int $number) use ($other, $workflow, $codec): void {
            $other->replay($workflow, [self::event('UpdateApplied', ['update_id' => 'update-'.$number, 'update_name' => 'add',
                'arguments' => $codec->envelope([str_repeat('x', 5_000)])])], [], 'php-workers', ['run_id' => 'run-'.$number]);
        }];
    }

    /** @return iterable<string, array{int}> */
    public static function cachedRuns(): iterable
    {
        yield 'only garbage' => [1];
        yield 'every run in the cache' => [100];
    }

    /** Nobody calls the garbage collector here, and the runs stay open. */
    #[DataProvider('cachedRuns')]
    #[RunInSeparateProcess]
    public function testAWorkerKeepsWithinItsMemory(int $cachedRuns): void
    {
        $task = 0;
        $progress = str_repeat('x', 10_000);
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$task, $progress): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                ++$task;
                $history = [['id' => 'opened', 'sequence' => 1, 'namespace' => 'default'] + self::event('CancellationScopeOpened', [
                    'schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => "run-{$task}", 'sequence' => 1,
                    'scope_id' => 'scope-one', 'parent_scope_id' => 'root', 'shield_parent' => false])];
                for ($heartbeat = 2; $heartbeat <= 200; ++$heartbeat) {
                    $history[] = ['id' => "heartbeat-{$heartbeat}", 'sequence' => $heartbeat, 'namespace' => 'default'] + self::event('ActivityHeartbeatRecorded', [
                        'activity_execution_id' => 'slow', 'sequence' => 2, 'progress' => $progress.$heartbeat]);
                }

                return ['poll_status' => 'leased', 'task' => ['task_id' => "task-{$task}", 'workflow_task_attempt' => 1, 'lease_owner' => 'worker',
                    'workflow_id' => "order-{$task}", 'run_id' => "run-{$task}", 'workflow_type' => 'order', 'payload_codec' => 'avro',
                    'arguments' => (new AvroPayloadCodec())->envelope([]), 'history_events' => $history]];
            }
            if (str_ends_with($uri, '/complete')) {
                return ['task_id' => "task-{$task}", 'workflow_task_attempt' => 1, 'completed' => true, 'outcome' => 'completed',
                    'run_status' => 'waiting', 'created_task_ids' => []];
            }
            if (str_ends_with($uri, '/heartbeat')) {
                return ['task_id' => "task-{$task}", 'workflow_task_attempt' => 1, 'lease_owner' => 'worker', 'renewed' => true, 'reason' => null];
            }

            return str_ends_with($uri, '/cluster/info') ? ['version' => '3.85.0'] : ['registered' => true, 'worker_id' => 'worker',
                'task_queue' => 'orders', 'namespace' => 'default', 'task' => null, 'poll_status' => 'empty'];
        });
        $worker = new Worker(new Client('https://server.invalid', transport: $transport), 'orders', workerId: 'worker', stickyCacheCapacity: $cachedRuns);
        $worker->registerWorkflow('order', static fn (WorkflowContext $context): mixed => $context->cancellationScope(
            static fn (): bool => $context->waitCondition(static fn (): bool => $context->signals('go') !== [], 'go')));
        $worker->declareSignal('order', 'go');
        gc_collect_cycles();
        $before = memory_get_usage();
        // Not in the suite's own process: PHP refuses a limit below what earlier tests still hold.
        self::assertNotFalse(ini_set('memory_limit', (string) (2 * ($before + 16 * 1048576))));
        $most = 0;
        while ($task < 40) {
            $worker->tick(0);
            $most = max($most, memory_get_usage() - $before);
        }

        self::assertContains('/complete', array_map(static fn (array $request): string => strrchr($request['uri'], '/'), $transport->requests));
        self::assertLessThan(40 * 1048576, $most, 'Each history takes 2 MB.');
    }

    public function testWorkflowsSuspendInOnePlaceOnly(): void
    {
        $found = [];
        foreach (new RecursiveIteratorIterator(new RecursiveDirectoryIterator(dirname(__DIR__).'/src')) as $file) {
            if (!$file->isFile() || $file->getExtension() !== 'php') {
                continue;
            }
            $code = php_strip_whitespace($file->getPathname());
            if (preg_match_all('/Fiber\s*::\s*suspend\s*\(([^;]*);/', $code, $matches) > 0) {
                foreach ($matches[1] as $arguments) {
                    $found[$file->getBasename()][] = $arguments;
                }
            }
        }
        ksort($found);

        self::assertSame([
            'PendingQuestion.php' => [')'], // never around a workflow
            'WorkflowFiberSuspension.php' => ['$command)'],
        ], $found, 'Suspend with WorkflowFiberSuspension::suspend(), which ends the `finally` blocks of a finished replay.');
    }

    /** @param Closure(WorkflowContext): mixed $race
     * @return list<array<string, mixed>>
     */
    private static function selected(Closure $race): array
    {
        $codec = new AvroPayloadCodec();
        $commands = (new Replayer($codec))->replay($race, [], [], 'php-workers', ['run_id' => 'run-1'])->commands;
        $history = [];
        foreach ($commands as $index => $command) {
            $history[] = self::event('ActivityScheduled', [...$command, 'sequence' => 1 + $index,
                'activity_execution_id' => $index === 0 ? 'slow-work' : 'fast-work']);
        }
        $history[] = ['id' => 'fast-completed'] + self::event('ActivityCompleted', [...$commands[1], 'sequence' => 2,
            'activity_type' => 'fast', 'result' => $codec->envelope('done')]);
        $history[] = self::event('SelectionResolved', [
            'selection_group_id' => 'select-calls:1:2', 'selection_group_base_sequence' => 1,
            'selection_group_size' => 2, 'member_key' => 'fast', 'member_index' => 1,
            'member_base_sequence' => 2, 'member_size' => 1, 'operation_kind' => 'activity',
            'operation_identity' => 'fast-work', 'outcome' => 'completed',
            'resolution_event_id' => 'fast-completed', 'resolution_event_type' => 'ActivityCompleted',
        ]);

        return $history;
    }

    /** @return list<array<string, mixed>> */
    private static function cancelledAtACondition(): array
    {
        $snapshot = json_decode((string) file_get_contents(__DIR__.'/fixtures/cooperative-cancellation-context.json'),
            true, flags: JSON_THROW_ON_ERROR);

        return [
            self::event('CooperativeCancellationRequested', ['workflow_run_id' => 'run-1', 'workflow_instance_id' => 'child-instance',
                'workflow_command_id' => 'request-1', 'cleanup_deadline_at' => '2026-10-01T00:00:30.123456Z',
                'reason' => 'maintenance', 'cancellation' => $snapshot]),
            self::event('CooperativeCancellationDelivered', ['workflow_run_id' => 'run-1', 'workflow_command_id' => 'request-1',
                'sequence' => 1, 'call_kind' => 'condition', 'cancellation' => $snapshot]),
        ];
    }

    /** @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(string $type, array $payload): array
    {
        return ['event_type' => $type, 'recorded_at' => '2026-10-01T00:00:08Z', 'timestamp' => '2026-10-01T00:00:08Z', 'payload' => $payload];
    }
}
