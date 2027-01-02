<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Tests\Support\Registration;
use DurableWorkflow\Tests\Support\ReplayRegressionFixture;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * A workflow task carries every signal and update that arrived before it.
 * The worker answers each update, then the workflow goes on in the same task.
 */
final class AnsweredUpdatesTest extends TestCase
{
    private const SCOPE = 'scope-1';

    private Worker $worker;

    public function testEveryCallerGetsAnAnswerAndTheWorkflowGoesOn(): void
    {
        $history = [
            self::event('WorkflowStarted', []),
            self::event('ConditionWaitOpened', ['sequence' => 1, 'condition_wait_id' => 'wait-1', 'condition_key' => 'approved']),
            ...self::applied('one'), ...self::signal('approve'), ...self::applied('throw'), ...self::applied('unknown', 'missing'), ...self::applied('two'),
        ];
        $commands = $this->answer($history, static function (WorkflowContext $context): array {
            $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], 'approved');

            return array_column($context->updates('set'), 0);
        });

        self::assertSame(['complete_update', 'fail_update', 'fail_update', 'complete_update', 'resolve_condition_wait', 'complete_workflow'],
            array_column($commands, 'type'));
        self::assertSame(['one', 'throw', 'unknown', 'two'], array_column($commands, 'update_id'));
        self::assertSame('set one', self::decoded($commands[0]['result']));
        self::assertSame(['the handler threw', 'UnknownUpdate'], [$commands[1]['message'], $commands[2]['exception_type']]);
        self::assertSame(['one', 'throw', 'two'], self::decoded($commands[5]['result']));
    }

    /** The Server refuses a failure without a message, so the run would stand still. */
    public function testErrorsWithoutAMessageAreReportedByTheirType(): void
    {
        $commands = $this->answer([self::event('WorkflowStarted', []), ...self::applied('one', 'silent')], static function (WorkflowContext $context): never {
            throw new \DomainException();
        });

        self::assertSame([['fail_update', 'LogicException was thrown without a message.'], ['fail_workflow', 'DomainException was thrown without a message.']],
            array_map(static fn (array $command): array => [$command['type'], $command['message']], $commands));
    }

    public function testAnAnsweredUpdateIsNotAnsweredAgain(): void
    {
        $history = [
            self::event('WorkflowStarted', []), ...self::applied('one'), self::event('UpdateCompleted', ['update_id' => 'one']),
            self::event('TimerScheduled', ['sequence' => 1, 'delay_seconds' => 5, 'timer_id' => 'timer-1']),
            ...self::applied('two'),
        ];
        $commands = $this->answer($history, static function (WorkflowContext $context): void {
            $context->sleep(5);
        });

        self::assertSame([['complete_update', 'two']], array_map(static fn (array $command): array => [$command['type'], $command['update_id']], $commands));
    }

    /** The Server records an update before its handler runs, but the handler sees only what came before it. */
    public function testAHandlerSeesTheHistoryBeforeItsUpdate(): void
    {
        $workflow = static function (WorkflowContext $context): void {
            $context->waitCondition(static fn (): bool => false, 'never');
        };
        $open = [
            self::event('WorkflowStarted', []),
            self::event('ConditionWaitOpened', ['sequence' => 1, 'condition_wait_id' => 'wait-1', 'condition_key' => 'never']),
        ];
        $results = fn (array $history): array => array_map(
            static fn (array $command): string => self::decoded($command['result']), $this->answer($history, $workflow));

        self::assertSame([' and 0 signals'], $results([...$open, ...self::applied('one', 'before')]));
        self::assertSame([' and 0 signals', 'one and 1 signals'], $results([
            ...$open, ...self::applied('one', 'before'), ...self::signal('tell'), ...self::applied('two', 'before'), ...self::signal('late'),
        ]));
    }

    public function testAScopeIsCancelledOnce(): void
    {
        $history = [
            self::event('WorkflowStarted', []),
            self::event('CancellationScopeOpened', ['schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-1',
                'sequence' => 1, 'scope_id' => self::SCOPE, 'parent_scope_id' => 'root', 'shield_parent' => false]),
            self::event('TimerScheduled', ['sequence' => 2, 'delay_seconds' => 60, 'timer_id' => 'timer-1', 'cancellation_scope_id' => self::SCOPE]),
            ...self::applied('one', 'stop'), ...self::applied('two', 'stop'),
        ];
        $commands = $this->answer($history, static function (WorkflowContext $context): string {
            try {
                $context->cancellationScope(static fn (CancellationScope $scope) => $context->sleep(60));
            } catch (WorkflowCancelled) {
                return 'cancelled';
            }

            return 'slept';
        });

        // The Server delivers the cancellation in the next task, so the workflow waits for it.
        self::assertSame(['request_scope_cancellation', 'complete_update', 'complete_update'], array_column($commands, 'type'));

        $recorded = json_decode((string) file_get_contents(__DIR__.'/fixtures/committed-scope-delivery.json'), true)['unshielded'];
        $history = array_slice($recorded['history'], 0, 5);
        foreach ([...self::applied('one', 'stop'), ...self::applied('two', 'stop')] as $event) {
            $history[] = [...end($history), 'id' => 'event-'.count($history), 'sequence' => count($history) + 1, ...$event];
        }
        [$answers, $requested] = (new \ReflectionMethod($this->worker, 'answerUpdates'))->invoke(
            $this->worker, 'answers', $history, ['run_id' => $recorded['task']['run_id']],
        );
        self::assertSame([['complete_update', 'complete_update'], false], [
            array_column($answers, 'type'), $requested,
        ], 'That scope is being cancelled already.');
    }

    /** The Server refuses a whole task for a NUL in the reason. That text can come from the caller of the update. */
    public function testAReasonWithANulFailsOnlyItsUpdate(): void
    {
        $commands = $this->answer([
            self::event('WorkflowStarted', []),
            self::event('CancellationScopeOpened', ['schema' => 'durable-workflow.cancellation-scope/v1', 'workflow_run_id' => 'run-1',
                'sequence' => 1, 'scope_id' => self::SCOPE, 'parent_scope_id' => 'root', 'shield_parent' => false]),
            self::event('TimerScheduled', ['sequence' => 2, 'delay_seconds' => 60, 'timer_id' => 'timer-1', 'cancellation_scope_id' => self::SCOPE]),
            ...self::applied("a\0b", 'stop'), ...self::applied('two'),
        ], static fn (WorkflowContext $context): mixed => $context->cancellationScope(static fn () => $context->sleep(60)));

        self::assertSame(['fail_update', 'complete_update'], array_column($commands, 'type'));
        self::assertStringContainsString('without NUL', $commands[0]['message']);
    }

    /** sdk-php#914: the delivery comes first, and the task goes on if no update cancels a scope. */
    public function testAnUpdateThatCancelsAScopeWaitsForAPreparedDelivery(): void
    {
        $fixture = json_decode((string) file_get_contents(__DIR__.'/fixtures/replay-regressions/update-before-a-prepared-delivery.json'), true);
        $recorded = $fixture['history'];
        $delivered = array_pop($recorded);
        $stopped = array_pop($recorded);
        self::assertSame('ActivityCancellationAcknowledged', $stopped['event_type']);
        $ping = array_map(static fn (array $event): array => [...$stopped, 'id' => 'ping-'.$event['event_type'], ...$event], self::applied('two', 'ping'));
        $answers = static function (array ...$history) use ($fixture): array {
            foreach ($history as $index => &$event) {
                $event = ['sequence' => $index + 1] + $event;
            }
            unset($event);

            return array_map(static fn (array $command): array => [$command['type'], $command['update_id'] ?? null],
                ReplayRegressionFixture::answerAnUpdateAfterADelivery($fixture, $history));
        };
        $stop = array_values(array_filter($recorded, static fn (array $event): bool => $event['event_type'] === 'UpdateApplied'))[0]['payload']['update_id'];

        self::assertSame([['request_scope_cancellation', $stop], ['complete_update', $stop], ['complete_update', 'two']],
            $answers(...$recorded, ...[$stopped], ...$ping, ...[$delivered]), 'Both after the delivery.');
        self::assertSame([], $answers(...$recorded), 'The activity still stops, so the task goes back and the update stays open (sdk-php#944).');
        self::assertSame([['complete_update', 'two']], $answers(...$recorded, ...$ping), 'The other update is answered.');

        $withoutStop = array_filter($recorded, static fn (array $event): bool => !str_starts_with($event['event_type'], 'Update'));
        self::assertSame([['complete_update', 'two'], ['start_timer', null]],
            $answers(...array_values($withoutStop), ...[$stopped], ...$ping, ...[$delivered]), 'The workflow goes on in the same task.');
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>> the commands of the one completion
     */
    private function answer(array $history, \Closure $workflow): array
    {
        $task = [
            'task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'workflow_id' => 'workflow-1',
            'run_id' => 'run-1', 'workflow_type' => 'answers', 'payload_codec' => 'avro', 'arguments' => (new AvroPayloadCodec())->envelope([]),
            'history_events' => array_map(static fn (int $index, array $event): array => ['id' => 'event-'.$index, 'sequence' => $index + 1, 'namespace' => 'default', ...$event],
                array_keys($history), $history),
        ];
        $transport = new class ($task) implements BoundedTransport {
            /** @var list<array<string, mixed>> */
            public array $completions = [];
            /** @var list<array<string, mixed>> */
            public array $failures = [];

            /** @param array<string, mixed>|null $task */
            public function __construct(private ?array $task)
            {
            }

            public function supportsBoundedRequests(): bool
            {
                return true;
            }

            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                return $this->sendBounded($method, $uri, $headers, $body, 0);
            }

            public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
            {
                if (str_ends_with($uri, '/workflow-tasks/poll') && $this->task !== null) {
                    [$task, $this->task] = [$this->task, null];

                    return ['poll_status' => 'leased', 'task' => $task];
                }
                if (str_ends_with($uri, '/complete')) {
                    $this->completions[] = $body;

                    return ['completed' => true];
                }
                if (str_ends_with($uri, '/fail')) {
                    $this->failures[] = $body['failure'];

                    return ['failed' => true, 'recorded' => true];
                }
                if (str_ends_with($uri, '/heartbeat')) {
                    return ['task_id' => 'task-1', 'lease_owner' => 'worker-1', 'workflow_task_attempt' => 1, 'renewed' => true];
                }
                if (str_ends_with($uri, '/register')) {
                    return Registration::accepted(['server_capabilities' => []]);
                }

                return str_ends_with($uri, '/cluster/info')
                    ? ['version' => '3.85.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => ['cooperative_cancellation' => true]]]
                    : ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }
        };
        $worker = $this->worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            activityProcesses: true);
        $worker->registerWorkflow('answers', $workflow);
        $worker->registerUpdate('answers', 'set', static function (QueryContext $context, string $value): string {
            return $value === 'throw' ? throw new \RuntimeException('the handler threw') : 'set '.$value;
        });
        $worker->registerUpdate('answers', 'before', static fn (QueryContext $context, string $value): string => implode(',',
            array_map(static fn (array $event): string => $event['payload']['update_id'], $context->events('UpdateApplied')))
            .' and '.count($context->events('SignalApplied')).' signals');
        $worker->registerUpdate('answers', 'silent', static function (QueryContext $context, string $value): never {
            throw new \LogicException();
        });
        $worker->registerUpdate('answers', 'stop', static function (QueryContext $context, string $value): void {
            $requested = $context->events('CancellationScopeRequested')[0]['payload']['scope_id'] ?? null;
            $context->requestScopeCancellation($requested ?? (string) $context->cancellationScopeId(), $value);
        });
        $worker->run(0);
        self::assertCount(1, $transport->completions, json_encode($transport->failures));

        return $transport->completions[0]['commands'];
    }

    /** @return list<array<string, mixed>> */
    private static function applied(string $value, string $name = 'set'): array
    {
        $payload = ['update_id' => $value, 'update_name' => $name, 'arguments' => (new AvroPayloadCodec())->envelope([$value])];

        return [self::event('UpdateAccepted', $payload), self::event('UpdateApplied', $payload)];
    }

    /** @return list<array<string, mixed>> */
    private static function signal(string $name): array
    {
        $payload = ['signal_id' => $name, 'signal_name' => $name];

        return [self::event('SignalReceived', $payload), self::event('SignalApplied', $payload)];
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private static function event(string $type, array $payload): array
    {
        return ['event_type' => $type, 'payload' => $payload, 'workflow_task_id' => 'task-1'];
    }

    /** @param array<string, mixed> $envelope */
    private static function decoded(array $envelope): mixed
    {
        return (new AvroPayloadCodec())->decodeEnvelope($envelope);
    }
}
