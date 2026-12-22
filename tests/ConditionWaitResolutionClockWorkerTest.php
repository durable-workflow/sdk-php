<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\CancellationDelivery;
use DurableWorkflow\Worker\CancellationScopeDeliveryIntent;
use DurableWorkflow\Worker\CancellationScopeOpening;
use DurableWorkflow\Worker\ConditionWaitDefinition;
use DurableWorkflow\Worker\ConditionWaitResolutionClock;
use DurableWorkflow\Worker\CooperativeCancellationObserved;
use DurableWorkflow\Worker\PreparedLocalActivityCall;
use DurableWorkflow\Worker\PreparedLocalActivityGroup;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\WorkflowContext;
use LogicException;
use PHPUnit\Framework\TestCase;

/**
 * The managed Worker's resolution-clock writes (.github#525): a refusal never
 * stops the Worker, the retained scope prefix carries the confirmation, and a
 * Core refusal that requires completion completes with the confirmation.
 */
final class ConditionWaitResolutionClockWorkerTest extends TestCase
{
    private const CANDIDATE = '2026-11-06T04:00:01.600000Z';

    /** @var array<string, mixed>|null */
    private static ?array $current = null;

    public function testTheCompletionCarriesTheConfirmationAndTheBoundInstant(): void
    {
        $transport = new ClockWorkerTransport(self::task(), self::history());
        self::runWorker($transport, self::workflow(scope: false));

        self::assertCount(1, $transport->completions);
        self::assertSame('wait', $transport->completions[0][ConditionWaitResolutionClock::WAIT_FIELD] ?? null);
        $complete = array_column($transport->completions[0]['commands'], null, 'type')['complete_workflow'];
        self::assertSame(self::CANDIDATE, (new AvroPayloadCodec())->decodeEnvelope($complete['result']));
    }

    /** A resolution-clock refusal concerns one run: the Worker logs it, leaves the claim and keeps polling. */
    public function testARefusedCompletionDoesNotStopTheWorker(): void
    {
        foreach (['condition_wait_resolution_clock_confirmation_required', 'condition_wait_resolution_clock_wait_mismatch'] as $reason) {
            $transport = new ClockWorkerTransport(self::task(), self::history());
            $transport->refuse['complete'] = [409, $reason];
            $events = self::runWorker($transport, self::workflow(scope: false));

            self::assertSame(2, $transport->polls, "{$reason}: the Worker kept polling after the refusal.");
            self::assertSame([], $transport->failures, "{$reason}: the claim is left to its lease, not failed.");
            self::assertNotContains('worker.fatal_failure', array_column($events, 0));
            self::assertContains(['worker.claim_aborted', $reason], array_map(
                static fn (array $event): array => [$event[0], $event[1]['reason'] ?? null], $events));
        }
    }

    /** Native's retained scope prefix is the first write after the wait, so it carries the confirmation. */
    public function testTheRetainedScopePrefixCarriesTheConfirmation(): void
    {
        $transport = new ClockWorkerTransport(self::task(), self::history());
        self::runWorker($transport, self::workflow(scope: true));

        self::assertNotSame([], $transport->checkpoints);
        self::assertSame('wait', $transport->checkpoints[0][ConditionWaitResolutionClock::WAIT_FIELD] ?? null);
        self::assertSame(['record_side_effect'], array_column($transport->checkpoints[0]['commands'], 'type'));
    }

    /**
     * Core refuses a retained-claim checkpoint while a signal task has an open
     * marked wait. The Worker then completes with its commands and the confirmation.
     */
    public function testACoreRefusalCompletesWithTheConfirmationInstead(): void
    {
        foreach (['receipt', 'error'] as $shape) {
            $transport = new ClockWorkerTransport(self::task(), self::history());
            $transport->refuse['checkpoint'] = $shape === 'receipt' ? [200, 'condition_wait_resolution_clock_requires_completion']
                : [409, 'condition_wait_resolution_clock_requires_completion'];
            $events = self::runWorker($transport, self::workflow(scope: true));

            self::assertSame([], $transport->failures, $shape);
            self::assertCount(1, $transport->completions, $shape);
            self::assertSame('wait', $transport->completions[0][ConditionWaitResolutionClock::WAIT_FIELD] ?? null, $shape);
            self::assertSame(['record_side_effect'], array_column($transport->completions[0]['commands'], 'type'), $shape);
            self::assertContains('worker.condition_wait_resolution_clock_completion_required', array_column($events, 0), $shape);
        }
    }

    /**
     * The Server takes no scope checkpoint once the run's cancellation is
     * requested. The completion records the prefix, so that the next task can
     * deliver the cancellation. Any other refusal still fails the task.
     */
    public function testAPrefixRefusedForARequestedCancellationIsRecordedByTheCompletion(): void
    {
        $transport = new ClockWorkerTransport(self::task(), self::history());
        $transport->refuse['checkpoint'] = [409, 'cancellation_requested'];
        self::runWorker($transport, self::workflow(scope: true));

        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->checkpoints);
        self::assertCount(1, $transport->completions);
        self::assertSame(['record_side_effect'], array_column($transport->completions[0]['commands'], 'type'));

        $transport = new ClockWorkerTransport(self::task(), self::history());
        $transport->refuse['checkpoint'] = [409, 'cancellation_scope_prefix_mismatch'];
        self::runWorker($transport, self::workflow(scope: true));
        self::assertSame([], $transport->completions);
    }

    /**
     * A scope opening right after the confirmed wait, with no commands before
     * it, would commit the wait's continuation without the confirmation. The
     * claim settles the wait with a bare confirmation first, and never opens
     * the scope on this claim.
     */
    public function testAScopeOpeningRightAfterTheWaitSendsTheBareConfirmationFirst(): void
    {
        $transport = new ClockWorkerTransport(self::task(), self::history());
        $events = self::runWorker($transport, self::workflow(scope: true, prefix: false));

        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->checkpoints);
        self::assertSame([], $transport->openings, 'The scope is opened only after the wait is settled.');
        self::assertCount(1, $transport->completions);
        self::assertSame(['lease_owner' => 'worker-1', 'workflow_task_attempt' => 1, 'commands' => [],
            ConditionWaitResolutionClock::WAIT_FIELD => 'wait'], array_intersect_key($transport->completions[0],
            array_flip(['lease_owner', 'workflow_task_attempt', 'commands', ConditionWaitResolutionClock::WAIT_FIELD])));
        self::assertContains(['worker.condition_wait_resolution_clock_confirmed_before_boundary', 'cancellation_scope_opening'],
            array_map(static fn (array $event): array => [$event[0], $event[1]['boundary'] ?? null], $events));
    }

    /**
     * A cooperative request observed while a local callback runs after the
     * confirmed wait stops the replay pass with no commands. The claim settles
     * the wait with the bare confirmation instead of refreshing past it.
     */
    public function testACooperativeRefreshAfterTheWaitSendsTheBareConfirmationFirst(): void
    {
        $transport = new ClockWorkerTransport(self::task(), self::history());
        $transport->heartbeatCancellation = ['request_id' => 'request-1', 'requested_at' => '2026-11-06T04:00:02Z',
            'cleanup_deadline_at' => '2099-01-01T00:00:00Z', 'history_refresh_page_token' => 'cancellation-cursor'];
        $events = self::runWorker($transport, static function (WorkflowContext $context): string {
            $context->waitCondition(self::predicate($context), key: 'clock-condition');

            return (string) $context->localActivity('clock.local');
        }, static function (Worker $worker): void {
            $worker->registerActivity('clock.local', static fn (\DurableWorkflow\Worker\ActivityContext $context): string => 'local');
        });

        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->completions);
        self::assertSame([], $transport->completions[0]['commands']);
        self::assertSame('wait', $transport->completions[0][ConditionWaitResolutionClock::WAIT_FIELD] ?? null);
        self::assertContains(['worker.condition_wait_resolution_clock_confirmed_before_boundary', 'cooperative_cancellation_refresh'],
            array_map(static fn (array $event): array => [$event[0], $event[1]['boundary'] ?? null], $events));
    }

    /**
     * The Worker's boundary check names each kind of mid-claim boundary a
     * replay pass can stop at, and settling it keeps only the confirmation.
     * The scope opening, the thrown cooperative refresh (above) and the root
     * cancellation delivery (ConditionWaitResolutionClockTest, through the real
     * Replayer) are also covered end to end.
     */
    public function testEveryMidClaimBoundaryIsPrecededByTheBareConfirmation(): void
    {
        $worker = new Worker(new Client('https://server.example', transport: new ClockWorkerTransport(self::task(), self::history())), 'queue');
        $boundary = new \ReflectionMethod(Worker::class, 'claimBoundary');
        $confirm = new \ReflectionMethod(Worker::class, 'confirmBeforeClaimBoundary');
        $stub = static fn (string $class): object => (new \ReflectionClass($class))->newInstanceWithoutConstructor();
        $cases = [
            'cancellation_scope_delivery' => ['cancellationScopeDelivery' => $stub(CancellationScopeDeliveryIntent::class)],
            'cooperative_cancellation_refresh' => ['terminalFailure' => new CooperativeCancellationObserved('observed')],
            'cancellation_scope_opening' => ['cancellationScopeOpening' => $stub(CancellationScopeOpening::class)],
            'prepared_local_activity' => ['preparedLocalActivity' => $stub(PreparedLocalActivityCall::class)],
            'prepared_local_activity_group' => ['preparedLocalActivityGroup' => $stub(PreparedLocalActivityGroup::class)],
            'cancellation_delivery' => ['cancellationDelivery' => $stub(CancellationDelivery::class)],
        ];
        foreach ($cases as $expected => $fields) {
            $replay = new ReplayResult([], ...$fields, conditionWaitResolutionClockWaitId: 'wait');
            self::assertSame($expected, $boundary->invoke(null, $replay));
            $settled = $confirm->invoke($worker, ['task_id' => 'task'], $replay, $expected);
            self::assertSame([], $settled->commands, $expected);
            self::assertSame('wait', $settled->conditionWaitResolutionClockWaitId, $expected);
            self::assertNull(self::claimBoundaryOf($boundary, $settled), $expected);
        }
        self::assertNull($boundary->invoke(null, new ReplayResult([], conditionWaitResolutionClockWaitId: 'wait')));
    }

    private static function claimBoundaryOf(\ReflectionMethod $boundary, ReplayResult $result): ?string
    {
        return $boundary->invoke(null, $result);
    }

    private static function workflow(bool $scope, bool $prefix = true): \Closure
    {
        return static function (WorkflowContext $context) use ($scope, $prefix): string {
            $context->waitCondition(self::predicate($context), key: 'clock-condition');
            $now = $context->replayNow()->format('Y-m-d\TH:i:s.u\Z');
            if ($scope) {
                if ($prefix) {
                    $context->sideEffect(static fn (): string => 'marker');
                }
                $context->cancellationScope(static fn (): string => 'inside');
            }

            return $now;
        };
    }

    private static function predicate(?WorkflowContext $context): \Closure
    {
        return static fn (): bool => $context !== null && $context->signals('approve') !== [];
    }

    /** @return array<string, mixed> */
    private static function task(): array
    {
        return ['task_id' => 'task', 'workflow_task_attempt' => 1, 'workflow_id' => 'workflow', 'run_id' => 'run',
            'workflow_type' => 'clock', 'lease_owner' => 'worker-1', 'payload_codec' => 'avro',
            'resume_source_kind' => 'workflow_signal', ConditionWaitResolutionClock::AUTHORING => true,
            ConditionWaitResolutionClock::CLOCK_FIELD => ['schema' => ConditionWaitResolutionClock::SCHEMA, 'resolved_at' => self::CANDIDATE],
            ConditionWaitResolutionClock::WAIT_FIELD => 'wait'];
    }

    /** @return list<array<string, mixed>> */
    private static function history(): array
    {
        $history = [
            ['event_type' => 'WorkflowStarted', 'timestamp' => '2026-11-06T04:00:00.000000Z',
                'payload' => ['workflow_instance_id' => 'workflow', 'workflow_run_id' => 'run']],
            ['event_type' => 'ConditionWaitOpened', 'timestamp' => '2026-11-06T04:00:00.300000Z', 'payload' => [
                'sequence' => 1, 'condition_wait_id' => 'wait', 'condition_key' => 'clock-condition',
                'condition_definition_fingerprint' => ConditionWaitDefinition::fingerprint(self::predicate(null)),
                'condition_wait_occurrence_id' => 'php:condition-wait:0',
                ConditionWaitResolutionClock::POLICY_FIELD => ConditionWaitResolutionClock::POLICY]],
            ['event_type' => 'SignalReceived', 'timestamp' => '2026-11-06T04:00:01.500000Z',
                'payload' => ['signal_name' => 'approve', 'arguments' => (new AvroPayloadCodec())->envelope([])]],
        ];
        foreach ($history as $index => &$event) {
            $event += ['id' => 'event-'.($index + 1), 'namespace' => 'default', 'sequence' => $index + 1];
        }
        unset($event);

        return $history;
    }

    /** @return list<array{string, array<string, mixed>}> */
    private static function runWorker(ClockWorkerTransport $transport, \Closure $workflow, ?\Closure $configure = null): array
    {
        $events = [];
        $worker = null;
        $worker = new Worker(new Client('https://server.example', workerProtocolVersion: '1.20', transport: $transport), 'queue',
            workerId: 'worker-1', enableCooperativeCancellation: true, enableCancellationScopes: true,
            diagnosticListener: static function (string $event, array $context = []) use (&$events): void {
                $events[] = [$event, $context];
            });
        $transport->stop = static function () use (&$worker): void { $worker?->requestShutdown(); };
        $worker->registerWorkflow('clock', $workflow)->declareSignal('clock', 'approve');
        if ($configure !== null) {
            $configure($worker);
        }
        $worker->run(0);

        return $events;
    }
}

/** Synthetic Server exchanges for one signal-resumed claim. */
final class ClockWorkerTransport implements BoundedTransport
{
    /** @var list<array<string, mixed>> */
    public array $completions = [];
    /** @var list<array<string, mixed>> */
    public array $failures = [];
    /** @var list<array<string, mixed>> */
    public array $checkpoints = [];
    /** @var list<array<string, mixed>> */
    public array $openings = [];
    /** @var array<string, array{int, string}> */
    public array $refuse = [];
    public int $polls = 0;
    /** @var array<string, mixed>|null */
    public ?array $heartbeatCancellation = null;
    public int $taskHeartbeats = 0;
    public ?\Closure $stop = null;

    /**
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     */
    public function __construct(private readonly array $task, private readonly array $history)
    {
    }

    public function supportsBoundedRequests(): bool
    {
        return true;
    }

    public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
    {
        return $this->send($method, $uri, $headers, $body);
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        $phase = basename(explode('?', $uri)[0]);
        if (str_ends_with($uri, '/cluster/info')) {
            return ['worker_protocol' => ['version' => '1.20', 'server_capabilities' => ['cooperative_cancellation' => true]]];
        }
        if ($phase === 'register') {
            return ['registered' => true, 'heartbeat_interval_seconds' => 30];
        }
        if (str_contains($uri, '/worker/registrations/')) {
            return ['worker_id' => 'worker-1', 'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
        }
        if (str_ends_with($uri, '/workflow-tasks/poll')) {
            if (++$this->polls > 1) {
                ($this->stop)();

                return ['task' => null, 'poll_status' => 'empty'];
            }

            return ['poll_status' => 'leased', 'task' => [...$this->task, 'history_events' => $this->history]];
        }
        if (str_ends_with($uri, '/activity-tasks/poll') || str_ends_with($uri, '/query-tasks/poll')) {
            return ['task' => null, 'poll_status' => 'empty'];
        }
        if ($phase === 'heartbeat' && str_contains($uri, '/workflow-tasks/')) {
            ++$this->taskHeartbeats;
            return ['task_id' => 'task', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true,
                // The first renewal confirms the poll grant; a later one runs inside the local callback.
                'cancellation_request' => $this->taskHeartbeats > 1 ? $this->heartbeatCancellation : null];
        }
        if ($phase === 'heartbeat') {
            return ['acknowledged' => true];
        }
        if (in_array($phase, ['complete', 'checkpoint'], true) && isset($this->refuse[$phase])) {
            if ($phase === 'checkpoint') {
                $this->checkpoints[] = $body;
            }
            [$status, $reason] = $this->refuse[$phase];
            if ($status === 200) {
                return ['checkpointed' => false, 'duplicate' => false, 'reason' => $reason];
            }
            $refusal = ['message' => 'Refused.', 'reason' => $reason];
            throw TransportException::fromResponse($status, $refusal, json_encode($refusal, JSON_THROW_ON_ERROR));
        }
        if ($phase === 'checkpoint') {
            // The prefix is recorded; an unproved receipt then abandons the claim, which is all this case needs.
            $this->checkpoints[] = $body;

            return ['checkpointed' => false, 'duplicate' => false, 'reason' => 'fixture_stops_here'];
        }
        if ($phase === 'open') {
            $this->openings[] = $body;

            throw new LogicException('The scope opened before the wait was settled.');
        }
        if ($phase === 'complete') {
            $this->completions[] = $body;

            return ['completed' => true];
        }
        if ($phase === 'fail') {
            $this->failures[] = $body;

            return ['failed' => true];
        }
        if ($phase === 'deregister' || $phase === 'heartbeat') {
            return ['acknowledged' => true];
        }

        throw new LogicException('Unexpected Worker request '.$uri);
    }
}
