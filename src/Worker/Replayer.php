<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DateTimeImmutable;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Exception\DurableOperationCancelled;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Exception\StepNeverStarted;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowFiberDiscarded;
use DurableWorkflow\Model\ExternalSignalOutcome;
use DurableWorkflow\Model\ExternalSignalResult;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Transport\PayloadLimits;
use DurableWorkflow\Transport\RuntimePayloads;
use DurableWorkflow\Transport\RuntimePayloadUploads;
use Closure;
use Fiber;
use LogicException;
use Throwable;
use Psr\Log\LoggerInterface;

/** Re-executes a straight-line workflow Fiber against committed, sequence-ordered history. */
final class Replayer
{
    /**
     * Every durable history event that claims a workflow sequence, by the
     * command kind that owns it, following Core's
     * WorkflowStepHistory::WORKFLOW_STEP_EVENT_TYPES. A command's lifecycle
     * rows (terminal, retry, heartbeat and cancelled rows included) share its
     * sequence. Internal wait-timeout timer rows belong to their wait; see
     * durableCommandKind(). ActivityOutcomeRejected is deliberately absent:
     * it is a payload-free audit fact that neither resolves an activity nor
     * consumes a command position. Rows that only point at a step claim
     * nothing: signal receipt and rejection, updates, message cursors,
     * selection markers, cancellation requests and scope requests or
     * preparations. Cancellation deliveries claim their whole span; see
     * DELIVERY_EVENTS.
     */
    private const DURABLE_COMMAND_KINDS = [
        'ActivityScheduled' => 'activity', 'ActivityStarted' => 'activity', 'ActivityHeartbeatRecorded' => 'activity',
        'ActivityRetryScheduled' => 'activity', 'ActivityCompleted' => 'activity', 'ActivityFailed' => 'activity',
        'ActivityCancelled' => 'activity', 'ActivityTimedOut' => 'activity', 'ActivityCancellationAcknowledged' => 'activity',
        'TimerScheduled' => 'timer', 'TimerFired' => 'timer', 'TimerCancelled' => 'timer',
        'ChildWorkflowScheduled' => 'child', 'ChildRunStarted' => 'child', 'ChildRunCompleted' => 'child',
        'ChildRunFailed' => 'child', 'ChildRunCancelled' => 'child', 'ChildRunTerminated' => 'child',
        'ConditionWaitOpened' => 'condition', 'ConditionWaitSatisfied' => 'condition',
        'ConditionWaitTimedOut' => 'condition', 'ConditionWaitCancelled' => 'condition',
        'SignalWaitOpened' => 'signal', 'SignalWaitReceived' => 'signal', 'SignalApplied' => 'signal',
        'SignalWaitTimedOut' => 'signal', 'SignalWaitCancelled' => 'signal',
        'ServiceOperationScheduled' => 'service_call', 'ServiceCallStarted' => 'service_call',
        'ServiceCallCompleted' => 'service_call', 'ServiceCallFailed' => 'service_call',
        'ServiceCallCancelled' => 'service_call', 'ServiceCallTimedOut' => 'service_call',
        'SideEffectRecorded' => 'side_effect',
        'ExternalSignalRequested' => 'external_signal', 'ExternalSignalDelivered' => 'external_signal',
        'ExternalSignalFailed' => 'external_signal',
        'VersionMarkerRecorded' => 'version_marker',
        'MemoUpserted' => 'memo',
        'SearchAttributesUpserted' => 'search_attributes',
        'CancellationScopeOpened' => 'cancellation_scope',
        'ScopeCancellationRequested' => 'scope_cancellation',
        'WorkflowContinuedAsNew' => 'continue_as_new',
    ];

    /**
     * A delivered cancellation consumes the interrupted call even when that
     * call was never scheduled, and its sequence_span reserves the whole
     * interrupted range, sequence .. sequence + span - 1 inclusive (Core
     * WorkflowStepHistory::nextSequenceFromEvents()).
     */
    private const DELIVERY_EVENTS = ['CooperativeCancellationDelivered', 'CancellationScopeDelivered'];

    /** An upsert is the only command at its sequence. */
    private const UPSERT_COMMAND_KINDS = ['memo', 'search_attributes'];

    /**
     * `cancellation_reason` of an ActivityCancelled that the run's own close
     * recorded (complete, fail or continue-as-new) for an activity it never
     * awaited, such as a select() loser (Workflow #1117, Server #1193).
     */
    private const RUN_CLOSED_CANCELLATION_REASON = 'run_closed';

    private const MIN_VERSION = -2_147_483_648;

    private const MAX_VERSION = 2_147_483_647;

    /** So many history events are recorded together. The Server takes 5,000 at once by default. */
    private const EVENTS_AT_ONCE = 1_000;

    private ?LoggerInterface $workflowLogger = null;

    private ?string $workflowLogNamespace = null;

    /** @var list<array{level: mixed, message: string, context: array<array-key, mixed>, progress: string}> */
    private array $workflowLogRecords = [];

    /** @var list<string> */
    private array $stepsNotStarted = [];

    /** @var (Closure(): string)|null the current replay's durable progress */
    private ?Closure $durableProgress = null;

    private ?ReplayResult $unrecorded = null;

    private mixed $lastSuspended = null;

    private bool $continuedAsNew = false;

    private ?ArgumentCheck $argumentCheck = null;

    /** @var list<array<string, mixed>> the history that $argumentCheck reads */
    private array $argumentHistory = [];

    /** @var Fiber<mixed, mixed, mixed, mixed>|null */
    private ?Fiber $lastExecution = null;

    /** @var ?\WeakReference<WorkflowContext> weak, so that a finished run doesn't stay in memory (sdk-php#795) */
    private ?\WeakReference $replayedContext = null;

    /**
     * A replay test has no Server to ask.
     *
     * @param (Closure(): ?PayloadLimits)|null $payloadLimits
     * @param (Closure(array<string, mixed>): array<string, mixed>)|null $storeFirst stores the arguments of a local activity before it runs
     */
    public function __construct(
        private readonly PayloadCodec $codec,
        private readonly ?PayloadProtection $payloadProtection = null,
        private readonly string $namespace = 'default',
        private readonly ?Closure $payloadLimits = null,
        private readonly ?Closure $storeFirst = null,
    ) {
    }

    /**
     * Route `WorkflowContext::logger()` through this PSR-3 logger. Replays
     * without one, such as offline replays, write nothing.
     *
     * A replay only collects the lines its new code logs. The Worker writes
     * them with takeWorkflowLogs() once the result of that replay has been
     * submitted, so a superseded, speculative or refused pass logs nothing.
     */
    public function useWorkflowLogger(?LoggerInterface $logger, ?string $namespace = null): void
    {
        $this->workflowLogger = $logger;
        $this->workflowLogNamespace = $namespace;
    }

    /**
     * @internal The lines the last replay's new code logged, removed from the
     * replayer. Code that parked on a durable-operation handle or a started
     * child runs again later from its last durable progress, so the lines it
     * logged since that progress are left out; the task that moves past the
     * wait logs them.
     *
     * @return list<array{level: mixed, message: string, context: array<array-key, mixed>}>
     */
    public function takeWorkflowLogs(): array
    {
        $records = $this->workflowLogRecords;
        $this->workflowLogRecords = [];
        $parked = $this->lastExecution !== null && !$this->lastExecution->isTerminated()
            && ($this->lastSuspended instanceof DurableOperationHandle
                || ($this->lastSuspended instanceof WorkflowCommand && $this->lastSuspended->type === 'await_child_workflow'));
        $progress = $this->durableProgress === null ? '' : ($this->durableProgress)();

        return array_values(array_map(
            static fn (array $record): array => ['level' => $record['level'], 'message' => $record['message'],
                'context' => $record['context']],
            array_filter($records, static fn (array $record): bool => !$parked || $record['progress'] !== $progress),
        ));
    }

    /**
     * New commands a replay appended that its next replay consumes as authored
     * steps. A selection cancellation is replayed from its
     * SelectionOperationCancelled marker without consuming a step, so it
     * doesn't count as durable progress.
     */
    private static function authoredCommandCount(mixed $commands): int
    {
        if (!is_array($commands)) {
            return 0;
        }

        return count(array_filter(
            $commands,
            static fn (mixed $command): bool => !is_array($command) || ($command['type'] ?? null) !== 'cancel_selection_operation',
        ));
    }

    /** @param array<array-key, mixed> $context */
    private function collectWorkflowLog(mixed $level, string $message, array $context): void
    {
        if ($this->workflowLogger === null) {
            return;
        }
        $this->workflowLogRecords[] = ['level' => $level, 'message' => $message, 'context' => $context,
            'progress' => $this->durableProgress === null ? '' : ($this->durableProgress)()];
    }

    private ?BusinessReplayClock $lastBusinessReplayClock = null;

    /** @internal Whether the most recent replay asked for business time it could not have. */
    public function lastReplayReadUnavailableTime(): bool
    {
        return ($this->lastBusinessReplayClock?->unavailableReads() ?? 0) > 0;
    }

    /**
     * Replay an intact, complete revision-1 portable history envelope offline.
     *
     * It fails with a NonDeterministicWorkflow if the workflow takes other steps than the recorded
     * ones, if an activity or a signal to another workflow gets other arguments, or if the workflow
     * ends in another way than the recorded run.
     *
     * @param callable(WorkflowContext, mixed ...$input): mixed $handler
     * @param list<string> $acceptChangedArguments Activity types and signal names whose arguments
     *     you changed on purpose.
     */
    public function replayPortableHistory(
        callable $handler,
        string $json,
        string $taskQueue,
        ?string $signingKey = null,
        array $acceptChangedArguments = [],
    ): ReplayResult {
        $history = PortableReplayHistory::read($json, $this->codec, $signingKey);

        return $this->replay($handler, $history['events'], $history['input'], $history['queue'] ?? $taskQueue,
            $history['task'], acceptChangedArguments: $acceptChangedArguments);
    }

    /**
     * @param callable(WorkflowContext, mixed ...$input): mixed $handler
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @param ?DateTimeImmutable $now The time that decides whether a request held in a shield can still be delivered.
     * @param list<string> $acceptChangedArguments Activity types and signal names whose arguments you changed
     *     on purpose. Without it, a replay fails if an activity or a signal to another workflow gets other
     *     arguments than the recorded ones.
     * @param ?ArgumentCheck $argumentCheck What a running worker does instead of failing. It has no ended runs, so it doesn't compare the end.
     * @param array<array-key, mixed>|null $declaredSignals What a running worker declares, by the signal's name. It refuses any other in new code.
     */
    public function replay(
        callable $handler,
        array $history,
        array $input,
        string $taskQueue,
        array $task = [],
        ?callable $localActivityExecutor = null,
        bool $allowNewSideEffects = true,
        ?DateTimeImmutable $now = null,
        array $acceptChangedArguments = [],
        ?ArgumentCheck $argumentCheck = null,
        bool $recordConditionEnds = false,
        ?array $declaredSignals = null,
    ): ReplayResult {
        if ($argumentCheck !== null) {
            return $this->replayRun($handler, $history, $input, $taskQueue, $task, $localActivityExecutor, $allowNewSideEffects, $now,
                $argumentCheck, $recordConditionEnds, $declaredSignals);
        }
        // A replay test has no worker. It reads recorded local activities, and runs none.
        $localActivityExecutor ??= static fn (string $activityType): mixed => throw new WorkflowClaimAborted(
            "The history has no result for local activity \"{$activityType}\", and a replay runs no activities.",
        );
        $check = ArgumentCheck::test($acceptChangedArguments);
        $end = RecordedEnd::read($history, $this->codec, $this->payloadProtection, $this->namespace, $check);
        try {
            $replay = $this->replayRun($handler, $history, $input, $taskQueue, $task, $localActivityExecutor, $allowNewSideEffects, $now,
                $check, $recordConditionEnds, $declaredSignals);
        } catch (Throwable $failure) {
            $end?->compareFailure($failure);
            throw $failure;
        }
        $end?->compare($replay, $this->continuedAsNew);

        return $replay;
    }

    /**
     * @param callable(WorkflowContext, mixed ...$input): mixed $handler
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @param array<array-key, mixed>|null $declaredSignals
     */
    private function replayRun(
        callable $handler,
        array $history,
        array $input,
        string $taskQueue,
        array $task,
        ?callable $localActivityExecutor,
        bool $allowNewSideEffects,
        ?DateTimeImmutable $now,
        ArgumentCheck $argumentCheck,
        bool $recordConditionEnds,
        ?array $declaredSignals,
    ): ReplayResult {
        $this->continuedAsNew = false;
        $this->stepsNotStarted = [];
        $this->workflowLogRecords = [];
        $this->durableProgress = null;
        $this->unrecorded = null;
        $this->lastSuspended = null;
        $this->lastExecution = null;
        $this->argumentCheck = $argumentCheck;
        $this->argumentHistory = $history = AppliedMessages::withoutWithdrawn($history);
        $input = WorkflowEntryArguments::validate($handler, $input, (string) ($task['workflow_type'] ?? ''));
        $this->validateParallelPolicyHistory($history);
        $hasScopes = $this->hasCancellationScopes($history, $task);
        $scopes = new CancellationScopeHistory($hasScopes ? $history : [], (string) ($task['run_id'] ?? ''));
        $scopeDeliveries = [];
        $committedScopes = new CommittedCancellationScopeHistory($hasScopes ? $history : [], (string) ($task['run_id'] ?? ''),
            (string) ($task['workflow_id'] ?? ''), $scopes, requireCommittedDelivery: false,
            inspectOperationProjections: true);
        $deliveredScopeIds = [];
        foreach ($committedScopes->deliveries as $scopeSequence => $delivery) {
            $states = $committedScopes->scopeStatesForDelivery($delivery);
            if (array_intersect_key($deliveredScopeIds, $states) !== []) {
                throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: this PHP worker has not qualified overlapping subtree deliveries.');
            }
            $deliveredScopeIds += $states;
            $scopeDeliveries[$scopeSequence] = [...$delivery, 'states' => $states];
        }
        $observation = $task['cancellation_request'] ?? null;
        if ($observation !== null && (!is_array($observation) || array_is_list($observation))) {
            throw new NonDeterministicWorkflow('Workflow cancellation observation must be an object.');
        }
        try {
            $cancellation = CancellationHistory::fromEvents(
                $history, (string) ($task['run_id'] ?? ''),
                $observation === null ? null : CancellationRequest::fromObservation($observation),
            );
        } catch (\InvalidArgumentException $error) {
            throw new NonDeterministicWorkflow($error->getMessage(), reason: 'invalid_cooperative_cancellation_history');
        }
        // Where a scope's cancellation was delivered depends on it, also if the run ended without a delivery of its own.
        $runCancelled = $cancellation->request !== null;
        [$completedHistory, $recordedContinueAsNew, $hasBuildTransition] = $this->terminalHistory($history);
        if ($completedHistory && $cancellation->delivery === null) {
            // The request came while the last task ran, so the workflow never got it.
            $cancellation = CancellationHistory::fromEvents(array_values(array_filter($history,
                static fn (array $event): bool => ($event['event_type'] ?? $event['type'] ?? null) !== CancellationHistory::REQUEST_EVENT)));
        }
        $strictSequences = $cancellation->request !== null || $scopes->openings !== [];
        // A step that its scope's cancellation ended raises that cancellation wherever it is awaited.
        $scopeClock = static function () use (&$context): DateTimeImmutable {
            /** @var WorkflowContext|null $workflow */
            $workflow = $context;
            if (!$workflow instanceof WorkflowContext) {
                throw new LogicException('Cancellation remaining() requires an active workflow.');
            }

            return ($workflow->scopedCancellationClock())();
        };
        $steps = $this->recordedSteps($history, $scopes, $committedScopes, $scopeClock);
        // Update-authored scope requests are transparent to the body too (sdk-php#704), and so are the signal waits of an
        // imported run: this SDK waits for a signal with a condition.
        $unauthoredSequences = self::updateScopeRequestSequences($history) + self::signalWaitSequences($history);
        $messages = AppliedMessages::fromHistory($history);
        $stepsBySequence = [];
        foreach ($steps as $step) {
            $stepsBySequence[$step['sequence']] = $step;
        }
        // The workflow had left the scope, so no call of it gets this cancellation (sdk-php#920).
        $consumedScopeDeliveries = [];
        $cancelledAgain = []; // The scopes that the workflow cancelled when they had a request already.
        foreach ([...array_values($scopeDeliveries), ...array_values($committedScopes->preparations)] as $boundary) {
            $boundary = $boundary['boundary'];
            if (self::endsAnOpenStep($boundary, $stepsBySequence[$boundary->sequence] ?? null)) {
                $consumedScopeDeliveries[$boundary->sequence] = true;
            }
        }
        // A committed cancellation is durable authority even without an opened wait.
        /** @var list<CancellationDelivery|null> $cancellationBoundaries */
        $cancellationBoundaries = [
            $cancellation->delivery,
            ...array_column($scopeDeliveries, 'boundary'),
            ...array_column($committedScopes->preparations ?? [], 'boundary'),
        ];
        $cancelledCalls = [];
        $boundariesAt = [];
        foreach ($cancellationBoundaries as $boundary) {
            if ($boundary !== null && !isset($consumedScopeDeliveries[$boundary->sequence])) {
                $cancelledCalls[$boundary->sequence] = $boundary->callKind;
                $boundariesAt[$boundary->sequence] = $boundary;
            }
        }
        $authoredScopeRequests = self::authoredScopeRequests($history);
        $selectionResolutionOrders = [];
        $selectionResolutions = $this->selectionResolutions($history, $selectionResolutionOrders);
        $selectionCancellationOrders = [];
        $selectionCancellations = $this->selectionCancellations($history, $selectionCancellationOrders);
        $selectionOperationIdentities = $this->selectionOperationIdentities($history);
        $context = null;
        $businessReplayClock = new BusinessReplayClock($history, (string) ($task['workflow_id'] ?? ''), (string) ($task['run_id'] ?? ''),
            WorkerReplayClock::fromTask($task['replay_clock'] ?? null, (string) ($task['run_id'] ?? '')));
        $this->lastBusinessReplayClock = $businessReplayClock;
        // Recorded steps remain while the code being run already ran before (#227).
        $replaying = static function () use (&$stepCursor, &$steps, $completedHistory): bool {
            return $completedHistory || $stepCursor < count($steps);
        };
        // Durable progress: recorded steps consumed and new commands appended.
        $this->durableProgress = static function () use (&$stepCursor, &$commands): string {
            $authored = self::authoredCommandCount($commands);

            return ((int) $stepCursor).':'.$authored;
        };
        $execution = new Fiber(ExecutionTelemetry::bind(function () use ($handler, $history, $input, $task, $businessReplayClock, $messages, $cancellation, $localActivityExecutor, $replaying, $allowNewSideEffects, $declaredSignals, &$context): mixed {
            $current = Fiber::getCurrent();
            if ($current === null) {
                throw new LogicException('Workflow execution did not start inside its Fiber.');
            }
            $context = new WorkflowContext(
                (string) ($task['workflow_id'] ?? ''),
                (string) ($task['run_id'] ?? ''),
                $history,
                $this->codec,
                $cancellation->request === null && (bool) ($task['cancel_requested'] ?? false),
                $current,
                isset($task['workflow_command_id']) && (string) $task['workflow_command_id'] !== ''
                    ? (string) $task['workflow_command_id']
                    : (isset($task['task_id']) ? (string) $task['task_id'] : null),
                $localActivityExecutor === null ? null : Closure::fromCallable($localActivityExecutor),
                $businessReplayClock,
                $messages,
                $this->payloadProtection,
                $this->namespace,
                HistoryBudget::fromTask($task, $history),
            );

            $this->replayedContext = \WeakReference::create($context);
            $context->bindReplayObservation($replaying, $this->collectWorkflowLog(...), [
                'namespace' => $this->workflowLogNamespace,
                'workflow_type' => isset($task['workflow_type']) ? (string) $task['workflow_type'] : null,
            ]);

            if ($declaredSignals !== null) {
                $context->refuseUndeclaredSignals((string) ($task['workflow_type'] ?? ''), $declaredSignals);
                $context->checkNewSignals();
            }
            if (!$allowNewSideEffects) {
                $context->runAheadOfTheTask();
            }

            try {
                return $handler($context, ...$input);
            } catch (WorkflowFiberDiscarded) {
                // No executor observes a return from a force-closed Fiber.
                return null;
            }
        }));

        $stepCursor = 0;
        $commands = [];
        $size = [0, 0, 0]; // how many of the commands are counted, their bytes and their history events
        $waitsAt = [null, 0]; // The call that the workflow has come to, and its place.
        $waits = function () use (&$commands, &$context, &$waitsAt, $stepsBySequence, $cancellation, $committedScopes, $scopes): ReplayResult {
            return $this->result($commands, $context, cancellationPoint: $cancellation->request !== null ? null
                : $this->cancellationPoint($waitsAt[0], $waitsAt[1], $stepsBySequence, $context, $committedScopes, $scopes));
        };
        $canBeLate = false; // Whether this task ends a condition that the Server may have ended in another way meanwhile.
        $nextSequence = 1;
        $messages->bind(static function () use (&$stepCursor, &$steps): ?int {
            return $steps[$stepCursor]['recorded_order'] ?? null;
        }, $steps === [] ? null : max(array_column($steps, 'recorded_order')));
        /** @var array<string, array{version: int, sequence: ?int}> $versionDecisions */
        $versionDecisions = [];
        $this->lastExecution = $execution;
        try {
            $suspended = $this->lastSuspended = WorkflowFiberSuspension::command($businessReplayClock->invoke($execution->start(...)));
        } catch (Throwable $failure) {
            throw $context?->historyPayloadFault() ?? $context?->undeclaredSignal() ?? $this->forgottenStepBehind($failure, $execution, $context, $history)
                ?? self::taskFault($context) ?? $failure;
        }
        $cancellationConsumed = false;
        try {
            while (!$execution->isTerminated()) {
                if ($suspended instanceof LeftToTheTask) {
                    return $this->result([], $context);
                }
                while (isset($unauthoredSequences[$nextSequence])) {
                    ++$nextSequence;
                }
                $recordedStep = $steps[$stepCursor] ?? null;
                if ($suspended instanceof RefusedStep) {
                    if ($suspended->unlessRecorded === '' || ($recordedStep['shape'] ?? null) !== 'activity' || $recordedStep['sequence'] !== $nextSequence
                        || $recordedStep['detail'] !== 'local:'.$suspended->unlessRecorded) {
                        $uncovered = $this->uncoveredStep($suspended->step);
                        if ($uncovered !== null) {
                            return $this->result($commands, $context, $uncovered);
                        }
                        throw $suspended->refusal;
                    }
                    // This local activity is in history already. No step lies in between, so the clock stays.
                    $suspended = $this->lastSuspended = WorkflowFiberSuspension::command($businessReplayClock->invoke(static fn (): mixed => $execution->resume()));
                    continue;
                }
                if ($suspended instanceof WorkflowCommand && $suspended->type === 'receive_run_cancellation') {
                    $request = $cancellation->request;
                    if ($request !== null && !$cancellationConsumed && in_array($request->requestId, $suspended->attributes['request_ids'], true)) {
                        $delivery = CancellationDelivery::fromPayload(['workflow_command_id' => $request->requestId,
                            'sequence' => $nextSequence, 'call_kind' => CancellationDelivery::SCOPE_EXIT]);
                        if ($cancellation->delivery === null && ($recordedStep['sequence'] ?? 0) < $nextSequence) {
                            return new ReplayResult($commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                                cancellationDelivery: $delivery);
                        }
                        if ($cancellation->delivery != $delivery) {
                            throw new NonDeterministicWorkflow('The cancellation of the run belongs where the error left the outermost scope.', $nextSequence,
                                reason: 'cooperative_cancellation_boundary_mismatch');
                        }
                        ++$nextSequence;
                        $cancellationConsumed = true;
                        $context->observeCancellationReplayTime($history[$cancellation->deliveryIndex] ?? null);
                        $context->deliveredCancellation($request->requestId, $request->context);
                    }
                    $suspended = $this->resume($execution, $businessReplayClock, null);
                    continue;
                }
                if ($suspended instanceof WorkflowCommand && $suspended->type === 'request_scope_cancellation' && ($recordedStep['shape'] ?? null) !== 'scope_cancellation'
                    && self::scopeHasRequest($history, $suspended->attributes['scope_id'])) {
                    // The scope is cancelled already, for example with the run. Another request isn't recorded.
                    $cancelledAgain[$suspended->attributes['scope_id']] = true;
                    $suspended = $this->resume($execution, $businessReplayClock, null);
                    continue;
                }
                if ($suspended instanceof DurableOperationHandle && ($cancelledCalls[$nextSequence] ?? null) !== 'selection_handle'
                    && $this->selectionCancellationForHandle($suspended, $selectionCancellations) === null
                    && ($condition = $this->lostCondition($suspended, $stepsBySequence[$suspended->baseSequence] ?? null, $recordedStep, $history,
                        ($cancelledCalls[$nextSequence] ?? null) === 'condition')) !== null) {
                    $this->assertDurableHandleExecutionIdentity($suspended, $context);
                    $race = $stepsBySequence[$suspended->baseSequence] ?? null;
                    if ($recordedStep !== null && !isset($cancelledCalls[$nextSequence]) && ($race['failure'] ?? null) instanceof WorkflowCancelled
                        && (!$recordedStep['resolved'] || $recordedStep['resolution_order'] > $race['resolution_order'])) {
                        // The scope of the race was cancelled during the new wait. That ends the wait too, and the await() gets the cancellation.
                        if (!$recordedStep['resolved']) {
                            $commands[] = self::resolveConditionWait($recordedStep['sequence']);
                            $canBeLate = $canBeLate || isset($condition->attributes['timeout_seconds']);
                        }
                        ++$stepCursor;
                        $nextSequence = max($nextSequence, $recordedStep['sequence'] + 1);
                        continue;
                    }
                    $suspended = $condition->inScope($context->openScopeId());
                }
                if ($suspended instanceof ParallelWorkflowCommand && $suspended->mode === 'select' && $recordedStep !== null
                    && !isset($cancelledCalls[$nextSequence])) {
                    $won = $this->recordedWinner($suspended, array_slice($steps, $stepCursor, $suspended->leafCount()),
                        $strictSequences ? $nextSequence : $recordedStep['sequence']);
                    if ($won !== null) {
                        $suspended = $this->resume($execution, $businessReplayClock, $won);
                        continue;
                    }
                }
                if ($suspended instanceof ParallelWorkflowCommand && $recordedStep !== null) {
                    $suspended = $suspended->withRecordedFailurePolicy($recordedStep['parallel_path'][0][ParallelGroupPolicies::FIELD] ?? null);
                }
                $goesOn = isset($boundariesAt[$nextSequence])
                    && $this->goesOnBefore($suspended, $boundariesAt[$nextSequence], $this->isShieldedFromDelivery($context, $boundariesAt[$nextSequence], $committedScopes), $stepsBySequence,
                        $selectionCancellations, $selectionCancellationOrders, $versionDecisions);
                $waitsAt = [$suspended, $nextSequence];
                $waitScopeId = $this->waitScope($suspended, $context, $stepsBySequence, $runCancelled,
                    array_intersect_key($scopeDeliveries, $consumedScopeDeliveries), $scopes);
                if (!$cancellationConsumed && !$goesOn && $cancellation->delivery?->sequence === $nextSequence
                    && !$this->isRootCancellationBoundary($suspended, $cancellation->delivery, $stepsBySequence, $waitScopeId)) {
                    throw new NonDeterministicWorkflow('Committed root cancellation cannot replace a scoped operation.', $nextSequence,
                        reason: 'cooperative_cancellation_boundary_mismatch');
                }
                $followingSequence = $nextSequence + ($suspended instanceof ParallelWorkflowCommand
                    ? count($suspended->leafDescriptors($nextSequence))
                    : ($suspended instanceof WorkflowCommand && $suspended->type !== 'await_child_workflow' ? 1 : 0));
                foreach ($goesOn ? [] : $scopeDeliveries as $scopeSequence => $scopeDelivery) {
                    if (isset($consumedScopeDeliveries[$scopeSequence])) {
                        continue;
                    }
                    $delivery = $scopeDelivery['boundary'];
                    if ($scopeSequence < $nextSequence) {
                        throw new NonDeterministicWorkflow('Workflow passed its committed scope cancellation boundary.', $scopeSequence,
                            reason: 'cancellation_scope_boundary_mismatch');
                    }
                    if ($scopeSequence !== $nextSequence) {
                        break;
                    }
                    if (isset($stepsBySequence[$nextSequence]) && self::startsWithoutWaiting($suspended)) {
                        $consumedScopeDeliveries[$scopeSequence] = true;
                        continue;
                    }
                    $boundary = $this->cancellationBoundary($suspended, $nextSequence, $stepsBySequence, $delivery->requestId, $delivery);
                    if ($boundary != $delivery || !isset($scopeDelivery['states'][$waitScopeId])
                        || $context->isShieldedFrom($scopeDelivery['states'][$waitScopeId]['context']->rootScopeId)) {
                        throw new NonDeterministicWorkflow('Committed scope cancellation changed its authored call, membership or shielding.', $scopeSequence,
                            reason: 'cancellation_scope_boundary_mismatch');
                    }
                    $this->assertCancellationCallMatches($suspended, $delivery, $stepsBySequence, $context);
                    $outcomeFirst = $this->abandonedOutcomeBeforeDelivery($suspended, $delivery, $stepsBySequence, $history,
                        $scopeDelivery['event']);
                    if (!$outcomeFirst) {
                        while (isset($steps[$stepCursor]) && $steps[$stepCursor]['sequence'] < $scopeSequence + $delivery->sequenceSpan) {
                            if ($steps[$stepCursor]['sequence'] < $scopeSequence) {
                                throw new NonDeterministicWorkflow('Scope cancellation skipped an earlier authored operation.', $steps[$stepCursor]['sequence'],
                                    reason: 'cancellation_scope_boundary_mismatch');
                            }
                            ++$stepCursor;
                        }
                        $nextSequence = $scopeSequence + $delivery->sequenceSpan;
                    }
                    $consumedScopeDeliveries[$scopeSequence] = true;
                    $context->observeCancellationReplayTime($scopeDelivery['event']);
                    $delivered = $context->deliveredScopeCascade(array_map(
                        static fn (array $state): ScopedCancellationContext => $state['context'], $scopeDelivery['states'],
                    ), array_map(static fn (array $state): array => CancellationScopeTimerCleanup::snapshot(
                        $state['context'], $state['authority_deadline_at'], $scopeDelivery['event'],
                    ), $scopeDelivery['states']), $waitScopeId,
                        $scopeDelivery['event']['payload']['cleanup_ends_at'] ?? null);
                    if ($outcomeFirst) {
                        // Server #1808: the delivery left this Abandon activity running, and history recorded
                        // its outcome first. The await returns that outcome below; the scope's next call raises
                        // the cancellation.
                        $context->raiseScopeCancellationAtNextCall($delivered, array_map('strval', array_keys($scopeDelivery['states'])));
                        break;
                    }
                    $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $delivered);
                    continue 2;
                }
                foreach (isset($stepsBySequence[$nextSequence]) && self::startsWithoutWaiting($suspended) ? $committedScopes->preparations : [] as $preparation) {
                    if ($preparation['boundary']->sequence === $nextSequence) {
                        $consumedScopeDeliveries[$nextSequence] = true;
                    }
                }
                $pending = $goesOn ? null : $this->pendingScopeRequest($context, $waitScopeId, $committedScopes, $scopes, $steps, $stepCursor, $nextSequence, $followingSequence, $now);
                // A request this workflow authored is delivered only at an await after its own
                // sequence: the calls before it had already run when it was requested.
                if ($completedHistory && $pending !== null && !isset($committedScopes->preparations[$pending['context']->scopeId])) {
                    $pending = null;
                }
                if ($pending !== null && ($authoredScopeRequests[$pending['context']->requestId] ?? 0) >= $nextSequence) {
                    $pending = null;
                }
                $prepared = $pending === null ? null : ($committedScopes->preparations[$pending['context']->scopeId]['boundary'] ?? null);
                if ($prepared !== null && isset($consumedScopeDeliveries[$prepared->sequence])) {
                    $pending = null; // The delivery comes after the workflow has left the scope.
                }
                if ($pending !== null) {
                    $request = $pending['context'];
                    $preparation = $committedScopes->preparations[$request->scopeId] ?? null;
                    $original = $preparation['boundary'] ?? null;
                    if ($original !== null && $original->sequence < $nextSequence) {
                        throw new NonDeterministicWorkflow('Workflow passed its original prepared scope boundary.', $original->sequence,
                            reason: 'cancellation_scope_boundary_mismatch');
                    }
                    $boundary = $this->cancellationBoundary($suspended, $nextSequence, $stepsBySequence, $request->requestId, $original);
                    // A handle is a scope boundary only over members of the scope it is awaited in.
                    if ($boundary?->callKind === 'selection_handle' && $original === null
                        && !$this->handleBelongsToScope($suspended,
                            $this->scopeOfTheWait($suspended, $context, $stepsBySequence, $runCancelled, $scopes), $stepsBySequence)) {
                        $boundary = null;
                    }
                    $atOriginal = $original !== null && $original->sequence === $nextSequence;
                    if ($atOriginal || ($original === null && $boundary !== null
                        && CancellationHistory::rangeEligibleBefore($history, $pending['index'], $boundary->operationSequence ?? $boundary->sequence,
                            $boundary->operationSequence === null ? $boundary->sequenceSpan : $boundary->operationSequenceSpan))) {
                        if ($boundary === null || ($original !== null && $boundary != $original)) {
                            throw new NonDeterministicWorkflow('Pending scope delivery changed its original prepared call.', $nextSequence,
                                reason: 'cancellation_scope_boundary_mismatch');
                        }
                        $qualified = in_array($boundary->callKind, ['activity', 'timer', 'condition', 'child', 'parallel', 'selection_handle'], true)
                            || ($boundary->callKind === 'local_activity' && $suspended instanceof WorkflowCommand && $suspended->isPreparedLocalActivity());
                        if (!$qualified) {
                            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: this pending operation kind is not qualified by this PHP worker.');
                        }
                        $this->assertCancellationCallMatches($suspended, $boundary, $stepsBySequence, $context);
                        if ($suspended instanceof ParallelWorkflowCommand) {
                            $this->assertPendingScopeGroup($suspended, $boundary, $stepsBySequence, $context->currentCancellationScopeId());
                        }
                        if ($preparation !== null && !isset($committedScopes->scopeStatesForDelivery($preparation)[$waitScopeId])) {
                            throw new NonDeterministicWorkflow('Pending scope call is absent from its original frozen subtree.', $nextSequence,
                                reason: 'cancellation_scope_boundary_mismatch');
                        }

                        // The Server takes an earlier delivery of a scope inside this one first.
                        $inner = $this->preparedDeliveryOfALeftScope($context, $committedScopes, $consumedScopeDeliveries, $request->scopeId, $scopes);
                        if ($inner !== null) {
                            return new ReplayResult($commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                                cancellationScopeDelivery: $inner, nextSequence: $nextSequence);
                        }

                        return new ReplayResult($commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                            cancellationScopeDelivery: new CancellationScopeDeliveryIntent($request, $boundary,
                                $preparation['event']['id'] ?? null,
                                $preparation === null ? null : new DateTimeImmutable($preparation['event']['payload']['authority_deadline_at'])));
                    }
                }
                if ($cancellation->request !== null && !$cancellationConsumed && !$goesOn) {
                    $boundary = $this->cancellationBoundary($suspended, $nextSequence, $stepsBySequence, $cancellation->request->requestId, $cancellation->delivery);
                    $delivery = $cancellation->delivery;
                    if ($delivery === null && $suspended instanceof WorkflowCommand && $suspended->type === 'await_child_workflow' && $waitScopeId !== 'root') {
                        $boundary = null; // The scope of the child gets the cancellation, not the run.
                    }
                    if ($delivery !== null && $delivery->sequence < $nextSequence) {
                        throw new NonDeterministicWorkflow(
                            'Workflow passed its committed cancellation boundary.', $delivery->sequence,
                            reason: 'cooperative_cancellation_boundary_mismatch',
                        );
                    }
                    if ($delivery !== null && $delivery->sequence === $nextSequence) {
                        if ($boundary != $delivery || $context->isCancellationShielded()
                            || !$this->isRootCancellationBoundary($suspended, $delivery, $stepsBySequence, $waitScopeId)) {
                            throw new NonDeterministicWorkflow(
                                'Committed cancellation call kind, operation range or shielding changed.', $delivery->sequence,
                                reason: 'cooperative_cancellation_boundary_mismatch',
                            );
                        }
                        $this->assertCancellationCallMatches($suspended, $delivery, $stepsBySequence, $context);
                        while (isset($steps[$stepCursor]) && $steps[$stepCursor]['sequence'] < $delivery->sequence + $delivery->sequenceSpan) {
                            if ($steps[$stepCursor]['sequence'] < $delivery->sequence) {
                                throw new NonDeterministicWorkflow('Cancellation skipped an earlier authored operation.', $steps[$stepCursor]['sequence']);
                            }
                            ++$stepCursor;
                        }
                        $nextSequence = $delivery->sequence + $delivery->sequenceSpan;
                        $cancellationConsumed = true;
                        $context->observeCancellationReplayTime($cancellation->deliveryIndex === null
                            ? null : ($history[$cancellation->deliveryIndex] ?? null));
                        $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $context->deliveredCancellation($delivery->requestId, $cancellation->request->context));
                        continue;
                    }
                    if ($delivery === null && $boundary?->callKind === 'local_activity' && !($suspended instanceof WorkflowCommand && $suspended->isPreparedLocalActivity())
                        && ($stepsBySequence[$nextSequence]['resolved'] ?? false) === true) {
                        // sdk-php#805: this outcome is recorded with the task's completion, so it can stand after the
                        // request although the workflow already went on. The next open wait gets the cancellation.
                        $boundary = null;
                    }
                    if ($delivery === null && $boundary !== null && !$context->isCancellationShielded()
                        && $cancellation->eligible(
                            $boundary->operationSequence ?? $boundary->sequence,
                            $boundary->operationSequence === null ? $boundary->sequenceSpan : $boundary->operationSequenceSpan,
                        )) {
                        if ($this->isRootCancellationBoundary($suspended, $boundary, $stepsBySequence, $waitScopeId)) {
                            $this->assertCancellationCallMatches($suspended, $boundary, $stepsBySequence, $context);

                            return new ReplayResult(
                                $commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                                cancellationDelivery: $boundary,
                            );
                        }
                        // No delivery can name a step of another scope that has started before. The workflow gets its outcome,
                        // and the cancellation at the next step.
                        if ($context->currentCancellationScopeId() === 'root' && $followingSequence !== $nextSequence) {
                            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: root delivery cannot replace deferred scoped group or selection members.');
                        }
                    }
                }
                // No cancellation is due at this wait itself, but maybe one of a scope that the workflow has left. A step that it
                // awaits gets its scope's. All others wait while another cancellation is on its way to the workflow, because the
                // Server may hold a delivery until a child or an activity has stopped.
                if ($committedScopes->hasPendingRequests() && !$goesOn && !$completedHistory
                    && !isset($steps[$stepCursor + $followingSequence - $nextSequence])) {
                    $passed = array_slice($steps, 0, $stepCursor);
                    $open = self::openSteps($passed, $commands, $history);
                    $awaited = $this->awaitedStepsOfCancelledScopes($suspended, $context, self::openSteps($passed, $commands), $committedScopes, $scopes, $cancelledAgain);
                    $runIsCancelled = $cancellation->request !== null && !$cancellationConsumed;
                    $due = $awaited === [] && ($pending !== null || ($runIsCancelled && $context->isCancellationShielded())) ? null
                        : $this->openStepOfACancelledScope($context, $committedScopes, $scopes, $awaited !== [] || $runIsCancelled ? $awaited : $open,
                            $consumedScopeDeliveries, $awaited !== []);
                    if ($due !== null) {
                        return new ReplayResult($commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                            cancellationScopeDelivery: $due, nextSequence: $nextSequence);
                    }
                }
                // Not before a cancellation, which such a wait gets too.
                $undeclared = $recordedStep !== null || $completedHistory ? null : $context->undeclaredSignal(...self::conditionsIn($suspended));
                if ($undeclared !== null) {
                    throw $undeclared;
                }
                if ($suspended instanceof WorkflowCommand && $suspended->type === 'open_condition_wait' && !isset($cancelledCalls[$nextSequence])
                    && $recordedStep !== null && $recordedStep['shape'] === 'condition_wait' && !$recordedStep['resolved']
                    && $recordedStep['parallel_path'] === [] && (!$strictSequences || $recordedStep['sequence'] === $nextSequence)) {
                    $this->assertCommandMatchesStep($suspended, $recordedStep);
                    $this->assertConditionWaitCompatible($recordedStep, $suspended);
                    if (self::conditionHolds($suspended, $messages)) {
                        $commands[] = self::resolveConditionWait($recordedStep['sequence']);
                        $canBeLate = $canBeLate || isset($suspended->attributes['timeout_seconds']);
                        ++$stepCursor;
                        $nextSequence = max($nextSequence, $recordedStep['sequence'] + 1);
                        $suspended = $this->resumeInThisTask($execution, $businessReplayClock, $context, $task, true);
                        continue;
                    }
                }
                if ($suspended instanceof ParallelWorkflowCommand && $suspended->mode === 'select') {
                    $raceSequence = !$strictSequences && $recordedStep !== null ? $recordedStep['sequence'] : $nextSequence;
                    $raceSteps = array_slice($steps, $stepCursor, $suspended->leafCount());
                    $decided = $this->decidedMember($suspended, $raceSteps, $raceSequence);
                    if ($decided !== null) {
                        $suspended = $this->resume($execution, $businessReplayClock, $decided);
                        continue;
                    }
                }
                if ($suspended instanceof ParallelWorkflowCommand) {
                    $policy = $suspended->failurePolicy;
                    $settle = $policy === ParallelGroupPolicies::SETTLE;
                    $baseSequence = !$strictSequences && isset($steps[$stepCursor])
                        ? $steps[$stepCursor]['sequence'] : $nextSequence;
                    $descriptors = $suspended->leafDescriptors($baseSequence);
                    $preparedGroup = false;
                    foreach ($descriptors as $offset => $descriptor) {
                        if ($descriptor['operation']->command->type === 'record_local_activity') {
                            $uncovered = $this->uncoveredStep('record_local_activity');
                            if ($uncovered !== null && ($steps[$stepCursor + $offset]['resolved'] ?? false) === false) {
                                return $this->result($commands, $context, $uncovered);
                            }
                            if ($suspended->mode !== 'all') {
                                throw new WorkflowClaimAborted(
                                    "local_activity_race_not_supported: a race can't have a local activity. Use a normal activity in it.",
                                );
                            }
                            $preparedGroup = true;
                        }
                    }
                    if ($preparedGroup && count($descriptors) > 100) {
                        throw new WorkflowClaimAborted('prepared_local_group_limit_exceeded: atomic admission supports at most 100 members.');
                    }
                    $preparedCalls = [];
                    /** @var array<int, \Closure(): mixed> $results read when the workflow gets them */
                    $results = [];
                    $pending = false;
                    $matched = 0;
                    $failure = null;
                    $failures = [];
                    $resolvedOrders = [];
                    $clockMembers = [];
                    $missingMember = false;
                    /** @var array<int, array{command: WorkflowCommand, sequence: int}> $openConditions */
                    $openConditions = [];

                    foreach ($descriptors as $offset => $descriptor) {
                        $command = $descriptor['operation']->command;
                        $path = $descriptor['group_path'];
                        $step = $steps[$stepCursor + $offset] ?? null;
                        if ($step === null) {
                            $missingMember = true;
                            if ($preparedGroup) {
                                continue;
                            }
                            $metadata = $path[array_key_last($path)] ?? [];
                            $command = $command->withAttributes([
                                ...$metadata,
                                'parallel_group_path' => $path,
                            ]);
                            if ($command->type === 'open_condition_wait') {
                                $openConditions[$offset] = ['command' => $command, 'sequence' => $baseSequence + $offset];
                            } else {
                                $pending = true;
                            }
                            $this->appendWorkflowCommand($commands, $command, $taskQueue);
                            continue;
                        }

                        ++$matched;
                        if ($strictSequences && $step['sequence'] !== $baseSequence + $offset) {
                            throw new NonDeterministicWorkflow('Recorded parallel member belongs to a different authored call.', $baseSequence + $offset);
                        }
                        $this->assertCommandMatchesStep($command, $step);
                        $this->assertParallelPathMatches($step, $path);
                        if ($command->type === 'open_condition_wait') {
                            $this->assertConditionWaitCompatible($step, $command);
                        }
                        $nextSequence = max($nextSequence, $step['sequence'] + 1);

                        if (!$step['resolved']) {
                            if ($preparedGroup && $command->type === 'record_local_activity') {
                                $metadata = $path[array_key_last($path)] ?? [];
                                $preparedCalls[] = $this->preparedLocalCall($command->withAttributes([
                                    ...$metadata, 'parallel_group_path' => $path,
                                ]), $step['sequence'], PreparedLocalActivityCall::needsRecovery($history, $step['sequence']),
                                    $history, $cancellation, $context, $cancellationConsumed);
                            }
                            if ($command->type === 'open_condition_wait') {
                                $waitScope = $command->attributes['cancellation_scope_id'] ?? 'root';
                                if ($waitScope === 'root' || $committedScopes->pendingRequestForScope($waitScope, $scopes) === null) {
                                    $openConditions[$offset] = ['command' => $command, 'sequence' => $step['sequence']];
                                    continue;
                                }
                                // Its scope's pending cancellation ends this wait.
                            }
                            $pending = true;
                            continue;
                        }
                        foreach ($this->blockingResolutionOrders($step) as $order) {
                            $resolvedOrders[] = $order;
                        }
                        $clockMembers[] = ['step' => $step, 'path' => $path, 'offset' => $offset];
                        if ($step['failure'] instanceof Throwable) {
                            $failures[$offset] = $step['failure'];
                            if ($policy === ParallelGroupPolicies::CANCEL_REMAINING) {
                                $event = $history[$step['resolution_order']] ?? [];
                                if (isset($event['payload']['parallel_group_cancellation'])) {
                                    continue;
                                }
                            }
                            if ($failure === null
                                || $step['resolution_order'] < $failure['resolution_order']
                                || ($step['resolution_order'] === $failure['resolution_order'] && $offset < $failure['offset'])) {
                                $failure = [
                                    'exception' => $step['failure'],
                                    'resolution_order' => $step['resolution_order'],
                                    'offset' => $offset,
                                ];
                            }
                            continue;
                        }

                        $results[$offset] = fn (): mixed => $this->bindRecordedResult($command, $step);
                    }

                    $stepCursor += $matched;
                    $nextSequence = max($nextSequence, $baseSequence + count($descriptors));
                    if ($preparedGroup && $missingMember) {
                        if ($matched !== 0) {
                            throw new NonDeterministicWorkflow(
                                'Prepared local group history is missing a declared member.', $baseSequence,
                                'all parallel members scheduled', 'partial prepared local group',
                                'parallel_group_partially_scheduled',
                            );
                        }
                        $groupCommands = [];
                        foreach ($descriptors as $offset => $descriptor) {
                            $path = $descriptor['group_path'];
                            $metadata = $path[array_key_last($path)] ?? [];
                            $command = $descriptor['operation']->command->withAttributes([
                                ...$metadata, 'parallel_group_path' => $path,
                            ]);
                            if ($command->type === 'record_local_activity') {
                                $call = $this->preparedLocalCall($command, $baseSequence + $offset, false,
                                    $history, $cancellation, $context, $cancellationConsumed);
                                $preparedCalls[] = $call;
                                $groupCommands[] = $this->encoded($command, fn (): array => [...$call->descriptor($this->codec), 'type' => 'prepare_local_activity']);
                            } else {
                                $this->appendWorkflowCommand($groupCommands, $command, $taskQueue);
                            }
                        }

                        return $this->result($commands, $context, preparedLocalActivityGroup: new PreparedLocalActivityGroup(
                            $baseSequence, count($descriptors), $groupCommands, $preparedCalls, false,
                        ));
                    }
                    if ($missingMember && $failure !== null) {
                        throw new NonDeterministicWorkflow(
                            'Parallel history contains a failure before every declared member was durably scheduled.',
                            $baseSequence,
                            'all parallel members scheduled',
                            'failed group with missing members',
                            'parallel_group_partially_scheduled',
                        );
                    }
                    if ($suspended->mode === 'select') {
                        $groupId = $descriptors[0]['group_path'][0]['parallel_group_id'] ?? null;
                        $winner = is_string($groupId) ? ($selectionResolutions[$groupId] ?? null) : null;
                        if (is_array($winner)) {
                            $winner = $this->validatedSelectionResolution(
                                $suspended,
                                $baseSequence,
                                $winner,
                                $stepsBySequence,
                                $history,
                                $selectionOperationIdentities,
                            );
                            ksort($failures);
                            $selection = $suspended->selectionResult(
                                $baseSequence,
                                $winner,
                                $results,
                                $failures,
                                $context->workflowId,
                                $context->runId,
                                $selectionOperationIdentities,
                            );
                            $this->validateSelectionCancellationsForHandles(
                                $selection->handles,
                                $selectionCancellations,
                            );
                            if (isset($history[$winner['_resolution_order']]['payload']['resolved_at'])) {
                                // The workflow went on in the task that found the condition true.
                                $this->advanceCancellationClock($context, $history, [$winner['_resolution_order']]);
                                $businessReplayClock->consumeCondition(['resolution_order' => $winner['_resolution_order'], 'sequence' => $baseSequence]);
                                $suspended = $this->resume($execution, $businessReplayClock, $selection);
                                continue;
                            }
                            $markerOrder = $selectionResolutionOrders[(string) $groupId];
                            $this->advanceCancellationClock($context, $history, [$markerOrder]);
                            $clockStep = $markerOrder > $winner['_resolution_order']
                                ? ['shape' => 'selection', 'sequence' => $baseSequence, 'resolution_order' => $markerOrder]
                                : null;
                            $suspended = $this->resumeExecution($execution, $businessReplayClock, $selection, $clockStep);
                            continue;
                        }
                        foreach ($openConditions as $offset => $condition) {
                            if (self::conditionHolds($condition['command'], $messages)) {
                                $commands[] = self::resolveConditionWait($condition['sequence']);
                                $canBeLate = true;
                                $suspended = $this->resumeInThisTask($execution, $businessReplayClock, $context, $task,
                                    $suspended->selectionWonBy($baseSequence, $offset, $results, $failures, $context, $selectionOperationIdentities));
                                continue 2;
                            }
                        }

                        return $waits();
                    }
                    if ($failure !== null && !$settle) {
                        $this->advanceCancellationClock($context, $history, array_values(array_filter($resolvedOrders,
                            static fn (int $order): bool => $order <= $failure['resolution_order'])));
                        $suspended = $this->throwGroupIntoExecution($execution, $businessReplayClock, $failure['exception'],
                            $clockMembers, count($descriptors), $failure['resolution_order']);
                        continue;
                    }
                    if ($preparedCalls !== []) {
                        return $this->result($commands, $context, preparedLocalActivityGroup: new PreparedLocalActivityGroup(
                            $baseSequence, count($descriptors), [], $preparedCalls, true,
                        ));
                    }
                    $endedNow = false;
                    foreach ($openConditions as $offset => $condition) {
                        if (self::conditionHolds($condition['command'], $messages)) {
                            $commands[] = self::resolveConditionWait($condition['sequence']);
                            $canBeLate = true;
                            $results[$offset] = static fn (): bool => true;
                            $endedNow = true;
                        } else {
                            $pending = true;
                        }
                    }
                    if ($pending) {
                        return $waits();
                    }

                    ksort($results);
                    $results = array_map(static fn (\Closure $read): mixed => $read(), $results);
                    $this->advanceCancellationClock($context, $history, $resolvedOrders);
                    $groupResult = $settle ? $suspended->settledResults($results, $failures)
                        : $suspended->nestedResults(array_values($results));
                    if ($endedNow) {
                        $suspended = $this->resumeInThisTask($execution, $businessReplayClock, $context, $task, $groupResult);
                        continue;
                    }
                    $suspended = $this->resumeGroupExecution($execution, $businessReplayClock,
                        $groupResult, $clockMembers, count($descriptors));
                    continue;
                }

                if ($suspended instanceof DurableOperationHandle) {
                    $this->assertDurableHandleExecutionIdentity($suspended, $context);
                    $resolution = $this->durableHandleResolution(
                        $suspended,
                        $stepsBySequence,
                        $selectionCancellations,
                        $selectionCancellationOrders,
                    );
                    if (($suspended->kind === 'child' && $suspended->size === 1)
                        || ($suspended->operation instanceof ParallelWorkflowCommand
                            && $suspended->operation->containsOnlyChildWorkflows())) {
                        $handle = [
                            'selection_group_id' => $suspended->selectionGroupId,
                            'member_base_sequence' => $suspended->baseSequence,
                            'member_size' => $suspended->size,
                            'operation_identity' => $suspended->identity,
                            'await_position' => $nextSequence,
                            'status' => 'waiting',
                        ];
                        $activePosition = $this->activeSelectionChildAwaitPosition($history, $handle);
                        if ($activePosition !== null) {
                            $handle['await_position'] = $activePosition;
                        }
                        if (!$resolution['resolved']) {
                            $context?->rememberSelectionChildAwait($handle);
                        } elseif ($activePosition !== null) {
                            $handle['status'] = 'resumed';
                            $context?->rememberSelectionChildAwait($handle);
                        }
                    }
                    if (!$resolution['resolved']) {
                        return $waits();
                    }
                    $this->advanceCancellationClock($context, $history, $resolution['resolution_orders']);
                    $suspended = $resolution['failure'] instanceof Throwable
                        ? $this->throwIntoExecution($execution, $businessReplayClock, $resolution['failure'])
                        : $this->resumeExecution($execution, $businessReplayClock, ($resolution['value'])());
                    continue;
                }

                if ($suspended instanceof CancelDurableOperationCommand) {
                    $this->assertDurableHandleExecutionIdentity($suspended->handle, $context);
                    // The Server records nothing for a step that has ended, so the command would come back with every task.
                    if (!$this->durableHandleResolution($suspended->handle, $stepsBySequence, $selectionCancellations, $selectionCancellationOrders)['resolved']) {
                        $commands[] = $suspended->toWire();
                    }
                    $suspended = $this->resumeExecution($execution, $businessReplayClock, null);
                    continue;
                }

                if (!$suspended instanceof WorkflowCommand) {
                    throw new NonDeterministicWorkflow('Workflow suspended with an unsupported value instead of WorkflowCommand.');
                }

                if ($suspended->type === 'open_cancellation_scope') {
                    $step = $steps[$stepCursor] ?? null;
                    if ($step === null) {
                        if ($completedHistory) {
                            throw new NonDeterministicWorkflow('Completed history has no authored scope opening.', $nextSequence);
                        }

                        return $this->result($commands, $context, cancellationScopeOpening: new CancellationScopeOpening(
                            $nextSequence, (string) $suspended->attributes['parent_scope_id'], (bool) $suspended->attributes['shield_parent'],
                        ));
                    }
                    if ($step['shape'] !== 'cancellation_scope' || $step['sequence'] !== $nextSequence
                        || ($step['scope_parent'] ?? null) !== $suspended->attributes['parent_scope_id']) {
                        throw new NonDeterministicWorkflow('Authored scope opening or parent changed.', $nextSequence,
                            reason: 'cancellation_scope_opening_changed');
                    }
                    ++$stepCursor;
                    ++$nextSequence;
                    $suspended = $this->resumeExecution($execution, $businessReplayClock, $step['value']);
                    continue;
                }
                if ($suspended->type === 'continue_as_new') {
                    $this->assertCancellationConsumed($cancellation, $cancellationConsumed);
                    $this->assertNoRemainingSteps($steps, $stepCursor, 'continue_as_new');
                    $this->continuedAsNew = true;
                    if ($recordedContinueAsNew !== null) {
                        $authored = $suspended->attributes['target_build'] ?? ContinueAsNewTargetBuild::Inherited->value;
                        if ($authored !== $recordedContinueAsNew->value) {
                            throw new NonDeterministicWorkflow('The authored continuation changed after its build transition was recorded.',
                                $nextSequence, reason: 'continue_as_new_target_changed');
                        }
                        if ($hasBuildTransition || isset($suspended->attributes['target_build'])) {
                            if ($commands !== []) {
                                throw new NonDeterministicWorkflow('The recorded build transition cannot follow new commands.',
                                    $nextSequence, reason: 'continue_as_new_target_changed');
                            }

                            return $this->result([], $context);
                        }
                    } elseif ($completedHistory) {
                        throw new NonDeterministicWorkflow('A completed workflow cannot replay as a continuation.',
                            $nextSequence, reason: 'continue_as_new_target_changed');
                    }
                    $this->assertNoForgottenSteps($context, $history);
                    $first = $completedHistory || ($cancellation->request !== null && !$cancellationConsumed) ? null
                        : $this->beforeTheRunEnds($commands, $nextSequence, $context, $committedScopes, $scopes, self::openSteps(array_slice($steps, 0, $stepCursor), $commands, $history), $consumedScopeDeliveries);
                    if ($first !== null) {
                        return $first;
                    }
                    $this->appendWorkflowCommand($commands, $suspended, $taskQueue);

                    return $this->result($commands, $context);
                }

                if ($suspended->type === 'record_version_marker') {
                    $changeId = (string) $suspended->attributes['change_id'];
                    $min = (int) $suspended->attributes['min_supported'];
                    $max = (int) $suspended->attributes['max_supported'];
                    $decision = $versionDecisions[$changeId] ?? null;
                    if ($decision !== null) {
                        $this->assertVersionDecisionCompatible($changeId, $decision, $suspended);
                        $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->versionResult($decision['version']));
                        continue;
                    }

                    $step = $steps[$stepCursor] ?? null;
                    if ($step !== null && $step['shape'] === 'version_marker') {
                        if ($step['detail'] !== $changeId) {
                            throw new NonDeterministicWorkflow(
                                "Recorded version marker {$step['detail']} does not match change ID {$changeId}.",
                                $step['sequence'], $step['detail'], $changeId, 'version_change_id_mismatch',
                            );
                        }
                        $version = (int) $step['value'];
                        $this->assertVersionSupported($changeId, $version, $min, $max, $step['sequence']);
                        ++$stepCursor;
                        $nextSequence = max($nextSequence, $step['sequence'] + 1);
                        $versionDecisions[$changeId] = ['version' => $version, 'sequence' => $step['sequence']];
                        $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->versionResult($version));
                        continue;
                    }

                    $record = $step === null && !$completedHistory;
                    $version = $record ? $max : -1;
                    $this->assertVersionSupported($changeId, $version, $min, $max, $step['sequence'] ?? null);
                    if ($record) {
                        $suspended = $suspended->withAttributes(['version' => $version]);
                        $this->appendWorkflowCommand($commands, $suspended, $taskQueue);
                        ++$nextSequence;
                    }
                    $versionDecisions[$changeId] = ['version' => $version, 'sequence' => $step['sequence'] ?? null];
                    $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->versionResult($version));
                    continue;
                }

                if ($suspended->type === 'await_child_workflow') {
                    // A started child's await consumes no sequence: it reads the
                    // original call's resolution, through continuation and retries.
                    $awaited = $stepsBySequence[$suspended->attributes['sequence']] ?? null;
                    if (($awaited['shape'] ?? null) !== 'child_workflow') {
                        throw new NonDeterministicWorkflow('An awaited child workflow has no recorded child call.',
                            (int) $suspended->attributes['sequence'], reason: 'child_workflow_handle_mismatch');
                    }
                    if ($awaited['resolved'] !== true) {
                        return $waits();
                    }
                    $this->advanceCancellationClock($context, $history, $this->blockingResolutionOrders($awaited));
                    $suspended = $awaited['failure'] instanceof Throwable
                        ? $this->throwIntoExecution($execution, $businessReplayClock, $awaited['failure'], $awaited)
                        : $this->resumeExecution($execution, $businessReplayClock, $this->bindRecordedResult($suspended, $awaited), $awaited);
                    continue;
                }

                $step = $steps[$stepCursor] ?? null;
                if ($step !== null) {
                    if ($strictSequences && $step['sequence'] !== $nextSequence) {
                        throw new NonDeterministicWorkflow('Recorded result belongs to a different authored call.', $nextSequence);
                    }
                    $this->assertCommandMatchesStep($suspended, $step);
                    if ($step['value'] instanceof ServiceOperationHistory) {
                        $step = array_replace($step, $step['value']->delivery($suspended));
                    }
                    if ($step['parallel_path'] !== []) {
                        throw new NonDeterministicWorkflow(
                            'Recorded parallel-group history was replaced by a sequential workflow operation.',
                            $step['sequence'],
                            'parallel barrier',
                            $suspended->historyShape,
                            'parallel_group_missing_from_workflow',
                        );
                    }
                    ++$stepCursor;
                    $nextSequence = max($nextSequence, $step['sequence'] + 1);
                    if ($suspended->type === 'start_child_workflow' && ($suspended->attributes['await'] ?? null) === 'started') {
                        $identity = $this->stepChildIdentity($step);
                        if ($identity === null) {
                            throw new NonDeterministicWorkflow('A committed child start lacks its child call, instance or run identity.',
                                $step['sequence'], reason: 'child_start_identity_missing');
                        }
                        $suspended = $this->resumeExecution($execution, $businessReplayClock, new ChildWorkflowHandle($context, $step['sequence'], $identity));
                        continue;
                    }
                    if ($suspended->type === 'open_condition_wait') {
                        $this->assertConditionWaitCompatible($step, $suspended);
                        if (!$step['resolved']) {
                            return $waits();
                        }
                        $this->advanceCancellationClock($context, $history, $this->blockingResolutionOrders($step));
                        if ($step['failure'] instanceof Throwable) {
                            $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $step['failure'], $step);
                            continue;
                        }
                        $businessReplayClock->consumeCondition($step);
                        $suspended = $this->resume($execution, $businessReplayClock, $step['value']);
                        continue;
                    }
                    if ($step['resolved'] === false) {
                        if ($suspended->isPreparedLocalActivity()) {
                            $uncovered = $this->uncoveredStep($suspended->type);
                            if ($uncovered !== null) {
                                return $this->result($commands, $context, $uncovered);
                            }
                            return $this->result($commands, $context, preparedLocalActivity: $this->preparedLocalCall(
                                $suspended, $step['sequence'], PreparedLocalActivityCall::needsRecovery($history, $step['sequence']),
                                $history, $cancellation, $context, $cancellationConsumed,
                            ));
                        }
                        return $waits();
                    }
                    if ($suspended->type !== 'record_local_activity' || $suspended->isPreparedLocalActivity()) {
                        $this->advanceCancellationClock($context, $history, $this->blockingResolutionOrders($step));
                    }
                    if ($step['failure'] instanceof Throwable) {
                        try {
                            $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $step['failure'], $step);
                        } catch (Throwable $failure) {
                            $activityId = $failure instanceof ActivityFailed && is_array($failure->failure)
                                ? ($failure->failure['activity_execution_id'] ?? null)
                                : null;
                            if ($failure === $step['failure']
                                && $failure instanceof ActivityFailed
                                && $failure->historyEventType === 'ActivityFailed'
                                && is_string($activityId)
                                && $activityId !== ''
                            ) {
                                $this->forgottenStepBehind($failure, $execution, $context, $history);

                                return $this->result($commands, $context, $failure, $step['sequence'], $activityId);
                            }

                            throw $failure;
                        }
                    } else {
                        $suspended = $this->resumeExecution($execution, $businessReplayClock, $this->bindRecordedResult($suspended, $step), $step);
                    }
                    continue;
                }

                // Only a new step sends a payload. One from before protection was turned on is in history and replays.
                $uncovered = $this->uncoveredStep(isset($suspended->attributes['workflow_stream']) ? 'workflow_stream' : $suspended->type);
                if ($uncovered !== null) {
                    return $this->result($commands, $context, $uncovered);
                }
                if ($recordConditionEnds && $canBeLate && in_array($suspended->type, ['record_side_effect', 'record_local_activity'], true)) {
                    // The Server refuses the end of a condition whose race or time limit was decided meanwhile. This step would run again then.
                    return self::toRecordFirst($commands, $nextSequence, $context);
                }
                if ($suspended->type === 'record_side_effect') {
                    if (!$allowNewSideEffects) {
                        // A speculative continuation cannot record this callback's result.
                        return $this->result([], $context);
                    }
                    $suspended = $suspended->resolveSideEffect();
                }
                if ($suspended->type === 'record_local_activity') {
                    if ($suspended->isPreparedLocalActivity()) {
                        return $this->result($commands, $context, preparedLocalActivity: $this->preparedLocalCall(
                            $suspended, $nextSequence, false, $history, $cancellation, $context, $cancellationConsumed,
                        ));
                    }
                    $limits = $this->payloadLimits === null ? null : ($this->payloadLimits)();
                    if (self::recordsFirst($commands, $size, $limits)) {
                        // If the Server can't record it now, the task fails before the local activity has run.
                        return self::toRecordFirst($commands, $nextSequence, $context);
                    }
                    try {
                        $suspended = $suspended->resolveLocalActivity($this->codec, $limits, $this->storeFirst);
                    } catch (Throwable $failure) {
                        if ($failure instanceof CodecException || $failure instanceof \JsonException) {
                            throw UnencodableStep::of($suspended, $failure);
                        }
                        if ($this->unrecorded !== null) {
                            return $this->result($commands, $context, $failure); // An earlier local activity has run in this task.
                        }
                        throw $failure;
                    }
                    $this->appendWorkflowCommand($commands, $suspended, $taskQueue);
                    ++$nextSequence;
                    $this->unrecorded = self::toRecordFirst($commands, $nextSequence, $context);
                    try {
                        if ($suspended->localResult instanceof Throwable) {
                            $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $suspended->localResult);
                        } else {
                            $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->localResult);
                        }
                    } catch (Throwable $failure) {
                        if ($context->undeclaredSignal() !== null || $this->forgottenStepBehind($failure, $execution, $context, $history) !== null) {
                            throw $failure;
                        }

                        return $this->result($commands, $context, $failure);
                    }
                    continue;
                }
                $this->appendWorkflowCommand($commands, $suspended, $taskQueue);
                ++$nextSequence;
                if (in_array($suspended->type, ['record_side_effect', 'upsert_memo', 'upsert_search_attributes', 'request_scope_cancellation'], true)) {
                    $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->localResult);
                    continue;
                }
                if ($suspended->type === 'open_condition_wait' && self::conditionHolds($suspended, $messages)) {
                    $commands[] = self::resolveConditionWait($nextSequence - 1);
                    $suspended = $this->resumeInThisTask($execution, $businessReplayClock, $context, $task, true);
                    continue;
                }

                return $waits();
            }
        } catch (NonDeterministicWorkflow $mismatch) {
            $source = WorkflowFiberSuspension::workflowSource($execution);
            if ($source !== null) {
                $mismatch->recordWorkflowSource($source);
            }

            throw self::taskFault($context) ?? $mismatch;
        } catch (Throwable $failure) {
            $fault = self::taskFault($context);
            $undeclared = $fault === null ? $context?->undeclaredSignal() : null;
            if ($undeclared !== null) {
                throw $undeclared;
            }
            // The forgotten step can be the value that no payload holds.
            $fault = $context?->historyPayloadFault() ?? $this->forgottenStepBehind($failure, $execution, $context, $history) ?? $fault;
            $first = $fault === null && $execution->isTerminated() && !$completedHistory && !isset($steps[$stepCursor]) && ($cancellation->request === null || $cancellationConsumed)
                ? $this->beforeTheRunEnds($commands, $nextSequence, $context, $committedScopes, $scopes, self::openSteps(array_slice($steps, 0, $stepCursor), $commands, $history), $consumedScopeDeliveries) : null;
            if ($first !== null) {
                return $first;
            }
            if ($fault === null && $commands !== [] && $execution->isTerminated() && !$completedHistory && !isset($steps[$stepCursor])
                && !$failure instanceof ActivityResultTypeMismatch && !$failure instanceof HistoryPayloadTypeMismatch
                && !$failure instanceof ReplayClockUnavailable && !$failure instanceof StepNeverStarted
                && !$failure instanceof WorkflowClaimAborted) {
                return $this->result($commands, $context, $failure); // What the workflow did in this task comes before its error.
            }
            throw $fault ?? $failure;
        }
        // Workflow code that caught the fault and then ended early must not look like a history mismatch.
        $fault = self::taskFault($context);
        if ($fault !== null) {
            throw $fault;
        }

        $this->assertCancellationConsumed($cancellation, $cancellationConsumed);
        foreach ($scopeDeliveries as $sequence => $_delivery) {
            if (!isset($consumedScopeDeliveries[$sequence])) {
                throw new NonDeterministicWorkflow('Workflow terminated without replaying its committed scope cancellation boundary.', $sequence,
                    reason: 'cancellation_scope_boundary_mismatch');
            }
        }
        foreach ($committedScopes->preparations as $preparation) {
            if (!isset($consumedScopeDeliveries[$preparation['boundary']->sequence])) {
                throw new NonDeterministicWorkflow('Workflow terminated without selecting its original prepared scope boundary.',
                    $preparation['boundary']->sequence, reason: 'cancellation_scope_boundary_mismatch');
            }
        }
        $this->assertNoRemainingSteps($steps, $stepCursor, 'complete_workflow');
        if (!$completedHistory && ($cancellation->request === null || $cancellationConsumed)) {
            $first = $this->beforeTheRunEnds($commands, $nextSequence, $context, $committedScopes, $scopes, self::openSteps(array_slice($steps, 0, $stepCursor), $commands, $history), $consumedScopeDeliveries);
            if ($first !== null) {
                return $first;
            }
        }
        if ($recordedContinueAsNew !== null) {
            throw new NonDeterministicWorkflow('Workflow replay finished without its recorded continue-as-new.',
                $nextSequence, reason: 'continue_as_new_target_changed');
        }
        $undeclared = $context->undeclaredSignal();
        if ($undeclared !== null) {
            throw $undeclared;
        }
        $this->assertNoForgottenSteps($context, $history);
        $result = $execution->getReturn();
        if ($result instanceof \Generator) {
            throw new LogicException(
                'Workflow handlers must call WorkflowContext operations directly; Generator results are not supported.',
            );
        }
        $commands[] = $this->encoded(null, fn (): array => $this->completeCommand($result));

        return $this->result($commands, $context);
    }

    /** Whether the workflow goes on as soon as the step has started. */
    private static function startsWithoutWaiting(mixed $command): bool
    {
        return $command instanceof WorkflowCommand && $command->type === 'start_child_workflow'
            && ($command->attributes['await'] ?? null) === 'started';
    }

    /**
     * Whether the workflow went on from this call before the cancellation arrived at the next step. An await() of a step
     * that has started before, a cancel() and a repeated version take no place in history, so they stand at the place of the
     * next step.
     *
     * @param array<int, array<string, mixed>> $stepsBySequence
     * @param array<string, array<string, mixed>> $selectionCancellations
     * @param array<string, int> $selectionCancellationOrders
     * @param array<string, array{version: int, sequence: ?int}> $versionDecisions
     */
    private function goesOnBefore(mixed $command, CancellationDelivery $delivery, bool $shielded,
        array $stepsBySequence, array $selectionCancellations, array $selectionCancellationOrders, array $versionDecisions): bool
    {
        if ($command instanceof DurableOperationHandle) {
            $awaited = $command->baseSequence;
            $ended = $this->durableHandleResolution($command, $stepsBySequence, $selectionCancellations, $selectionCancellationOrders)['resolved'];
        } elseif ($command instanceof WorkflowCommand && $command->type === 'await_child_workflow') {
            $awaited = (int) $command->attributes['sequence'];
            $ended = $stepsBySequence[$awaited]['resolved'] ?? false;
        } else {
            return $command instanceof CancelDurableOperationCommand || ($command instanceof WorkflowCommand
                && $command->type === 'record_version_marker' && isset($versionDecisions[(string) $command->attributes['change_id']]));
        }

        return $ended && ($delivery->callKind !== 'selection_handle' || $delivery->operationSequence !== $awaited || $shielded);
    }

    /** Whether a shield keeps this delivery from the current call. A shield further out, around the cancelled scope, doesn't. */
    private function isShieldedFromDelivery(WorkflowContext $context, CancellationDelivery $delivery, ?CommittedCancellationScopeHistory $committedScopes): bool
    {
        foreach ($committedScopes->preparations ?? [] as $preparation) {
            if ($preparation['boundary'] == $delivery) {
                return $context->isShieldedFrom($preparation['context']->rootScopeId);
            }
        }

        return $context->isCancellationShielded();
    }

    /**
     * Whether the delivery only ends a member of a group. A workflow that waits for the group gets its cancellation at the
     * whole group. A started child looks the same in history whether it was awaited or not, so its call decides.
     *
     * @param array<string, mixed>|null $step
     */
    private static function endsAnOpenStep(CancellationDelivery $delivery, ?array $step): bool
    {
        return !in_array($delivery->callKind, ['parallel', 'selection_handle'], true) && ($step['parallel_path'] ?? []) !== [];
    }

    /**
     * What has to happen before the run ends, so that the open steps of a cancelled scope don't outlive it. A request
     * that this task makes has to be recorded first. The Server then creates the task that delivers it.
     *
     * @param list<array<string, mixed>> $commands
     * @param list<array<string, mixed>> $steps the open steps
     * @param array<int, true> $passed the boundaries of deliveries that no call gets
     */
    private function beforeTheRunEnds(
        array $commands,
        int $nextSequence,
        ?WorkflowContext $context,
        ?CommittedCancellationScopeHistory $committedScopes,
        CancellationScopeHistory $scopes,
        array $steps,
        array $passed,
    ): ?ReplayResult {
        $open = $this->openStepOfACancelledScope($context, $committedScopes, $scopes, $steps, $passed);
        if ($open !== null) {
            return new ReplayResult($commands, $context?->messageStreamCursorAcknowledgements() ?? [], $context?->messageStreamPendingWaits() ?? [],
                cancellationScopeDelivery: $open, nextSequence: $nextSequence);
        }
        foreach ($commands as $command) {
            if (($command['type'] ?? null) !== 'request_scope_cancellation') {
                continue;
            }
            foreach ($steps as $step) {
                if (self::reaches($command['scope_id'], $step['cancellation_scope_id'], $scopes)) {
                    return $this->result($commands, $context);
                }
            }
        }

        return null;
    }

    /**
     * The delivery that ends the open steps of a cancelled scope whose body is over: a started child, or a step that
     * lost a race. The workflow doesn't wait in that scope any more, so no call of it could get the cancellation.
     *
     * @param list<array<string, mixed>> $steps the open steps
     * @param array<int, true> $passed the boundaries of deliveries that no call gets
     * @param bool $awaited whether the workflow awaits these steps, and so has to get their end
     */
    private function openStepOfACancelledScope(
        ?WorkflowContext $context,
        ?CommittedCancellationScopeHistory $committedScopes,
        CancellationScopeHistory $scopes,
        array $steps,
        array $passed,
        bool $awaited = false,
    ): ?CancellationScopeDeliveryIntent {
        if ($context === null || $committedScopes === null || !$committedScopes->hasPendingRequests()) {
            return null;
        }
        $prepared = $this->preparedDeliveryOfALeftScope($context, $committedScopes, $passed);
        if ($prepared !== null) {
            return $prepared;
        }
        foreach ($steps as $step) {
            $pending = self::hadItsDelivery($step, $committedScopes) ? null
                : $committedScopes->pendingRequestForScope($step['cancellation_scope_id'], $scopes);
            if ($awaited && $pending !== null && $context->isInScope($pending['context']->scopeId)) {
                // The workflow is still in the scope that the request came from, so only the step's own scope gets it.
                $pending = $committedScopes->pendingRequestForScope($step['cancellation_scope_id'], $scopes, $step['cancellation_scope_id']);
            }
            if ($pending === null || $context->isInScope($pending['context']->scopeId)) {
                continue;
            }
            $request = $pending['context'];

            return new CancellationScopeDeliveryIntent($request, CancellationDelivery::fromPayload([
                'workflow_command_id' => $request->requestId, 'sequence' => $step['sequence'], 'call_kind' => $step['open_kind'],
            ]));
        }

        return null;
    }

    /**
     * A delivery that was prepared for a scope which the workflow has left since, in the order of the preparations. The
     * Server holds it until a child with `wait_cancellation_completed` has ended.
     *
     * @param array<int, true> $passed the boundaries of deliveries that no call gets
     * @param string|null $around only a scope inside this one
     */
    private function preparedDeliveryOfALeftScope(
        WorkflowContext $context,
        CommittedCancellationScopeHistory $committedScopes,
        array $passed,
        ?string $around = null,
        ?CancellationScopeHistory $scopes = null,
    ): ?CancellationScopeDeliveryIntent {
        foreach ($committedScopes->preparations as $scopeId => $preparation) {
            if ($committedScopes->isPending($scopeId) && isset($passed[$preparation['boundary']->sequence]) && !$context->isInScope($scopeId)
                && ($around === null || ($scopeId !== $around && $scopes !== null && self::reaches($around, $scopeId, $scopes)))) {
                return new CancellationScopeDeliveryIntent($preparation['context'], $preparation['boundary'], $preparation['event']['id'],
                    new DateTimeImmutable($preparation['event']['payload']['authority_deadline_at']));
            }
        }

        return null;
    }

    /**
     * The open steps that the workflow awaits, but not in their scope, which is cancelled. A shield holds a
     * request from around it back, so in a shield it's only those whose scope was cancelled by itself.
     *
     * @param list<array<string, mixed>> $steps the open steps
     * @param array<string, true> $cancelledAgain the scopes that the workflow cancelled when they had a request already
     * @return list<array<string, mixed>>
     */
    private function awaitedStepsOfCancelledScopes(mixed $command, WorkflowContext $context, array $steps,
        CommittedCancellationScopeHistory $committedScopes, CancellationScopeHistory $scopes, array $cancelledAgain): array
    {
        [$first, $count] = match (true) {
            $command instanceof WorkflowCommand && $command->type === 'await_child_workflow' => [$command->attributes['sequence'], 1],
            $command instanceof DurableOperationHandle => [$command->baseSequence,
                $command->operation instanceof ParallelWorkflowCommand ? count($command->operation->leafDescriptors($command->baseSequence)) : 1],
            default => [0, 0],
        };

        return array_values(array_filter($steps, static function (array $step) use ($first, $count, $context, $committedScopes, $scopes, $cancelledAgain): bool {
            $pending = $committedScopes->pendingRequestForScope($step['cancellation_scope_id'], $scopes);
            if ($step['sequence'] < $first || $step['sequence'] >= $first + $count
                || $pending === null || $context->isInScope($step['cancellation_scope_id'])) {
                return false;
            }

            return !$context->isCancellationShielded()
                || ($pending['context']->rootScopeId !== 'root' && !$context->isInScope($pending['context']->scopeId))
                || array_filter(array_keys($cancelledAgain), static fn (string $scopeId): bool => self::reaches($scopeId, $step['cancellation_scope_id'], $scopes)) !== [];
        }));
    }

    /**
     * Whether a step was asked to stop with its own scope. The cancellation of a scope around it adds nothing then.
     *
     * @param array<string, mixed> $step
     */
    private static function hadItsDelivery(array $step, CommittedCancellationScopeHistory $committedScopes): bool
    {
        foreach ($committedScopes->deliveries as $delivery) {
            if (isset($committedScopes->scopeStatesForDelivery($delivery)[$step['cancellation_scope_id']])) {
                return true;
            }
        }

        return false;
    }

    /**
     * The open steps in a scope, each with its call kind. With $history, only those that a cancellation of their scope stops.
     *
     * @param list<array<string, mixed>> $steps the recorded steps that the workflow has passed
     * @param list<array<string, mixed>> $commands what this task has done so far: a condition that it ends isn't open
     * @param list<array<string, mixed>>|null $history
     * @return list<array<string, mixed>>
     */
    private static function openSteps(array $steps, array $commands, ?array $history = null): array
    {
        $ended = array_column(array_filter($commands, static fn (array $command): bool => $command['type'] === 'resolve_condition_wait'), 'sequence');
        $open = [];
        foreach ($steps as $step) {
            $kind = $step['resolved'] || in_array($step['sequence'], $ended, true) || ($step['cancellation_scope_id'] ?? 'root') === 'root' ? null : match ($step['shape']) {
                'activity' => 'activity', 'timer' => 'timer', 'child_workflow' => 'child', 'condition_wait' => 'condition', default => null,
            };
            if ($kind !== null && ($history === null || !self::runsOnWhenCancelled($step['sequence'], $history))) {
                $open[] = ['open_kind' => $kind] + $step;
            }
        }

        return $open;
    }

    /** Whether a cancellation of the scope reaches the other one, which is the same or lies in it without a shield between them. */
    private static function reaches(string $scopeId, string $member, CancellationScopeHistory $scopes): bool
    {
        $openings = array_column($scopes->openings, null, 'scope_id');
        while ($member !== $scopeId) {
            if (!isset($openings[$member]) || $openings[$member]['shield_parent']) {
                return false;
            }
            $member = $openings[$member]['parent_scope_id'];
        }

        return true;
    }

    /**
     * Whether a cancellation leaves the step alone: its policy is `abandon`, or it runs in the workflow's own process.
     *
     * @param list<array<string, mixed>> $history
     */
    private static function runsOnWhenCancelled(int $sequence, array $history): bool
    {
        foreach ($history as $event) {
            $payload = $event['payload'] ?? null;
            if (!is_array($payload) || ($payload['sequence'] ?? null) !== $sequence) {
                continue;
            }
            $kind = $event['event_type'] ?? $event['type'] ?? null;
            if ($kind === 'ChildWorkflowScheduled') {
                return ($payload['cancellation_policy'] ?? CancellationPolicy::Abandon->value) === CancellationPolicy::Abandon->value;
            }
            if ($kind === 'ActivityScheduled') {
                $activity = is_array($payload['activity'] ?? null) ? $payload['activity'] : [];

                return ($payload['local_activity'] ?? false) === true
                    || ($payload['cancellation_policy'] ?? $activity['cancellation_policy'] ?? null) === CancellationPolicy::Abandon->value;
            }
        }

        return false;
    }

    /** @param list<array<string, mixed>> $history */
    private function assertNoForgottenSteps(?WorkflowContext $context, array $history): void
    {
        $forgotten = self::endedInHistory($history) ? null : $context?->forgottenSteps();
        if ($forgotten !== null) {
            throw $forgotten;
        }
    }

    /**
     * Code that uses a prepared step as if it were the result gets an `Error`, or a value that can't be encoded. That
     * would fail the run for good, so the forgotten step fails the workflow task instead, and the run can go on with
     * corrected code. Any other exception stays the result: a workflow may prepare a step and then fail before it
     * starts the step, for example because an activity failed. The worker logs the step that didn't start.
     *
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param list<array<string, mixed>> $history
     */
    private function forgottenStepBehind(Throwable $failure, Fiber $execution, ?WorkflowContext $context, array $history): ?StepNeverStarted
    {
        $forgotten = $execution->isTerminated() && !self::endedInHistory($history) ? $context?->forgottenSteps($failure) : null;
        if ($failure instanceof \Error
            || $failure instanceof UnencodableStep) {
            return $forgotten;
        }
        $this->stepsNotStarted = $forgotten->steps ?? [];

        return null;
    }

    /**
     * @internal The steps that the last replay's workflow had prepared and not started when it threw its exception.
     *
     * @return list<string>
     */
    public function takeStepsNotStarted(): array
    {
        [$steps, $this->stepsNotStarted] = [$this->stepsNotStarted, []];

        return $steps;
    }

    /**
     * @internal What the last replay's workflow did up to its last local activity, if one ran. The worker records it before
     * it reports a failure, because each new try of the task would run the local activity again (.github#1052). What came
     * after it can be the mistake, so corrected code may do something else there.
     */
    public function takeUnrecorded(): ?ReplayResult
    {
        [$unrecorded, $this->unrecorded] = [$this->unrecorded, null];

        return $unrecorded;
    }

    /**
     * Whether the Server should record the steps so far before the next local activity runs. Otherwise they could be too large for
     * one completion, write too many events, or need a storage that is away, and the local activity would run again with each new try.
     *
     * @param list<array<string, mixed>> $commands
     * @param array{int, int, int} $size
     */
    private static function recordsFirst(array $commands, array &$size, ?PayloadLimits $limits): bool
    {
        foreach (array_slice($commands, $size[0]) as $command) {
            $size = [$size[0] + 1, $size[1] + JsonDocument::size($command), $size[2] + self::historyEvents($command)];
        }

        return $limits !== null && ($size[1] > $limits->inline || $size[2] > self::EVENTS_AT_ONCE);
    }

    /**
     * How many events the Server writes for a step, at least.
     *
     * @param array<string, mixed> $command
     */
    private static function historyEvents(array $command): int
    {
        $attempts = $command['type'] === 'record_local_activity' ? $command['attempts'] ?? [] : [];

        return 1 + array_sum(array_map(static fn (array $attempt): int => 2 + count($attempt['heartbeats'] ?? []), $attempts));
    }

    /** @internal It couldn't be sent. */
    public function keepUnrecorded(?ReplayResult $unrecorded): void
    {
        $this->unrecorded = $unrecorded;
    }

    /** @param list<array<string, mixed>> $commands */
    private static function toRecordFirst(array $commands, int $nextSequence, WorkflowContext $context): ReplayResult
    {
        return new ReplayResult($commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
            nextSequence: $nextSequence, recordFirst: true);
    }

    /**
     * A run that already ended with a forgotten step still replays.
     *
     * @param list<array<string, mixed>> $history
     */
    private static function endedInHistory(array $history): bool
    {
        return array_intersect(['WorkflowCompleted', 'WorkflowFailed', 'WorkflowCancelled', 'WorkflowContinuedAsNew'],
            array_map(static fn (array $event): mixed => $event['event_type'] ?? $event['type'] ?? null, $history)) !== [];
    }

    /** @return list<WorkflowCommand> */
    private static function conditionsIn(mixed $suspended): array
    {
        $commands = $suspended instanceof ParallelWorkflowCommand
            ? array_map(static fn (array $leaf): WorkflowCommand => $leaf['operation']->command, $suspended->leafDescriptors(1)) : [$suspended];

        return array_values(array_filter($commands,
            static fn (mixed $command): bool => $command instanceof WorkflowCommand && $command->type === 'open_condition_wait'));
    }

    /** Whether the condition of an open wait is true now. */
    private static function conditionHolds(WorkflowCommand $condition, AppliedMessages $messages): bool
    {
        return $messages->live($condition->conditionSatisfied(...));
    }

    /** @return array{type: string, sequence: int} */
    private static function resolveConditionWait(int $sequence): array
    {
        return ['type' => 'resolve_condition_wait', 'sequence' => $sequence];
    }

    /**
     * The condition of a handle that lost its race. The race ended its wait, so awaiting it is a new wait.
     *
     * @param array<string, mixed>|null $step the condition's step in the race
     * @param array<string, mixed>|null $next the next recorded step
     * @param list<array<string, mixed>> $history
     * @param bool $cancelledHere whether a cancellation was delivered at the await() of a condition here
     */
    private function lostCondition(DurableOperationHandle $handle, ?array $step, ?array $next, array $history, bool $cancelledHere): ?WorkflowCommand
    {
        $command = $handle->operation instanceof DeferredWorkflowOperation ? $handle->operation->command : null;

        return $command?->type === 'open_condition_wait'
            && ($cancelledHere || ($step['resolved'] ?? false) !== true || self::awaitedWhileOpen($history, $step, $next)) ? $command : null;
    }

    /**
     * Whether the workflow took its next step while the wait of a condition that had lost its race was still open. The
     * wait ended later, for example with its cancellation scope. The next step is then the await() of the condition.
     *
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed>|null $lost the condition's step in the race
     * @param array<string, mixed>|null $next the next recorded step
     */
    private static function awaitedWhileOpen(array $history, ?array $lost, ?array $next): bool
    {
        if (!isset($lost['resolution_order'], $next['sequence'])) {
            return false;
        }

        return in_array($next['sequence'], array_map(static fn (array $event): mixed => $event['payload']['sequence'] ?? null,
            array_slice($history, 0, $lost['resolution_order'])), true);
    }

    /**
     * The member of a race that is already decided when the race begins: a condition that is true or has no time to
     * wait, or a group of them. The workflow awaits it alone, and no other member starts. In history it's a wait of
     * its own, without the race.
     *
     * @param list<array<string, mixed>> $steps the recorded steps from here on
     * @return int|null its position in the race
     */
    private function decidedMember(ParallelWorkflowCommand $race, array $steps, int $sequence): ?int
    {
        if ($steps !== [] && ConditionSteps::recordsGroup($race->leafDescriptors($sequence), $steps)) {
            return null;
        }
        $members = self::members($race, $sequence);
        $recorded = array_filter($members, static fn (array $leaves): bool => ConditionSteps::recordsConditions($leaves, $steps));
        foreach ($recorded === [] ? $members : $recorded as $index => $leaves) {
            $waiting = array_filter($leaves, fn (array $leaf): bool => $leaf['operation']->command->type !== 'open_condition_wait'
                || (($leaf['operation']->command->attributes['timeout_seconds'] ?? null) !== 0
                    && !$leaf['operation']->command->conditionSatisfied()));
            if ($waiting === []) {
                return $index;
            }
        }

        return array_key_first($recorded);
    }

    /**
     * The member that decided a race when it began, if the end of its wait is recorded. The race is over then, so a
     * cancellation that history shows later doesn't belong to it.
     *
     * @param list<array<string, mixed>> $steps the recorded steps from here on
     * @return int|null its position in the race
     */
    private function recordedWinner(ParallelWorkflowCommand $race, array $steps, int $sequence): ?int
    {
        foreach (self::members($race, $sequence) as $index => $leaves) {
            if (ConditionSteps::recordsConditions($leaves, $steps)
                && !in_array(false, array_column(array_slice($steps, 0, count($leaves)), 'resolved'), true)) {
                return $index;
            }
        }

        return null;
    }

    /** @return list<list<array{operation: DeferredWorkflowOperation, group_path: list<array<string, mixed>>}>> the steps of each member, as if it were awaited alone */
    private static function members(ParallelWorkflowCommand $race, int $sequence): array
    {
        return array_map(static fn (DeferredWorkflowOperation|ParallelWorkflowCommand $member): array => $member instanceof ParallelWorkflowCommand
            ? $member->leafDescriptors($sequence) : [['operation' => $member, 'group_path' => []]], $race->operations);
    }

    /**
     * The accepted scope request due at this call. A shield holds back the requests from outside it, but not
     * one for a scope opened inside it.
     *
     * If the scope's cleanup time is over, the Server takes no delivery any more (server#2054), so the run goes on
     * without the cancellation. A replay without a clock sees that by the step that it recorded after this call.
     *
     * @param list<array<string, mixed>> $steps
     * @return array{context: ScopedCancellationContext, time: DateTimeImmutable, index: int}|null
     */
    private function pendingScopeRequest(
        WorkflowContext $context,
        string $waitScopeId,
        ?CommittedCancellationScopeHistory $committedScopes,
        CancellationScopeHistory $scopes,
        array $steps,
        int $stepCursor,
        int $nextSequence,
        int $followingSequence,
        ?DateTimeImmutable $now,
    ): ?array {
        $outermost = $context->outermostReachableScopeId();
        if ($committedScopes === null || $outermost === null) {
            return null;
        }
        $pending = $committedScopes->pendingRequestForScope($waitScopeId, $scopes, $outermost);
        if ($pending === null) {
            return null;
        }
        $wentOn = count($steps) > $stepCursor && $steps[count($steps) - 1]['sequence'] >= $followingSequence;
        if (!$context->isCancellationShielded()) {
            // An await() of a step that has started before takes no place in history.
            return $wentOn && $followingSequence === $nextSequence && !isset($committedScopes->preparations[$pending['context']->scopeId]) ? null : $pending;
        }
        if ($wentOn || $context->isShieldedFrom($pending['context']->rootScopeId)) {
            return null;
        }
        $expired = $now !== null && $pending['context']->deadline() <= $now
            && !isset($committedScopes->preparations[$pending['context']->scopeId]);

        return $expired ? null : $pending;
    }

    /** @param list<array<string, mixed>> $history */
    private function preparedLocalCall(
        WorkflowCommand $command,
        int $sequence,
        bool $recover,
        array $history,
        CancellationHistory $cancellation,
        WorkflowContext $context,
        bool $cancellationConsumed,
    ): PreparedLocalActivityCall {
        $tooLarge = $recover || $this->payloadLimits === null ? null
            : ($this->payloadLimits)()?->inlineRefusal(strlen($this->codec->envelope($command->attributes['arguments_value'])['blob']));
        if ($tooLarge !== null) {
            throw UnencodableStep::of($command, new CodecException(UnencodableStep::PREFIX.$tooLarge));
        }
        $command = self::withRecordedLocalTimeouts($command, $sequence, $history);
        // A group waits in the nearest open scope, but its local activities clean up in the cancelled one.
        $scopeId = $command->attributes['cancellation_scope_id'] ?? 'root';
        if ($context->cancellationContextIn($scopeId) instanceof ScopedCancellationContext) {
            if (!$context->isShieldedFrom($scopeId)) {
                throw new NonDeterministicWorkflow('Prepared scoped cleanup requires a shield after canonical delivery.', $sequence,
                    reason: 'local_activity_cleanup_authority_missing');
            }

            return PreparedLocalActivityCall::fromCommittedScopeDelivery(
                $command, $sequence, $recover, $history, $context->runId, $context->workflowId,
            );
        }
        if (!$cancellationConsumed) {
            return new PreparedLocalActivityCall($command, $sequence, $recover);
        }
        $delivery = $cancellation->delivery;
        $eventId = $cancellation->deliveryIndex === null ? null : ($history[$cancellation->deliveryIndex]['id'] ?? null);
        if ($delivery === null || $cancellation->request?->context === null
            || $sequence < $delivery->sequence + $delivery->sequenceSpan
            || !is_string($eventId) || trim($eventId) === '') {
            throw new NonDeterministicWorkflow(
                'Prepared local cleanup requires a canonical cancellation delivery.', $sequence,
                reason: 'local_activity_cleanup_authority_missing',
            );
        }

        return new PreparedLocalActivityCall(
            $command, $sequence, $recover, $cancellation->request->context, $eventId,
        );
    }

    /**
     * A local activity admitted before the SDK defaulted its start-to-close bound
     * recorded no timeouts, and its admission is fingerprinted by descriptor.
     * Re-admitting or recovering it must send the original descriptor, so the
     * default is dropped when it is the only difference (durable-workflow/.github#528).
     *
     * @param list<array<string, mixed>> $history
     */
    private static function withRecordedLocalTimeouts(WorkflowCommand $command, int $sequence, array $history): WorkflowCommand
    {
        $attributes = $command->attributes;
        if (($attributes['start_to_close_timeout'] ?? null) !== WorkflowCommand::DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT
            || isset($attributes['schedule_to_close_timeout']) || isset($attributes['heartbeat_timeout'])) {
            return $command;
        }
        foreach ($history as $event) {
            $payload = $event['payload'] ?? null;
            if (($event['event_type'] ?? null) !== 'ActivityScheduled' || !is_array($payload)
                || ($payload['sequence'] ?? null) !== $sequence) {
                continue;
            }
            $policy = $payload['activity']['retry_policy'] ?? null;
            $legacy = is_array($policy) && array_key_exists('start_to_close_timeout', $policy)
                && $policy['start_to_close_timeout'] === null
                && ($policy['schedule_to_close_timeout'] ?? null) === null
                && ($policy['heartbeat_timeout'] ?? null) === null;

            return $legacy ? $command->withoutAttribute('start_to_close_timeout') : $command;
        }

        return $command;
    }

    /**
     * Add a command, once it's sure that it can be sent.
     *
     * @param list<array<string, mixed>> $commands
     */
    private function appendWorkflowCommand(array &$commands, WorkflowCommand $command, string $taskQueue): void
    {
        $commands[] = $this->encoded($command, fn (): array => $command->toWire($this->codec, $taskQueue));
    }

    /**
     * @template T of array
     *
     * @param Closure(): T $encode
     * @return T
     */
    private function encoded(?WorkflowCommand $step, Closure $encode): array
    {
        try {
            $wire = $encode();
            json_encode($wire, JSON_THROW_ON_ERROR);
            $limits = $this->payloadLimits === null ? null : ($this->payloadLimits)();
            $tooLarge = $limits === null ? null : RuntimePayloadUploads::refusal($wire, $limits, $this->payloadProtection !== null);
            if ($tooLarge !== null) {
                throw new CodecException(UnencodableStep::PREFIX.$tooLarge);
            }

            return $wire;
        } catch (Throwable $failure) {
            throw $step === null ? new UnencodableStep("The workflow's result", $failure) : UnencodableStep::of($step, $failure);
        }
    }

    private function uncoveredStep(string $step): ?PayloadProtectionException
    {
        return $this->payloadProtection === null ? null : PayloadProtectionException::uncoveredStep($step);
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @param array<string, int|string>|null $cancellationPoint
     */
    private function result(
        array $commands,
        ?WorkflowContext $context,
        ?Throwable $terminalFailure = null,
        ?int $failedActivitySequence = null,
        ?string $failedActivityExecutionId = null,
        ?PreparedLocalActivityCall $preparedLocalActivity = null,
        ?PreparedLocalActivityGroup $preparedLocalActivityGroup = null,
        ?CancellationScopeOpening $cancellationScopeOpening = null,
        ?array $cancellationPoint = null,
    ): ReplayResult {
        $fault = self::taskFault($context);
        if ($fault !== null) {
            throw $fault;
        }
        return new ReplayResult(
            $commands,
            $context?->messageStreamCursorAcknowledgements() ?? [],
            $context?->messageStreamPendingWaits() ?? [],
            $terminalFailure,
            $failedActivitySequence,
            $failedActivityExecutionId,
            preparedLocalActivity: $preparedLocalActivity,
            preparedLocalActivityGroup: $preparedLocalActivityGroup,
            cancellationScopeOpening: $cancellationScopeOpening,
            selectionChildAwait: $context?->selectionChildAwait(),
            argumentsNotCompared: $this->argumentCheck?->notCompared() ?? [],
            cancellationPoint: $cancellationPoint,
        );
    }

    /**
     * A committed signal or update payload this worker could not decode outranks
     * whatever workflow code did after reading it, including catching the fault.
     */
    private static function taskFault(?WorkflowContext $context): HistoryPayloadTypeMismatch|UnencodableStep|null
    {
        return $context?->taskFault();
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array{selection_group_id: string, member_base_sequence: int, member_size: int,
     *     operation_identity: string, await_position: int, status: string} $handle
     */
    private function activeSelectionChildAwaitPosition(array $history, array $handle): ?int
    {
        for ($index = count($history) - 1; $index >= 0; --$index) {
            $event = $history[$index];
            $type = $event['event_type'] ?? $event['type'] ?? null;
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            if ($type === 'SignalWaitOpened' || $type === 'ConditionWaitOpened') {
                return null;
            }
            if ($type !== 'ChildWorkflowAwaited' || !is_array($payload['selection_handle'] ?? null)) {
                continue;
            }
            $recorded = $payload['selection_handle'];
            foreach ($handle as $key => $value) {
                if ($key !== 'await_position' && ($recorded[$key] ?? null) !== $value) {
                    return null;
                }
            }
            $position = $recorded['await_position'] ?? null;
            return is_int($position)
                && $position >= $handle['member_base_sequence'] + $handle['member_size']
                && $position <= $handle['await_position'] ? $position : null;
        }

        return null;
    }

    /** @param array<int, array<string, mixed>> $stepsBySequence */
    private function cancellationBoundary(
        mixed $command,
        int $sequence,
        array $stepsBySequence,
        string $requestId,
        ?CancellationDelivery $delivery = null,
    ): ?CancellationDelivery {
        $span = 1;
        $operationSequence = null;
        $operationSpan = 1;
        if ($command instanceof ParallelWorkflowCommand) {
            $kind = 'parallel';
            $span = count($command->leafDescriptors($sequence));
        } elseif ($command instanceof DurableOperationHandle) {
            $kind = 'selection_handle';
            $operationSequence = $command->baseSequence;
            $operationSpan = $command->size;
        } elseif ($command instanceof WorkflowCommand && $command->type === 'await_child_workflow') {
            $kind = 'selection_handle';
            $operationSequence = (int) $command->attributes['sequence'];
        } elseif (isset($stepsBySequence[$sequence]) && self::startsWithoutWaiting($command)) {
            // The workflow has already gone on from this start.
            return null;
        } elseif ($command instanceof WorkflowCommand) {
            $kind = match ($command->type) {
                'schedule_activity' => 'activity',
                'record_local_activity' => 'local_activity',
                'start_timer' => 'timer',
                'start_child_workflow' => 'child',
                'start_service_operation' => ($command->attributes['wait_for'] ?? 'completed') !== 'accepted'
                    && ($command->attributes['mode_override'] ?? 'sync') !== 'async' ? 'service_operation' : null,
                'open_condition_wait' => 'condition',
                default => null,
            };
        } else {
            $kind = null;
        }
        if ($kind === null) {
            return null;
        }

        try {
            return CancellationDelivery::fromPayload([
                'workflow_command_id' => $requestId,
                'sequence' => $sequence,
                'call_kind' => $kind,
                'sequence_span' => $span,
                'operation_sequence' => $operationSequence,
                'operation_sequence_span' => $operationSpan,
            ]);
        } catch (\InvalidArgumentException $error) {
            throw new NonDeterministicWorkflow($error->getMessage(), $sequence, reason: 'cooperative_cancellation_boundary_mismatch');
        }
    }

    /**
     * The cancellation scope in which the workflow waits. The Server refuses a delivery that names an operation of another
     * scope. So when the run is cancelled, or the workflow is still in the scope of a step that was started before, a wait
     * for that step counts in the scope of the step, or as one of the run itself. A `shieldParent` scope in between
     * holds the cancellation back.
     *
     * A step of a scope that already had its cancellation counts in the nearest scope around it that didn't.
     *
     * @param array<int, array<string, mixed>> $stepsBySequence
     * @param array<int, array{states: array<string, mixed>, ...}> $delivered the deliveries that the workflow has passed
     */
    private function waitScope(mixed $command, WorkflowContext $context, array $stepsBySequence, bool $runCancelled,
        array $delivered, CancellationScopeHistory $scopes): string
    {
        $scope = $this->scopeOfTheWait($command, $context, $stepsBySequence, $runCancelled, $scopes);
        if ($scope === $context->currentCancellationScopeId()) {
            return $scope;
        }
        $openings = array_column($scopes->openings, null, 'scope_id');
        $ended = array_merge([], ...array_map(static fn (array $delivery): array => array_map('strval', array_keys($delivery['states'])), array_values($delivered)));
        $outer = $scope;
        while (in_array($outer, $ended, true)) {
            if (!isset($openings[$outer]) || $openings[$outer]['shield_parent']) {
                return $scope;
            }
            $outer = $openings[$outer]['parent_scope_id'];
        }

        return $outer === 'root' ? $scope : $outer;
    }

    /** @param array<int, array<string, mixed>> $stepsBySequence */
    private function scopeOfTheWait(mixed $command, WorkflowContext $context, array $stepsBySequence, bool $runCancelled, CancellationScopeHistory $scopes): string
    {
        $current = $context->currentCancellationScopeId();
        $started = match (true) {
            $command instanceof DurableOperationHandle => $command->baseSequence,
            $command instanceof WorkflowCommand && $command->type === 'await_child_workflow' => $command->attributes['sequence'],
            default => null,
        };
        if ($started === null) {
            return $current;
        }
        $scope = $stepsBySequence[$started]['cancellation_scope_id'] ?? 'root';
        if ($command instanceof DurableOperationHandle && $scope !== 'root' && !$this->handleBelongsToScope($command, $scope, $stepsBySequence)) {
            $scope = 'root';
        }
        if ($runCancelled && !$context->isCancellationShielded()
            && ($command instanceof WorkflowCommand || $current === 'root' || ($scope === 'root' && self::reaches('root', $current, $scopes)))) {
            return $scope;
        }

        return $context->isInScope($scope) && self::reaches($scope, $current, $scopes) ? $scope : $current;
    }

    /**
     * Whether every operation a selection handle awaits was authored in this scope.
     *
     * @param array<int, array<string, mixed>> $stepsBySequence
     */
    private function handleBelongsToScope(mixed $handle, string $scopeId, array $stepsBySequence): bool
    {
        if ($handle instanceof WorkflowCommand && $handle->type === 'await_child_workflow') {
            return ($stepsBySequence[$handle->attributes['sequence']]['cancellation_scope_id'] ?? 'root') === $scopeId;
        }
        if (!$handle instanceof DurableOperationHandle || $scopeId === 'root') {
            return false;
        }
        $leaves = $handle->operation instanceof ParallelWorkflowCommand ? $handle->operation->leafDescriptors($handle->baseSequence)
            : [['operation' => $handle->operation]];
        foreach ($leaves as $leaf) {
            if (($leaf['operation']->command->attributes['cancellation_scope_id'] ?? 'root') !== $scopeId) {
                return false;
            }
        }

        return true;
    }

    /** @param array<int, array<string, mixed>> $stepsBySequence */
    private function assertPendingScopeGroup(ParallelWorkflowCommand $group, CancellationDelivery $boundary,
        array $stepsBySequence, string $scopeId): void
    {
        $recorded = 0;
        $descriptors = $group->leafDescriptors($boundary->sequence);
        foreach ($descriptors as $offset => $descriptor) {
            $command = $descriptor['operation']->command;
            $recorded += isset($stepsBySequence[$boundary->sequence + $offset]) ? 1 : 0;
            if (($command->attributes['cancellation_scope_id'] ?? 'root') !== $scopeId) {
                throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: a scope delivery at a group requires every member to belong to that scope.');
            }
        }
        // The cancellation can also reach a group that was never scheduled (sdk-php#779).
        if ($recorded !== 0 && $recorded !== count($descriptors)) {
            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: a scope delivery at a group requires every member it scheduled in history.');
        }
    }

    /**
     * Whether a scope delivery at a single scoped Abandon activity finds that activity's outcome
     * recorded before CancellationScopeDelivered (durable-workflow/server#1808). Native writes nothing
     * for such a member, so its await returns the outcome. An outcome recorded after the delivery, or
     * a group or handle boundary, raises the scope's cancellation as for any other member.
     *
     * @param array<int, array<string, mixed>> $stepsBySequence
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $deliveryEvent
     */
    private function abandonedOutcomeBeforeDelivery(
        mixed $command,
        CancellationDelivery $boundary,
        array $stepsBySequence,
        array $history,
        array $deliveryEvent,
    ): bool {
        if ($boundary->callKind !== 'activity' || !$command instanceof WorkflowCommand || $command->type !== 'schedule_activity') {
            return false;
        }
        $step = $stepsBySequence[$boundary->sequence] ?? null;
        if (($step['shape'] ?? null) !== 'activity' || ($step['resolved'] ?? false) !== true || !is_int($step['resolution_order'] ?? null)) {
            return false;
        }
        $scheduled = null;
        $deliveredAt = null;
        foreach ($history as $index => $event) {
            $type = $event['event_type'] ?? $event['type'] ?? null;
            if ($type === 'ActivityScheduled' && ($event['payload']['sequence'] ?? null) === $boundary->sequence) {
                $scheduled = $event['payload'];
            }
            if (($event['id'] ?? null) === ($deliveryEvent['id'] ?? false)) {
                $deliveredAt = $index;
                break;
            }
        }
        $policy = is_array($scheduled['activity'] ?? null) ? ($scheduled['activity']['cancellation_policy'] ?? null) : null;

        return ($scheduled['cancellation_policy'] ?? $policy) === CancellationPolicy::Abandon->value
            && ($scheduled['local_activity'] ?? false) !== true
            && $deliveredAt !== null && $step['resolution_order'] < $deliveredAt;
    }

    /** @param array<int, array<string, mixed>> $stepsBySequence */
    private function assertCancellationCallMatches(
        mixed $command,
        CancellationDelivery $boundary,
        array $stepsBySequence,
        ?WorkflowContext $context,
    ): void {
        if ($command instanceof DurableOperationHandle) {
            $this->assertDurableHandleExecutionIdentity($command, $context);
            return;
        }
        if ($command instanceof WorkflowCommand && $command->type === 'await_child_workflow') {
            if (($stepsBySequence[$command->attributes['sequence']]['shape'] ?? null) !== 'child_workflow') {
                throw new NonDeterministicWorkflow('An awaited child workflow has no recorded child call.',
                    (int) $command->attributes['sequence'], reason: 'child_workflow_handle_mismatch');
            }
            return;
        }
        if ($command instanceof ParallelWorkflowCommand) {
            $descriptors = $command->leafDescriptors($boundary->sequence);
        } elseif ($command instanceof WorkflowCommand) {
            $descriptors = [['operation' => new DeferredWorkflowOperation($command), 'group_path' => []]];
        } else {
            throw new NonDeterministicWorkflow('Cancellation requires an authored durable operation.', $boundary->sequence);
        }
        foreach ($descriptors as $offset => $descriptor) {
            $step = $stepsBySequence[$boundary->sequence + $offset] ?? null;
            if ($step === null) {
                continue;
            }
            $leaf = $descriptor['operation']->command;
            $this->assertCommandMatchesStep($leaf, $step);
            if ($command instanceof ParallelWorkflowCommand) {
                $this->assertParallelPathMatches($step, $descriptor['group_path']);
            } elseif ($step['parallel_path'] !== []) {
                throw new NonDeterministicWorkflow('Cancellation replaced a recorded parallel group with a sequential call.', $step['sequence']);
            }
            if ($leaf->type === 'open_condition_wait') {
                $this->assertConditionWaitCompatible($step, $leaf);
            }
        }
    }

    private function assertCancellationConsumed(CancellationHistory $cancellation, bool $consumed): void
    {
        if ($cancellation->delivery !== null && !$consumed) {
            throw new NonDeterministicWorkflow(
                'Workflow terminated without replaying its committed cancellation boundary.',
                $cancellation->delivery->sequence,
                reason: 'cooperative_cancellation_boundary_mismatch',
            );
        }
    }

    /** @param array<int, array<string, mixed>> $stepsBySequence */
    private function isRootCancellationBoundary(
        mixed $command,
        CancellationDelivery $boundary,
        array $stepsBySequence,
        string $waitScopeId,
    ): bool {
        return $waitScopeId === 'root' && $this->isInOneScope($command, $boundary, $stepsBySequence, 'root');
    }

    /** @param array<int, array<string, mixed>> $stepsBySequence */
    private function isInOneScope(mixed $command, CancellationDelivery $boundary, array $stepsBySequence, string $scopeId): bool
    {
        $base = $boundary->operationSequence ?? $boundary->sequence;
        if ($command instanceof DurableOperationHandle) {
            $command = $command->operation;
        }
        if ($command instanceof DeferredWorkflowOperation) {
            $command = $command->command;
        }
        if (!$command instanceof WorkflowCommand && !$command instanceof ParallelWorkflowCommand) {
            return false;
        }
        $leaves = $command instanceof ParallelWorkflowCommand ? $command->leafDescriptors($base)
            : [['operation' => new DeferredWorkflowOperation($command)]];
        foreach ($leaves as $offset => $leaf) {
            if (($leaf['operation']->command->attributes['cancellation_scope_id'] ?? 'root') !== $scopeId
                || ($stepsBySequence[$base + $offset]['cancellation_scope_id'] ?? $scopeId) !== $scopeId) {
                return false;
            }
        }

        return true;
    }

    /**
     * Where the workflow, which waits here, would get a cancellation of its run, with the scope that gets it first. The Server
     * delivers there when no worker is free (Server #2300). Null in a shield, and where only the next task can tell.
     *
     * @param array<int, array<string, mixed>> $stepsBySequence
     * @return array<string, int|string>|null
     */
    private function cancellationPoint(mixed $command, int $sequence, array $stepsBySequence, WorkflowContext $context,
        CommittedCancellationScopeHistory $committedScopes, CancellationScopeHistory $scopes): ?array
    {
        if ($context->isCancellationShielded() || $committedScopes->hasPendingRequests() || self::startsWithoutWaiting($command)) {
            return null;
        }
        $waitScopeId = $this->scopeOfTheWait($command, $context, $stepsBySequence, true, $scopes);
        $openings = array_column($scopes->openings, null, 'scope_id');
        $outermost = null;
        for ($scopeId = $waitScopeId; $scopeId !== 'root'; $scopeId = $openings[$scopeId]['parent_scope_id']) {
            if (($openings[$scopeId]['shield_parent'] ?? true) || self::hadItsDelivery(['cancellation_scope_id' => $scopeId], $committedScopes)) {
                return null;
            }
            $outermost = $scopeId;
        }
        $place = $this->cancellationBoundary($command, $sequence, $stepsBySequence, 'none yet');
        if ($place === null || !$this->isInOneScope($command, $place, $stepsBySequence, $waitScopeId)
            || ($outermost !== null && !in_array($place->callKind, CancellationScopeDeliveryIntent::CALL_KINDS, true))) {
            return null;
        }

        return [...($outermost === null ? [] : ['scope_id' => $outermost]), ...$place->place()];
    }

    /** @param array<string, mixed> $payload */
    private function childIdentity(array $payload): ?ChildWorkflowIdentity
    {
        $call = $payload['child_call_id'] ?? null;
        $instance = $payload['child_workflow_instance_id'] ?? $payload['workflow_instance_id'] ?? null;
        $run = $payload['child_workflow_run_id'] ?? $payload['workflow_run_id'] ?? null;
        foreach ([$call, $instance, $run] as $value) {
            if (!is_string($value) || trim($value) === '') {
                return null;
            }
        }

        return new ChildWorkflowIdentity($call, $instance, $run);
    }

    /** @param array<string, mixed> $step */
    private function stepChildIdentity(array $step): ?ChildWorkflowIdentity
    {
        $identity = $step['child_identity'] ?? null;

        return $identity instanceof ChildWorkflowIdentity ? $identity : null;
    }

    /**
     * The sequences of the scope requests that update handlers made. They name their update, and the workflow's own don't.
     *
     * @internal
     * @param list<array<string, mixed>> $history
     * @return array<int, true>
     */
    public static function updateScopeRequestSequences(array $history): array
    {
        $sequences = [];
        foreach ($history as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) === 'ScopeCancellationRequested'
                && isset($event['payload']['update_id'], $event['payload']['sequence'])) {
                $sequences[$event['payload']['sequence']] = true;
            }
        }

        return $sequences;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<int, true>
     */
    private static function signalWaitSequences(array $history): array
    {
        $sequences = [];
        foreach ($history as $event) {
            $sequence = is_array($event['payload'] ?? null) ? ($event['payload']['sequence'] ?? null) : null;
            if (($event['event_type'] ?? $event['type'] ?? null) === 'SignalWaitOpened' && is_int($sequence)) {
                $sequences[$sequence] = true;
            }
        }

        return $sequences;
    }

    /**
     * The first authored sequence of each scope request that workflow code made
     * (ScopeCancellationRequested), by request id.
     *
     * @param list<array<string, mixed>> $history
     * @return array<string, int>
     */
    private static function authoredScopeRequests(array $history): array
    {
        $requests = [];
        $updateRequests = self::updateScopeRequestSequences($history);
        foreach ($history as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) !== 'ScopeCancellationRequested'
                || isset($updateRequests[$event['payload']['sequence'] ?? null])) {
                continue;
            }
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            if (is_string($payload['request_id'] ?? null) && is_int($payload['sequence'] ?? null)) {
                $requests[$payload['request_id']] = min($requests[$payload['request_id']] ?? PHP_INT_MAX, $payload['sequence']);
            }
        }

        return $requests;
    }

    /** @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function hasCancellationScopes(array $history, array $task): bool
    {
        $hasScopes = false;
        $hasCancellation = ($task['cancellation_request'] ?? null) !== null || ($task['cancel_requested'] ?? false) === true;
        $hasRunRequest = ($task['cancellation_request'] ?? null) !== null;
        foreach ($history as $event) {
            $kind = $event['event_type'] ?? $event['type'] ?? null;
            $hasCancellation = $hasCancellation || in_array($kind, [CancellationHistory::REQUEST_EVENT, CancellationHistory::DELIVERY_EVENT], true);
            $hasRunRequest = $hasRunRequest || $kind === CancellationHistory::REQUEST_EVENT;
            $hasScopes = $hasScopes || in_array($kind, ['CancellationScopeOpened', 'CancellationScopeRequested', 'CancellationScopeRequestConflicted',
                'CancellationScopeDeliveryPrepared', 'CancellationScopeDelivered'], true);
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            foreach ([$payload, $payload['activity'] ?? [], $payload['timer'] ?? [], $payload['child_workflow'] ?? []] as $snapshot) {
                $hasScopes = $hasScopes || (is_array($snapshot) && array_key_exists('cancellation_scope_id', $snapshot)
                    && $snapshot['cancellation_scope_id'] !== 'root');
            }
        }
        if ($hasScopes && $hasCancellation && !$hasRunRequest) {
            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: the history has cancellation scopes and a cancellation without its request.');
        }

        return $hasScopes;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array{
     *     sequence: int,
     *     shape: string,
     *     detail: ?string,
     *     resolved: bool,
     *     value: mixed,
     *     failure: ?Throwable,
     *     condition_key: ?string,
     *     condition_definition_fingerprint: ?string,
     *     timeout_seconds: ?int,
     *     parallel_path: list<array<string, mixed>>,
     *     resolution_order: int,
     *     recorded_order?: int,
     *     cancellation_scope_id?: string,
     *     scope_parent?: string,
     *     external_signal?: array{workflow_id: string, run_id: ?string, signal_name: string, arguments: string}
     * }>
     * @param Closure(): DateTimeImmutable $scopeClock
     */
    private function recordedSteps(array $history, CancellationScopeHistory $scopes,
        CommittedCancellationScopeHistory $committedScopes, Closure $scopeClock): array
    {
        $steps = [];
        $childPolicies = [];
        $activityPolicies = [];
        $conditionStepsByWaitId = [];
        $childIdentities = [];
        $requestedChildIds = [];
        $versionMarkerSequences = [];
        $versionMarkerChangeIds = [];
        $memoSequences = [];
        $commandKindsBySequence = [];
        $deliveryRanges = [];
        $upsertSequences = [];
        $fallbackSequence = 1_000_000;
        $recordedOrders = [];
        $stops = []; // By step: where in history the cancellation of its scope stopped it, or asked it to stop.
        foreach ($history as $resolutionOrder => $event) {
            $type = (string) ($event['event_type'] ?? $event['type'] ?? '');
            $payload = isset($event['payload']) && is_array($event['payload']) ? $event['payload'] : [];
            $sequence = match ($type) {
                'VersionMarkerRecorded' => $this->versionMarkerSequence($payload),
                'MemoUpserted' => $this->memoSequence($payload),
                'SearchAttributesUpserted' => $this->searchAttributeSequence($payload),
                default => $this->sequence($payload) ?? $fallbackSequence++,
            };
            $key = (string) $sequence;

            $incomingShape = $this->historyEventShape($type, $payload);
            if ($incomingShape !== null) {
                $recordedOrders[$key] ??= $resolutionOrder;
            }
            if (($steps[$key]['shape'] ?? null) === 'service_operation'
                && $incomingShape !== null && $incomingShape !== 'service_operation') {
                throw new NonDeterministicWorkflow('Service call collides with another durable command.', $sequence,
                    reason: 'durable_command_sequence_collision');
            }

            // One workflow sequence is one durable command: only rows of the
            // same command's lifecycle share it. A collision that involves an
            // upsert is refused in either order, whether or not the replay
            // parser below would build a step from the other row.
            if (in_array($type, self::DELIVERY_EVENTS, true)) {
                // A delivery claims its whole span. Compare ranges rather than
                // expanding them, so a large span costs nothing.
                [$first, $last] = $this->deliveryRange($type, $payload);
                foreach ($upsertSequences as $upsertSequence => $upsertKind) {
                    if ($upsertSequence >= $first && $upsertSequence <= $last) {
                        $this->refuseUpsertCollision($upsertSequence, $type, $upsertKind, 'cancellation_delivery');
                    }
                }
                $deliveryRanges[] = [$first, $last, $type];
            } elseif (($claim = $this->durableCommandKind($type, $payload)) !== null) {
                $kinds = $commandKindsBySequence[$key] ?? [];
                $kinds[$claim] = true;
                if (count($kinds) > 1 && array_intersect(array_keys($kinds), self::UPSERT_COMMAND_KINDS) !== []) {
                    $this->refuseUpsertCollision($sequence, $type, implode(', ', array_diff(array_keys($kinds), [$claim])), $claim);
                }
                $commandKindsBySequence[$key] = $kinds;
                if (in_array($claim, self::UPSERT_COMMAND_KINDS, true)) {
                    foreach ($deliveryRanges as [$first, $last]) {
                        if ($sequence >= $first && $sequence <= $last) {
                            $this->refuseUpsertCollision($sequence, $type, 'cancellation_delivery', $claim);
                        }
                    }
                    $upsertSequences[$sequence] = $claim;
                }
            }

            if ($type !== 'CancellationScopeOpened' && isset($scopes->openings[$sequence])
                && $this->historyEventShape($type, $payload) !== null) {
                throw new NonDeterministicWorkflow('Scope opening collides with another durable command.', $sequence,
                    reason: 'durable_command_sequence_collision');
            }

            if (isset($payload['cancellation_scope']) && in_array($type, ['ActivityCancelled', 'TimerCancelled', 'ConditionWaitCancelled', 'ChildCancellationRequested'], true)) {
                $stops[$key] ??= $resolutionOrder;
            }

            if (in_array($type, ['ActivityScheduled', 'ActivityStarted', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled'], true)) {
                $policy = $activityPolicies[$key] ?? null;
                $snapshot = is_array($payload['activity'] ?? null) ? $payload['activity'] : [];
                foreach ([$payload, $snapshot] as $source) {
                    if (!array_key_exists('cancellation_policy', $source)) {
                        continue;
                    }
                    $incoming = $source['cancellation_policy'];
                    if (!is_string($incoming) || CancellationPolicy::tryFrom($incoming) === null) {
                        throw new NonDeterministicWorkflow(
                            'Recorded Activity cancellation_policy must be a supported policy.',
                            $sequence,
                            reason: 'invalid_activity_cancellation_policy_history',
                        );
                    }
                    if ($policy !== null && $policy !== $incoming) {
                        throw new NonDeterministicWorkflow(
                            'Recorded Activity cancellation_policy changed between history events.',
                            $sequence,
                            $policy,
                            $incoming,
                            'activity_cancellation_policy_history_conflict',
                        );
                    }
                    $policy = $incoming;
                }
                $activityPolicies[$key] = $policy ?? CancellationPolicy::TryCancel->value;
                if ($type === 'ActivityCancelled' && isset($payload['cancellation_scope'])
                    && $activityPolicies[$key] === CancellationPolicy::Abandon->value) {
                    // Native's scope delivery never fences an Abandon activity (Server #1808).
                    throw new NonDeterministicWorkflow('A cancellation scope fenced an activity with the Abandon cancellation_policy.',
                        $sequence, reason: 'invalid_cancellation_scope_history');
                }
            }

            if (in_array($type, ['ChildWorkflowScheduled', 'ChildRunStarted', 'ChildRunCompleted', 'ChildRunFailed', 'ChildRunCancelled', 'ChildRunTerminated'], true)) {
                try {
                    $incomingPolicies = WorkflowCommand::canonicalChildWorkflowPolicies($payload);
                } catch (\InvalidArgumentException $error) {
                    throw new NonDeterministicWorkflow($error->getMessage(), $sequence, reason: 'invalid_child_workflow_policy_history');
                }
                $previousPolicies = $childPolicies[$key] ?? null;
                foreach ($incomingPolicies as $field => $value) {
                    if ($previousPolicies !== null && $previousPolicies[$field] !== $value) {
                        throw new NonDeterministicWorkflow(
                            "Recorded child workflow {$field} changed between history events.",
                            $sequence,
                            $previousPolicies[$field],
                            $value,
                            'child_workflow_policy_history_conflict',
                        );
                    }
                }
                $childPolicies[$key] = array_merge(
                    ['parent_close_policy' => ParentClosePolicy::Abandon->value, 'cancellation_policy' => CancellationPolicy::Abandon->value],
                    $previousPolicies ?? [],
                    $incomingPolicies,
                );
            }

            if ($type !== 'VersionMarkerRecorded'
                && isset($versionMarkerSequences[$key])
                && $this->historyEventShape($type, $payload) !== null) {
                throw new NonDeterministicWorkflow(
                    "Workflow sequence {$sequence} contains a version marker and another durable command.",
                    $sequence,
                    'one durable command shape',
                    'version marker and '.$this->historyEventShape($type, $payload),
                    'durable_command_sequence_collision',
                );
            }

            if (in_array($type, ['ServiceCallStarted', 'ServiceCallCompleted', 'ServiceCallFailed', 'ServiceCallCancelled'], true)) {
                if (isset($steps[$key]) && $steps[$key]['shape'] !== 'service_operation') {
                    throw new NonDeterministicWorkflow('Service call collides with another durable command.', $sequence,
                        reason: 'durable_command_sequence_collision');
                }
                $steps[$key] ??= $this->step($sequence, 'service_operation');
                $delivery = $steps[$key]['value'] instanceof ServiceOperationHistory
                    ? $steps[$key]['value'] : new ServiceOperationHistory($this->codec, $sequence);
                $delivery->record($type, $payload, $resolutionOrder);
                $steps[$key]['value'] = $delivery;
            } elseif ($type === 'ScopeCancellationRequested') {
                if (isset($steps[$key])) {
                    throw new NonDeterministicWorkflow('Scope cancellation request collides with another durable command.', $sequence,
                        reason: 'durable_command_sequence_collision');
                }
                $scopeId = $payload['scope_id'] ?? null;
                if (!is_string($scopeId) || $scopeId === '' || $scopeId === 'root'
                    || !in_array($scopeId, array_column($scopes->openings, 'scope_id'), true)) {
                    throw new NonDeterministicWorkflow('Scope cancellation request names no scope opened in this run.', $sequence,
                        reason: 'invalid_cancellation_scope_history');
                }
                $steps[$key] = $this->resolvedStep($sequence, 'scope_cancellation', null, detail: $scopeId, resolutionOrder: $resolutionOrder);
            } elseif ($type === 'CancellationScopeOpened') {
                if (isset($steps[$key])) {
                    throw new NonDeterministicWorkflow('Scope opening collides with another durable command.', $sequence, reason: 'durable_command_sequence_collision');
                }
                $opening = $scopes->openings[$sequence] ?? throw new NonDeterministicWorkflow('Unvalidated scope opening.', $sequence);
                $steps[$key] = [
                    ...$this->resolvedStep($sequence, 'cancellation_scope', $opening['scope_id'], resolutionOrder: $resolutionOrder),
                    'scope_parent' => $opening['parent_scope_id'],
                ];
            } elseif (in_array($type, ['ActivityScheduled', 'ActivityStarted'], true)) {
                $steps[$key] ??= $this->step(
                    $sequence,
                    'activity',
                    $this->payloadDetail($payload, 'activity'),
                    parallelPath: $this->parallelPath($payload, $sequence),
                );
            } elseif ($type === 'ActivityCompleted') {
                if (($steps[$key]['resolved'] ?? false) === true) {
                    continue;
                }
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'activity',
                    fn (): mixed => $this->decodeResult($payload, 'activity_result', $type, self::eventSequence($event)),
                    detail: $this->payloadDetail($payload, 'activity') ?? ($steps[$key]['detail'] ?? null),
                    parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                    resolutionOrder: $resolutionOrder,
                );
                $steps[$key]['result_event_sequence'] = self::eventSequence($event);
            } elseif (in_array($type, ['ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled'], true)
                && !self::settledAtRunClose($type, $payload)) {
                if (($steps[$key]['resolved'] ?? false) === true) {
                    continue;
                }
                $failureClass = $type === 'ActivityTimedOut' ? ActivityTimedOut::class : ActivityFailed::class;
                // Keep the historical defaults for records without the portable cause list.
                $exception = is_array($payload['exception'] ?? null) ? $payload['exception'] : [];
                if ($type !== 'ActivityFailed' || !array_key_exists('causes', $exception)) {
                    $exception = [];
                }
                $message = is_string($exception['message'] ?? null) ? $exception['message'] : null;
                $failureType = is_string($exception['type'] ?? null) ? $exception['type'] : null;
                $failure = new $failureClass(
                    (string) ($payload['message'] ?? $payload['closed_reason'] ?? $message ?? 'Activity failed.'),
                    isset($payload['activity_type']) ? (string) $payload['activity_type'] : null,
                    isset($payload['exception_type']) ? (string) $payload['exception_type'] : $failureType,
                    (bool) ($payload['non_retryable'] ?? (($exception['non_retryable'] ?? null) === true)),
                    $payload,
                    $type,
                );
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'activity',
                    null,
                    $failure,
                    $steps[$key]['detail'] ?? $this->payloadDetail($payload, 'activity'),
                    parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                    resolutionOrder: $resolutionOrder,
                );
            } elseif ($type === 'TimerScheduled') {
                if (!in_array($payload['timer_kind'] ?? null, ['condition_timeout', 'signal_timeout'], true)) {
                    $steps[$key] ??= $this->step(
                        $sequence,
                        'timer',
                        $this->payloadDetail($payload, 'timer'),
                        parallelPath: $this->parallelPath($payload, $sequence),
                    );
                }
            } elseif ($type === 'TimerFired') {
                if (($payload['timer_kind'] ?? null) === 'condition_timeout') {
                    $conditionStepKey = $this->conditionStepKey($payload, $conditionStepsByWaitId);
                    if ($conditionStepKey !== null
                        && isset($steps[$conditionStepKey])
                        && $steps[$conditionStepKey]['resolved'] === false) {
                        $steps[$conditionStepKey] = $this->resolvedStep(
                            $steps[$conditionStepKey]['sequence'],
                            'condition_wait',
                            false,
                            detail: $steps[$conditionStepKey]['detail'],
                            conditionKey: $steps[$conditionStepKey]['condition_key'],
                            conditionDefinitionFingerprint: $steps[$conditionStepKey]['condition_definition_fingerprint'],
                            timeoutSeconds: $steps[$conditionStepKey]['timeout_seconds'],
                            parallelPath: $this->resolutionParallelPath(
                                $payload,
                                $steps[$conditionStepKey],
                                $steps[$conditionStepKey]['sequence'],
                            ),
                            resolutionOrder: $resolutionOrder,
                        );
                    }
                } elseif (($payload['timer_kind'] ?? null) !== 'signal_timeout') {
                    if (($steps[$key]['resolved'] ?? false) === true) {
                        continue;
                    }
                    $steps[$key] = $this->resolvedStep(
                        $sequence,
                        'timer',
                        null,
                        detail: $this->payloadDetail($payload, 'timer') ?? ($steps[$key]['detail'] ?? null),
                        parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                        resolutionOrder: $resolutionOrder,
                    );
                }
            } elseif ($type === 'TimerCancelled'
                && !in_array($payload['timer_kind'] ?? null, ['condition_timeout', 'signal_timeout'], true)) {
                if (($steps[$key]['resolved'] ?? false) === true) {
                    continue;
                }
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'timer',
                    null,
                    new WorkflowCancelled((string) ($payload['message'] ?? 'Durable timer was cancelled.')),
                    $this->payloadDetail($payload, 'timer') ?? ($steps[$key]['detail'] ?? null),
                    parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                    resolutionOrder: $resolutionOrder,
                );
            } elseif (in_array($type, ['ChildWorkflowScheduled', 'ChildRunStarted'], true)) {
                $steps[$key] ??= $this->step(
                    $sequence,
                    'child_workflow',
                    $this->payloadDetail($payload, 'child_workflow'),
                    parallelPath: $this->parallelPath($payload, $sequence),
                );
                if ($type === 'ChildWorkflowScheduled' && array_key_exists('requested_child_id', $payload)) {
                    $requested = $payload['requested_child_id'];
                    if (!is_string($requested) || $requested === ''
                        || $requested !== ($payload['child_workflow_instance_id'] ?? null)) {
                        throw new NonDeterministicWorkflow(
                            'A recorded child start does not match its requested workflow ID.',
                            $sequence, reason: 'child_workflow_identity_mismatch',
                        );
                    }
                    $requestedChildIds[$key] = $requested;
                }
                // Preserve a missing initial identity too. A later continued
                // or retried run cannot establish which run started the child.
                if (!array_key_exists($key, $childIdentities)) {
                    $childIdentities[$key] = $this->childIdentity($payload);
                }
            } elseif ($type === 'ChildRunCompleted') {
                if (($steps[$key]['resolved'] ?? false) === true) {
                    continue;
                }
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'child_workflow',
                    fn (): mixed => $this->decodeResult($payload, 'workflow_result', $type, self::eventSequence($event)),
                    detail: $this->payloadDetail($payload, 'child_workflow') ?? ($steps[$key]['detail'] ?? null),
                    parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                    resolutionOrder: $resolutionOrder,
                );
                $steps[$key]['result_event_sequence'] = self::eventSequence($event);
            } elseif (in_array($type, ['ChildRunFailed', 'ChildRunCancelled', 'ChildRunTerminated'], true)) {
                if (($steps[$key]['resolved'] ?? false) === true) {
                    continue;
                }
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'child_workflow',
                    null,
                    new ChildWorkflowFailed(
                        (string) ($payload['message'] ?? 'Child workflow failed.'),
                        isset($payload['child_workflow_type']) ? (string) $payload['child_workflow_type'] : null,
                        $type,
                        $payload,
                    ),
                    $this->payloadDetail($payload, 'child_workflow') ?? ($steps[$key]['detail'] ?? null),
                    parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                    resolutionOrder: $resolutionOrder,
                );
            } elseif ($type === 'SideEffectRecorded') {
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'side_effect',
                    fn (): mixed => $this->decodeResult($payload, 'side_effect_result', $type, self::eventSequence($event)),
                    resolutionOrder: $resolutionOrder,
                );
            } elseif ($type === 'ExternalSignalRequested') {
                if (isset($steps[$key])) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} records a signal to another workflow and another durable command.",
                        $sequence,
                        'one durable command shape',
                        $steps[$key]['shape'].' and external_signal',
                        'durable_command_sequence_collision',
                    );
                }
                $steps[$key] = [
                    ...$this->step($sequence, 'external_signal'),
                    'external_signal' => $this->externalSignalRequest($payload, $sequence),
                ];
            } elseif (in_array($type, ['ExternalSignalDelivered', 'ExternalSignalFailed'], true)) {
                $request = $steps[$key]['external_signal'] ?? null;
                if (($steps[$key]['shape'] ?? null) !== 'external_signal' || !is_array($request)) {
                    throw new NonDeterministicWorkflow(
                        "{$type} history at sequence {$sequence} has no ExternalSignalRequested before it.",
                        $sequence,
                        'ExternalSignalRequested before its outcome',
                        $type,
                        'external_signal_history_invalid',
                    );
                }
                if ($steps[$key]['resolved'] === true) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} records more than one outcome for a signal to another workflow.",
                        $sequence,
                        'one ExternalSignalDelivered or ExternalSignalFailed event',
                        "another {$type}",
                        'external_signal_history_invalid',
                    );
                }
                $steps[$key] = [
                    ...$this->resolvedStep(
                        $sequence,
                        'external_signal',
                        $this->externalSignalResult($type, $payload, $request, $sequence),
                        resolutionOrder: $resolutionOrder,
                    ),
                    'external_signal' => $request,
                ];
            } elseif ($type === 'VersionMarkerRecorded') {
                if (isset($versionMarkerSequences[$key])) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} contains more than one VersionMarkerRecorded event.",
                        $sequence,
                        'one VersionMarkerRecorded event',
                        'multiple VersionMarkerRecorded events',
                        'duplicate_version_marker_record',
                    );
                }
                if (isset($steps[$key])) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} contains a version marker and another durable command.",
                        $sequence,
                        'one durable command shape',
                        $steps[$key]['shape'].' and version marker',
                        'durable_command_sequence_collision',
                    );
                }
                [$changeId, $version] = $this->versionMarker($payload, $sequence);
                if (isset($versionMarkerChangeIds[$changeId])) {
                    throw new NonDeterministicWorkflow(
                        "Version marker {$changeId} is recorded more than once in workflow history.",
                        $sequence,
                        'one marker for the change ID',
                        "markers at sequences {$versionMarkerChangeIds[$changeId]} and {$sequence}",
                        'duplicate_version_marker',
                    );
                }
                $versionMarkerSequences[$key] = true;
                $versionMarkerChangeIds[$changeId] = $sequence;
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'version_marker',
                    $version,
                    detail: $changeId,
                    resolutionOrder: $resolutionOrder,
                );
            } elseif ($type === 'MemoUpserted') {
                if (isset($memoSequences[$key])) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} contains more than one MemoUpserted event.",
                        $sequence,
                        'one MemoUpserted event',
                        'multiple MemoUpserted events',
                        'duplicate_memo_upsert_record',
                    );
                }
                if (isset($steps[$key])) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} contains a memo upsert and another durable command.",
                        $sequence,
                        'one durable command shape',
                        $steps[$key]['shape'].' and memo upsert',
                        'durable_command_sequence_collision',
                    );
                }
                if (!isset($payload['entries']) || !is_array($payload['entries'])) {
                    throw new NonDeterministicWorkflow(
                        "MemoUpserted history at sequence {$sequence} is missing replay identity entries.",
                        $sequence,
                        'memo entries object',
                        'missing entries',
                        'memo_entries_missing',
                    );
                }
                if (!isset($payload['merged']) || !is_array($payload['merged'])) {
                    throw new NonDeterministicWorkflow(
                        "MemoUpserted history at sequence {$sequence} is missing its merged projection.",
                        $sequence,
                        'merged memo projection',
                        'missing merged',
                        'memo_merged_projection_missing',
                    );
                }
                $entries = $this->decodeMemoHistoryMap(
                    $payload['entries'],
                    $sequence,
                    'entries',
                    true,
                );
                $this->decodeMemoHistoryMap($payload['merged'], $sequence, 'merged', false);
                $memoSequences[$key] = true;
                $steps[$key] = $this->resolvedStep(
                    $sequence,
                    'memo',
                    null,
                    detail: $this->codec->encode($entries),
                    resolutionOrder: $resolutionOrder,
                );
            } elseif ($type === 'SearchAttributesUpserted') {
                if (($steps[$key]['shape'] ?? null) === 'search_attributes') {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} contains more than one SearchAttributesUpserted event.",
                        $sequence,
                        'one SearchAttributesUpserted event',
                        'multiple SearchAttributesUpserted events',
                        'duplicate_search_attribute_update',
                    );
                }
                if (isset($steps[$key])) {
                    throw new NonDeterministicWorkflow(
                        "Workflow sequence {$sequence} contains a search-attribute upsert and another durable command.",
                        $sequence,
                        'one durable command shape',
                        $steps[$key]['shape'].' and search attribute upsert',
                        'durable_command_sequence_collision',
                    );
                }
                $attributes = $payload['attributes'] ?? null;
                if (!is_array($attributes) || $attributes === []) {
                    // The same reason sdk-rust reports for this history.
                    throw new NonDeterministicWorkflow(
                        "SearchAttributesUpserted history at sequence {$sequence} is missing its recorded attributes.",
                        $sequence,
                        'non-empty search attribute object',
                        'missing attributes',
                        'search_attribute_update_missing',
                    );
                }
                $steps[$key] = [
                    ...$this->resolvedStep(
                        $sequence,
                        'search_attributes',
                        null,
                        resolutionOrder: $resolutionOrder,
                    ),
                    'search_attributes' => $this->canonicalSearchAttributes($attributes, $sequence, 'recorded'),
                    'search_attribute_types' => array_key_exists('attribute_types', $payload)
                        ? $this->recordedSearchAttributeTypes($attributes, $payload['attribute_types'], $sequence)
                        : null,
                ];
            } elseif ($type === 'ConditionWaitOpened') {
                $conditionKey = $this->stringValue($payload['condition_key'] ?? null);
                $conditionDefinitionFingerprint = $this->stringValue(
                    $payload['condition_definition_fingerprint'] ?? null,
                );
                $timeoutSeconds = $this->intValue($payload['timeout_seconds'] ?? null);
                $steps[$key] ??= $this->step(
                    $sequence,
                    'condition_wait',
                    $this->conditionDetail($conditionKey, $conditionDefinitionFingerprint),
                    $conditionKey,
                    $conditionDefinitionFingerprint,
                    $timeoutSeconds,
                    $this->parallelPath($payload, $sequence),
                );
                $conditionWaitId = $this->stringValue($payload['condition_wait_id'] ?? null);
                if ($conditionWaitId !== null) {
                    $conditionStepsByWaitId[$conditionWaitId] = $key;
                }
            } elseif (in_array($type, ['ConditionWaitSatisfied', 'ConditionWaitTimedOut'], true)
                || ($type === 'ConditionWaitCancelled' && isset($payload['parallel_group_cancellation']))
                || ($type === 'ConditionWaitCancelled' && CancellationScopeWaitFence::isScopedCancellation($event))) {
                $conditionStepKey = $this->conditionStepKey($payload, $conditionStepsByWaitId);
                if ($conditionStepKey !== null
                    && isset($steps[$conditionStepKey])
                    && $steps[$conditionStepKey]['resolved'] === false) {
                    $steps[$conditionStepKey] = $this->resolvedStep(
                        $steps[$conditionStepKey]['sequence'],
                        'condition_wait',
                        $type === 'ConditionWaitSatisfied',
                        failure: $type === 'ConditionWaitCancelled' ? new WorkflowCancelled('Durable condition wait was cancelled.') : null,
                        detail: $steps[$conditionStepKey]['detail'],
                        conditionKey: $steps[$conditionStepKey]['condition_key'],
                        conditionDefinitionFingerprint: $steps[$conditionStepKey]['condition_definition_fingerprint'],
                        timeoutSeconds: $steps[$conditionStepKey]['timeout_seconds'],
                        parallelPath: $this->resolutionParallelPath(
                            $payload,
                            $steps[$conditionStepKey],
                            $steps[$conditionStepKey]['sequence'],
                        ),
                        resolutionOrder: $resolutionOrder,
                    );
                }
            }
        }
        foreach ($scopes->openings as $sequence => $_opening) {
            if (($steps[(string) $sequence]['shape'] ?? null) !== 'cancellation_scope') {
                throw new NonDeterministicWorkflow('Scope opening collides with another durable command.', $sequence, reason: 'durable_command_sequence_collision');
            }
        }
        foreach ($scopes->memberships as $sequence => $membership) {
            if (isset($steps[(string) $sequence])) {
                $steps[(string) $sequence]['cancellation_scope_id'] = $membership;
            }
        }
        foreach ($requestedChildIds as $key => $requested) {
            $steps[$key]['requested_child_id'] = $requested;
        }
        foreach ($childIdentities as $key => $identity) {
            if (($steps[$key]['shape'] ?? null) === 'child_workflow' && $identity !== null) {
                $steps[$key]['child_identity'] = $identity;
            }
        }
        foreach ($recordedOrders as $key => $order) {
            if (isset($steps[$key])) {
                $steps[$key]['recorded_order'] = $order;
            }
        }
        $steps = $this->endedByTheirScopes($steps, $stops, $history, $committedScopes, $scopeClock);
        ksort($steps, SORT_NUMERIC);
        // The body didn't make an update handler's scope request either.
        $unauthored = self::updateScopeRequestSequences($history);

        return array_values(array_filter($steps, static fn (array $step): bool => !isset($unauthored[$step['sequence']])));
    }

    /**
     * What a step gives that was open when its scope was cancelled: the scope's cancellation, as if the workflow had
     * been waiting for it then. Its own end comes too late, and an open step isn't waited for. A step that had ended
     * keeps its result or its error.
     *
     * @param array<array-key, array<string, mixed>> $steps
     * @param array<array-key, int> $stops by step, where in history its scope's cancellation stopped it or asked it to stop
     * @param list<array<string, mixed>> $history
     * @param Closure(): DateTimeImmutable $clock
     * @return array<array-key, array<string, mixed>>
     */
    private function endedByTheirScopes(array $steps, array $stops, array $history, CommittedCancellationScopeHistory $committedScopes, Closure $clock): array
    {
        $delivered = $this->deliveredScopes($history, $committedScopes, $clock);
        foreach ($steps as $key => $step) {
            if (!in_array($step['shape'], ['activity', 'timer', 'child_workflow', 'condition_wait'], true)) {
                continue;
            }
            $scope = $delivered[$step['cancellation_scope_id'] ?? 'root'] ?? null;
            if ($scope !== null && ($step['recorded_order'] ?? 0) > $scope['order']) {
                continue; // It belongs to the cleanup, in a shield.
            }
            $stopped = min($stops[$key] ?? PHP_INT_MAX, $scope['order'] ?? PHP_INT_MAX);
            if ($step['resolved'] ? $step['resolution_order'] < $stopped : $scope === null) {
                continue;
            }
            // The Server can hold the delivery until a child has ended. The child's own event has the context until then.
            $context = $scope['context'] ?? $this->contextOfTheStop($history[$stopped]['payload'], $step['sequence'], $clock);
            $steps[$key] = array_replace($step, ['resolved' => true, 'value' => null, 'resolution_order' => $step['resolved'] ? $step['resolution_order'] : $scope['order'],
                'failure' => TimeoutCleanup::delivered(WorkflowCancelled::forContext($context->requestId, $context))]);
        }

        return $steps;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param Closure(): DateTimeImmutable $clock
     * @return array<string, array{order: int, context: ScopedCancellationContext}> by scope, where in history its cancellation was delivered
     */
    private function deliveredScopes(array $history, CommittedCancellationScopeHistory $committedScopes, Closure $clock): array
    {
        $delivered = [];
        foreach ($committedScopes->deliveries as $delivery) {
            $ends = $delivery['event']['payload']['cleanup_ends_at'] ?? null;
            foreach ($committedScopes->scopeStatesForDelivery($delivery) as $scopeId => $state) {
                $delivered[$scopeId] = ['order' => (int) array_search($delivery['event'], $history, true), 'context' => $state['context']->withReplayClock(
                    $clock, new DateTimeImmutable($state['authority_deadline_at']), $ends === null ? null : new DateTimeImmutable($ends))];
            }
        }

        return $delivered;
    }

    /**
     * @param array<string, mixed> $payload the event that stopped a step or asked it to stop
     * @param Closure(): DateTimeImmutable $clock
     */
    private function contextOfTheStop(array $payload, int $sequence, Closure $clock): ScopedCancellationContext
    {
        try {
            return ScopedCancellationContext::fromArray($payload['cancellation_scope']['cancellation'] ?? null)->withReplayClock($clock,
                CancellationScopeOperationProjection::timestamp($payload['cancellation_scope']['authority_deadline_at'] ?? null));
        } catch (\InvalidArgumentException|\TypeError $error) {
            throw new NonDeterministicWorkflow('A scoped cancellation of a step lacks its scope\'s cancellation context.', $sequence,
                reason: 'cancellation_scope_wait_history_invalid');
        }
    }

    /** @param list<array<string, mixed>> $history
     *  @param array<string, int> $resolutionOrders
     *  @return array<string, array<string, mixed>>
     */
    private function selectionResolutions(array $history, array &$resolutionOrders): array
    {
        $resolutions = [];
        foreach ($history as $order => $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) !== 'SelectionResolved') {
                continue;
            }
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $groupId = $payload['selection_group_id'] ?? null;
            $memberIndex = $payload['member_index'] ?? null;
            $memberBase = $payload['member_base_sequence'] ?? null;
            $identity = $payload['operation_identity'] ?? null;
            if (!is_string($groupId) || !preg_match('/\Aselect-calls:[1-9][0-9]*:[1-9][0-9]*\z/', $groupId)
                || !is_int($memberIndex) || $memberIndex < 0
                || !is_int($memberBase) || $memberBase < 1
                || !is_string($identity) || $identity === '') {
                throw new NonDeterministicWorkflow(
                    'SelectionResolved history contains invalid durable winner identity.',
                    $memberBase,
                    'stable selection group, member, and operation identity',
                    json_encode($payload, JSON_THROW_ON_ERROR),
                    'selection_resolution_metadata_invalid',
                );
            }
            if (isset($resolutions[$groupId])) {
                throw new NonDeterministicWorkflow(
                    "Selection group {$groupId} contains more than one committed winner.",
                    $memberBase,
                    'exactly one SelectionResolved marker',
                    'duplicate SelectionResolved markers',
                    'duplicate_selection_resolution',
                );
            }
            $resolutions[$groupId] = $payload;
            $resolutionOrders[$groupId] = $order;
        }

        return $resolutions;
    }

    /** @param list<array<string, mixed>> $history
     *  @param array<string, int> $cancellationOrders
     *  @return array<string, array<string, mixed>>
     */
    private function selectionCancellations(array $history, array &$cancellationOrders): array
    {
        $cancellations = [];
        foreach ($history as $order => $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) !== 'SelectionOperationCancelled') {
                continue;
            }
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $groupId = $payload['selection_group_id'] ?? null;
            $memberBase = $payload['member_base_sequence'] ?? null;
            if (!is_string($groupId)
                || !preg_match('/\Aselect-calls:[1-9][0-9]*:[1-9][0-9]*\z/', $groupId)
                || !is_int($memberBase) || $memberBase < 1) {
                throw new NonDeterministicWorkflow(
                    'Selection cancellation history contains invalid durable identity.',
                    is_int($memberBase) ? $memberBase : null,
                    'SelectionOperationCancelled with stable group and member base',
                    json_encode($payload, JSON_THROW_ON_ERROR),
                    'selection_cancellation_invalid',
                );
            }
            $key = $groupId.':'.$memberBase;
            if (isset($cancellations[$key]) && $cancellations[$key] !== $payload) {
                throw new NonDeterministicWorkflow(
                    'Selection cancellation history contains conflicting markers.',
                    $memberBase,
                    'one stable SelectionOperationCancelled marker',
                    json_encode($payload, JSON_THROW_ON_ERROR),
                    'selection_cancellation_conflict',
                );
            }
            $cancellations[$key] = $payload;
            $cancellationOrders[$key] ??= $order;
        }

        return $cancellations;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array<int, string>
     */
    private function selectionOperationIdentities(array $history): array
    {
        $identities = [];
        $priorities = [];

        foreach ($history as $event) {
            $type = (string) ($event['event_type'] ?? $event['type'] ?? '');
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $sequence = $this->sequence($payload);
            $descriptor = match ($type) {
                'ActivityScheduled' => ['activity_execution_id', 10],
                'ChildWorkflowScheduled' => ['child_workflow_run_id', 10],
                'TimerScheduled' => ['timer_id', 1],
                'SignalWaitOpened' => ['signal_wait_id', 20],
                'ConditionWaitOpened' => ['condition_wait_id', 20],
                default => null,
            };
            if ($sequence === null || $descriptor === null) {
                continue;
            }

            [$field, $priority] = $descriptor;
            $identity = $this->stringValue($payload[$field] ?? null);
            if ($identity !== null && $identity !== '' && $priority > ($priorities[$sequence] ?? -1)) {
                $identities[$sequence] = $identity;
                $priorities[$sequence] = $priority;
            }
        }

        return $identities;
    }

    /**
     * @param array<string, mixed> $marker
     * @param array<int, array<string, mixed>> $stepsBySequence
     * @param list<array<string, mixed>> $history
     * @param array<int, string> $operationIdentities
     * @return array<string, mixed>
     */
    private function validatedSelectionResolution(
        ParallelWorkflowCommand $group,
        int $baseSequence,
        array $marker,
        array $stepsBySequence,
        array $history,
        array $operationIdentities,
    ): array {
        $groupSize = $group->leafCount();
        $expectedGroupId = "select-calls:{$baseSequence}:{$groupSize}";
        foreach ([
            'selection_group_id' => $expectedGroupId,
            'selection_group_base_sequence' => $baseSequence,
            'selection_group_size' => $groupSize,
        ] as $field => $expected) {
            if (($marker[$field] ?? null) !== $expected) {
                $this->throwSelectionMarkerMismatch(
                    $baseSequence,
                    $marker,
                    "field {$field} does not match the authored selection group",
                );
            }
        }

        $memberIndex = $marker['member_index'] ?? null;
        if (!is_int($memberIndex) || !array_key_exists($memberIndex, $group->operations)) {
            $this->throwSelectionMarkerMismatch(
                $baseSequence,
                $marker,
                'member_index does not name an authored selection member',
            );
        }

        foreach ($group->leafDescriptors($baseSequence) as $descriptor) {
            $sequence = $baseSequence + $descriptor['offset'];
            $step = $stepsBySequence[$sequence] ?? null;
            $identity = $operationIdentities[$sequence] ?? null;
            if (is_array($step) && is_string($identity) && $identity !== '') {
                continue;
            }

            $this->throwSelectionMarkerMismatch(
                $sequence,
                $marker,
                'cannot resolve before every authored member has a durable scheduling identity',
                'selection_resolution_incomplete_group',
            );
        }

        $cursor = 0;
        foreach ($group->operations as $index => $operation) {
            $memberSize = $operation instanceof ParallelWorkflowCommand ? $operation->leafCount() : 1;
            if ($index !== $memberIndex) {
                $cursor += $memberSize;
                continue;
            }

            $memberBase = $baseSequence + $cursor;
            $memberKind = $operation instanceof ParallelWorkflowCommand
                ? 'group'
                : match ($operation->command->historyShape) {
                    'activity' => 'activity',
                    'child_workflow' => 'child',
                    'timer' => 'timer',
                    'condition_wait' => 'condition',
                    default => $operation->command->historyShape,
                };
            $identity = $memberKind === 'group'
                ? "group:{$memberBase}:{$memberSize}"
                : ($operationIdentities[$memberBase] ?? null);
            foreach ([
                'member_key' => $group->keys[$index],
                'member_base_sequence' => $memberBase,
                'member_size' => $memberSize,
                'operation_kind' => $memberKind,
                'operation_identity' => $identity,
            ] as $field => $expected) {
                if ($expected === null || ($marker[$field] ?? null) !== $expected) {
                    $this->throwSelectionMarkerMismatch(
                        $memberBase,
                        $marker,
                        "field {$field} does not match the authored durable member",
                    );
                }
            }

            $outcome = $marker['outcome'] ?? null;
            if (!in_array($outcome, ['completed', 'failed'], true)) {
                $this->throwSelectionMarkerMismatch($memberBase, $marker, 'outcome must be completed or failed');
            }
            $resolutionId = $marker['resolution_event_id'] ?? null;
            $resolutionType = $marker['resolution_event_type'] ?? null;
            if (!is_string($resolutionId) || $resolutionId === '' || !is_string($resolutionType)) {
                $this->throwSelectionMarkerMismatch(
                    $memberBase,
                    $marker,
                    'resolution_event_id/type must identify the terminal durable event',
                );
            }

            $failureTypes = [
                'ActivityFailed',
                'ActivityCancelled',
                'ActivityTimedOut',
                'ChildRunFailed',
                'ChildRunCancelled',
                'ChildRunTerminated',
            ];
            $successTypes = [
                'ActivityCompleted',
                'ChildRunCompleted',
                'TimerFired',
                'SignalApplied',
                'ConditionWaitSatisfied',
                'ConditionWaitTimedOut',
            ];
            $terminalTypes = $outcome === 'failed' ? $failureTypes : $successTypes;
            $candidates = [];
            foreach ($history as $order => $event) {
                $type = (string) ($event['event_type'] ?? $event['type'] ?? '');
                $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
                $sequence = $this->sequence($payload);
                if ($memberKind === 'condition' && in_array($type, ['ConditionWaitSatisfied', 'TimerFired'], true)
                    && ($payload['parallel_group_id'] ?? null) === $expectedGroupId
                    && ($payload['selection_member_base_sequence'] ?? null) === $memberBase) {
                    if (($payload['condition_wait_reopened'] ?? null) === true) {
                        continue;
                    }
                    $sequence = $memberBase;
                }
                if (!in_array($type, $terminalTypes, true)
                    || self::settledAtRunClose($type, $payload)
                    || $sequence === null
                    || $sequence < $memberBase
                    || $sequence >= $memberBase + $memberSize) {
                    continue;
                }
                $eventId = $event['id'] ?? $event['event_id'] ?? null;
                if (!is_string($eventId) || $eventId === '') {
                    $this->throwSelectionMarkerMismatch(
                        $memberBase,
                        $marker,
                        'terminal selection history is missing its durable event id',
                    );
                }
                $candidates[] = [
                    'id' => $eventId,
                    'type' => $type,
                    'sequence' => $sequence,
                    'order' => $order,
                ];
            }
            $resolution = $outcome === 'failed' ? ($candidates[0] ?? null) : ($candidates[array_key_last($candidates)] ?? null);
            if (!is_array($resolution)
                || $resolution['id'] !== $resolutionId
                || $resolution['type'] !== $resolutionType) {
                $this->throwSelectionMarkerMismatch(
                    $memberBase,
                    $marker,
                    'resolution event is not the event that made the authored member terminal',
                );
            }

            if ($outcome === 'completed') {
                for ($sequence = $memberBase; $sequence < $memberBase + $memberSize; ++$sequence) {
                    $step = $stepsBySequence[$sequence] ?? null;
                    if (!is_array($step) || $step['resolved'] !== true || $step['failure'] instanceof Throwable) {
                        $this->throwSelectionMarkerMismatch(
                            $memberBase,
                            $marker,
                            'completed nested winner does not have a fully completed durable barrier',
                        );
                    }
                }
            } else {
                $step = $stepsBySequence[$resolution['sequence']] ?? null;
                if (!is_array($step) || !$step['failure'] instanceof Throwable) {
                    $this->throwSelectionMarkerMismatch(
                        $memberBase,
                        $marker,
                        'failed winner does not reference its exact durable failure',
                    );
                }
            }

            return [...$marker, '_resolution_sequence' => $resolution['sequence'], '_resolution_order' => $resolution['order']];
        }

        $this->throwSelectionMarkerMismatch($baseSequence, $marker, 'winner is outside the authored selection group');
    }

    /** @param array<string, mixed> $marker */
    private function throwSelectionMarkerMismatch(
        int $sequence,
        array $marker,
        string $detail,
        string $reason = 'selection_resolution_member_mismatch',
    ): never {
        throw new NonDeterministicWorkflow(
            "SelectionResolved {$detail}.",
            $sequence,
            'SelectionResolved matching the authored member and terminal event',
            json_encode($marker, JSON_THROW_ON_ERROR),
            $reason,
        );
    }

    private function assertDurableHandleExecutionIdentity(
        DurableOperationHandle $handle,
        ?WorkflowContext $context,
    ): void {
        if (!$context instanceof WorkflowContext) {
            throw new LogicException('A durable operation handle resumed before workflow context initialization.');
        }
        if ($handle->workflowId === $context->workflowId && $handle->runId === $context->runId) {
            return;
        }

        throw new NonDeterministicWorkflow(
            'A durable operation handle cannot be used by a different workflow/run execution.',
            $handle->baseSequence,
            json_encode([
                'workflow_id' => $handle->workflowId,
                'run_id' => $handle->runId,
            ], JSON_THROW_ON_ERROR),
            json_encode([
                'workflow_id' => $context->workflowId,
                'run_id' => $context->runId,
            ], JSON_THROW_ON_ERROR),
            'durable_operation_handle_execution_mismatch',
        );
    }

    /**
     * @param array<int, array<string, mixed>> $stepsBySequence
     * @param array<string, array<string, mixed>> $selectionCancellations
     * @param array<string, int> $selectionCancellationOrders
     * @return array{resolved: bool, value: \Closure(): mixed, failure: ?Throwable, resolution_orders: list<int>}
     */
    private function durableHandleResolution(
        DurableOperationHandle $handle,
        array $stepsBySequence,
        array $selectionCancellations,
        array $selectionCancellationOrders,
    ): array {
        $none = static fn (): mixed => null;
        if ($this->selectionCancellationForHandle($handle, $selectionCancellations) !== null) {
            return [
                'resolved' => true,
                'value' => $none,
                'resolution_orders' => [$selectionCancellationOrders[$handle->selectionGroupId.':'.$handle->baseSequence]],
                'failure' => new DurableOperationCancelled(
                    $handle->selectionGroupId,
                    $handle->key,
                    $handle->index,
                    $handle->kind,
                    $handle->identity,
                ),
            ];
        }

        if ($handle->operation instanceof DeferredWorkflowOperation) {
            $step = $stepsBySequence[$handle->baseSequence] ?? null;

            return is_array($step) && $step['resolved'] === true
                ? ['resolved' => true, 'value' => static fn (): mixed => self::recordedValue($step), 'failure' => $step['failure'],
                    'resolution_orders' => $this->blockingResolutionOrders($step)]
                : ['resolved' => false, 'value' => $none, 'failure' => null, 'resolution_orders' => []];
        }

        $ended = [];
        $pending = false;
        $failures = [];
        $resolvedOrders = [];
        foreach ($handle->operation->leafDescriptors($handle->baseSequence) as $descriptor) {
            $step = $stepsBySequence[$handle->baseSequence + $descriptor['offset']] ?? null;
            if (!is_array($step) || $step['resolved'] !== true) {
                $pending = true;
                continue;
            }
            if ($step['failure'] instanceof Throwable) {
                $failures[] = $step;
                continue;
            }
            foreach ($this->blockingResolutionOrders($step) as $order) {
                $resolvedOrders[] = $order;
            }
            $ended[$descriptor['offset']] = $step;
        }
        if ($failures !== []) {
            usort($failures, static fn (array $left, array $right): int =>
                $left['resolution_order'] <=> $right['resolution_order']);

            return ['resolved' => true, 'value' => $none, 'failure' => $failures[0]['failure'],
                'resolution_orders' => [...array_values(array_filter($resolvedOrders,
                    static fn (int $order): bool => $order <= $failures[0]['resolution_order'])),
                    ...$this->blockingResolutionOrders($failures[0])]];
        }
        if ($pending) {
            return ['resolved' => false, 'value' => $none, 'failure' => null, 'resolution_orders' => []];
        }
        ksort($ended);

        return [
            'resolved' => true,
            'value' => static fn (): mixed => $handle->operation->nestedResults(array_map(self::recordedValue(...), array_values($ended))),
            'failure' => null,
            'resolution_orders' => $resolvedOrders,
        ];
    }

    /**
     * @param array{shape: string, resolution_order: int} $step
     * @return list<int>
     */
    private function blockingResolutionOrders(array $step): array
    {
        if (in_array($step['shape'], ['side_effect', 'version_marker', 'memo', 'search_attributes', 'scope_cancellation'], true)) {
            return [];
        }

        return [$step['resolution_order']];
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param list<int> $orders
     */
    private function advanceCancellationClock(WorkflowContext $context, array $history, array $orders): void
    {
        if (!$context->hasDeliveredCancellation()) {
            return;
        }
        sort($orders, SORT_NUMERIC);
        foreach ($orders as $order) {
            $context->observeCancellationReplayTime($history[$order] ?? null);
        }
    }

    /**
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param array<string, mixed>|null $step
     */
    private function resumeExecution(Fiber $execution, BusinessReplayClock $clock, mixed $value, ?array $step = null): mixed
    {
        if ($step !== null) {
            $this->replayedContext?->get()?->passedRecordedStep();
        }
        $clock->consume($step);

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /** @param list<array<string, mixed>> $history */
    private static function scopeHasRequest(array $history, string $scopeId): bool
    {
        foreach ($history as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) === 'CancellationScopeRequested' && ($event['payload']['scope_id'] ?? null) === $scopeId) {
                return true;
            }
        }

        return false;
    }

    /**
     * Resume after a wait that ends in this task. The Server records the time of the task's claim for its end.
     *
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param array<string, mixed> $task
     */
    private function resumeInThisTask(Fiber $execution, BusinessReplayClock $clock, WorkflowContext $context, array $task, mixed $value): mixed
    {
        $startedAt = $task['started_at'] ?? null;
        if (is_string($startedAt)) {
            $clock->consumeTaskStart($startedAt);
            if ($context->hasDeliveredCancellation()) {
                $context->observeCancellationReplayTime(['timestamp' => $startedAt]);
            }
        }

        return $this->resume($execution, $clock, $value);
    }

    /** @param Fiber<mixed, mixed, mixed, mixed> $execution */
    private function resume(Fiber $execution, BusinessReplayClock $clock, mixed $value): mixed
    {
        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /**
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param array<string, mixed>|null $step
     */
    private function throwIntoExecution(Fiber $execution, BusinessReplayClock $clock, Throwable $failure, ?array $step = null): mixed
    {
        $clock->consume($step);

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->throw($failure)));
    }

    /** @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param list<array{step: array<string, mixed>, path: list<array<string, mixed>>, offset: int}> $members
     */
    private function resumeGroupExecution(Fiber $execution, BusinessReplayClock $clock, mixed $value, array $members, int $size): mixed
    {
        $clock->consumeGroup($members, $size, $this->groupClockPathMatches(...));

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /** @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param list<array{step: array<string, mixed>, path: list<array<string, mixed>>, offset: int}> $members
     */
    private function throwGroupIntoExecution(Fiber $execution, BusinessReplayClock $clock, Throwable $failure, array $members, int $size, int $order): mixed
    {
        $clock->consumeGroup($members, $size, $this->groupClockPathMatches(...), $order);

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->throw($failure)));
    }

    /** @param array<string, mixed> $body
     * @param list<array<string, mixed>> $expected
     */
    private function groupClockPathMatches(array $body, array $expected): bool
    {
        $sequence = $body['sequence'] ?? null;

        return is_int($sequence) && $this->parallelPath($body, $sequence) === $expected;
    }

    /**
     * @param array<string, array<string, mixed>> $selectionCancellations
     * @return array<string, mixed>|null
     */
    private function selectionCancellationForHandle(
        DurableOperationHandle $handle,
        array $selectionCancellations,
    ): ?array {
        $payload = $selectionCancellations[$handle->selectionGroupId.':'.$handle->baseSequence] ?? null;
        if (!is_array($payload)) {
            return null;
        }

        foreach ([
            'selection_group_id' => $handle->selectionGroupId,
            'member_key' => $handle->key,
            'member_index' => $handle->index,
            'member_base_sequence' => $handle->baseSequence,
            'member_size' => $handle->size,
            'operation_kind' => $handle->kind,
            'operation_identity' => $handle->identity,
        ] as $field => $expected) {
            if (($payload[$field] ?? null) === $expected) {
                continue;
            }

            throw new NonDeterministicWorkflow(
                "Selection cancellation field {$field} does not match the authored durable member.",
                $handle->baseSequence,
                'SelectionOperationCancelled matching the authored selection handle',
                json_encode($payload, JSON_THROW_ON_ERROR),
                'selection_cancellation_member_mismatch',
            );
        }

        return $payload;
    }

    /**
     * @param array<int|string, DurableOperationHandle> $handles
     * @param array<string, array<string, mixed>> $selectionCancellations
     */
    private function validateSelectionCancellationsForHandles(
        array $handles,
        array $selectionCancellations,
    ): void {
        $first = reset($handles);
        if (!$first instanceof DurableOperationHandle) {
            return;
        }
        $byBase = [];
        foreach ($handles as $handle) {
            $byBase[$handle->baseSequence] = $handle;
        }
        foreach ($selectionCancellations as $payload) {
            if (($payload['selection_group_id'] ?? null) !== $first->selectionGroupId) {
                continue;
            }
            $memberBase = $payload['member_base_sequence'] ?? null;
            $handle = is_int($memberBase) ? ($byBase[$memberBase] ?? null) : null;
            if (!$handle instanceof DurableOperationHandle) {
                throw new NonDeterministicWorkflow(
                    'Selection cancellation member base does not name an authored durable member.',
                    is_int($memberBase) ? $memberBase : null,
                    'SelectionOperationCancelled matching an authored selection handle',
                    json_encode($payload, JSON_THROW_ON_ERROR),
                    'selection_cancellation_member_mismatch',
                );
            }
            $this->selectionCancellationForHandle($handle, $selectionCancellations);
        }
    }

    /**
     * Decode the inline Avro map envelope returned by Server history.
     *
     * External memo command references are resolved by the runtime before the
     * MemoUpserted event is recorded, so replay always consumes inline bytes.
     *
     * @return array<string, mixed>
     */
    private function decodeMemoHistoryMap(
        mixed $envelope,
        int $sequence,
        string $field,
        bool $requireEntries,
    ): array {
        try {
            if (!is_array($envelope)) {
                throw new LogicException('expected an Avro payload envelope object');
            }

            $keys = array_keys($envelope);
            sort($keys);
            if ($keys !== ['blob', 'codec']) {
                throw new LogicException('expected exactly the public {codec, blob} payload envelope');
            }

            $decoded = $this->codec->decodeEnvelope($envelope);
            if ($decoded instanceof AvroMapValue) {
                $entries = [];
                foreach ($decoded->pairs as [$key, $value]) {
                    $entries[$key] = $value;
                }
                $decoded = $entries;
            }
            if (!is_array($decoded)) {
                throw new LogicException('the Avro payload must decode to a string-keyed map');
            }
            if ($decoded === []) {
                if (!$requireEntries) {
                    return [];
                }

                throw new LogicException('the memo entries map must not be empty');
            }
            if (array_is_list($decoded)) {
                throw new LogicException('the Avro payload must decode to a string-keyed map');
            }

            return WorkflowCommand::canonicalMemoEntries($decoded);
        } catch (NonDeterministicWorkflow $exception) {
            throw $exception;
        } catch (Throwable $exception) {
            throw new NonDeterministicWorkflow(
                "MemoUpserted history at sequence {$sequence} has an invalid {$field} envelope: {$exception->getMessage()}",
                $sequence,
                "Avro memo {$field} payload envelope",
                get_debug_type($envelope),
                $field === 'entries' ? 'memo_entries_invalid' : 'memo_merged_projection_invalid',
            );
        }
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return array{bool, ?ContinueAsNewTargetBuild, bool}
     */
    private function terminalHistory(array $history): array
    {
        $completed = false;
        $continuation = null;
        $hasBuildTransition = false;
        foreach ($history as $event) {
            $type = $event['event_type'] ?? $event['type'] ?? null;
            if ($type === 'WorkflowCompleted') {
                $completed = true;
            } elseif ($type === 'WorkflowContinuedAsNew') {
                if ($continuation !== null) {
                    throw new NonDeterministicWorkflow('History records multiple continuations for the same run.',
                        reason: 'invalid_continue_as_new_transition');
                }
                $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
                $continuation = ContinueAsNewTargetBuild::Inherited;
                if (array_key_exists('build_transition', $payload)) {
                    $transition = $payload['build_transition'];
                    $resolution = is_array($transition) && is_string($transition['resolution'] ?? null)
                        ? ContinueAsNewTargetBuild::tryFrom($transition['resolution'])
                        : null;
                    if (!is_array($transition) || $resolution === null
                        || !array_key_exists('from_compatibility', $transition)
                        || !array_key_exists('to_compatibility', $transition)
                        || ($transition['from_compatibility'] !== null && !is_string($transition['from_compatibility']))
                        || ($transition['to_compatibility'] !== null && !is_string($transition['to_compatibility']))) {
                        throw new NonDeterministicWorkflow('History records an invalid continue-as-new build transition.',
                            reason: 'invalid_continue_as_new_transition');
                    }
                    $continuation = $resolution;
                    $hasBuildTransition = true;
                }
            }
        }

        return [$completed || $continuation !== null, $continuation, $hasBuildTransition];
    }

    /**
     * @param list<array{
     *     sequence: int,
     *     shape: string,
     *     detail: ?string,
     *     resolved: bool,
     *     value: mixed,
     *     failure: ?Throwable,
     *     condition_key: ?string,
     *     condition_definition_fingerprint: ?string,
     *     timeout_seconds: ?int,
     *     parallel_path: list<array<string, mixed>>,
     *     resolution_order: int
     * }> $steps
     */
    private function assertNoRemainingSteps(array $steps, int $stepCursor, string $terminalCommand): void
    {
        if ($stepCursor >= count($steps)) {
            return;
        }

        $step = $steps[$stepCursor];
        throw new NonDeterministicWorkflow(
            "Workflow reached {$terminalCommand} before consuming its recorded durable history.",
            $step['sequence'],
            $step['shape'],
            $terminalCommand,
        );
    }

    /**
     * The identity a signal to another workflow recorded in ExternalSignalRequested:
     * target, optional run, signal name and the canonical Avro bytes of its arguments.
     *
     * @param array<string, mixed> $payload
     * @return array{workflow_id: string, run_id: ?string, signal_name: string, arguments: string}
     */
    private function externalSignalRequest(array $payload, int $sequence): array
    {
        $invalid = static function (string $detail) use ($sequence): never {
            throw new NonDeterministicWorkflow(
                "ExternalSignalRequested history at sequence {$sequence} {$detail}.",
                $sequence,
                'target_workflow_instance_id, signal_name and Avro arguments',
                $detail,
                'external_signal_history_invalid',
            );
        };
        if (($this->sequence($payload) ?? 0) <= 0) {
            $invalid('has no positive workflow sequence');
        }
        $workflowId = $payload['target_workflow_instance_id'] ?? null;
        $runId = $payload['target_workflow_run_id'] ?? null;
        $signalName = $payload['signal_name'] ?? null;
        if (!is_string($workflowId) || $workflowId === '') {
            $invalid('is missing its target workflow instance');
        }
        if ($runId !== null && (!is_string($runId) || $runId === '')) {
            $invalid('has an invalid target run');
        }
        if (!is_string($signalName) || $signalName === '') {
            $invalid('is missing its signal name');
        }
        $arguments = $payload['arguments'] ?? null;
        if (!is_array($arguments) && !is_string($arguments)) {
            $invalid('is missing its arguments');
        }
        if (is_string($arguments)) {
            $arguments = ['codec' => $payload['payload_codec'] ?? $this->codec->name(), 'blob' => $arguments];
        }
        try {
            $canonical = AvroPayloadCodec::canonicalize($this->codec->encode($this->codec->decodeEnvelope($arguments)));
        } catch (Throwable) {
            $invalid('has arguments this worker cannot decode');
        }

        return ['workflow_id' => $workflowId, 'run_id' => $runId, 'signal_name' => $signalName, 'arguments' => $canonical];
    }

    /**
     * @param array<string, mixed> $payload
     * @param array{workflow_id: string, run_id: ?string, signal_name: string, arguments: string} $request
     */
    private function externalSignalResult(string $type, array $payload, array $request, int $sequence): ExternalSignalResult
    {
        $outcome = ExternalSignalOutcome::tryFrom(is_string($payload['outcome'] ?? null)
            ? $payload['outcome']
            : ($type === 'ExternalSignalDelivered' ? 'delivered' : ''));
        if ($outcome === null || ($outcome === ExternalSignalOutcome::Delivered) !== ($type === 'ExternalSignalDelivered')) {
            throw new NonDeterministicWorkflow(
                "{$type} history at sequence {$sequence} records an unsupported outcome.",
                $sequence,
                $type === 'ExternalSignalDelivered' ? 'delivered' : 'target_not_found, target_closed or rejected',
                is_scalar($payload['outcome'] ?? null) ? (string) $payload['outcome'] : get_debug_type($payload['outcome'] ?? null),
                'external_signal_history_invalid',
            );
        }
        foreach (['target_workflow_instance_id' => 'workflow_id', 'signal_name' => 'signal_name'] as $field => $requested) {
            if (array_key_exists($field, $payload) && $payload[$field] !== $request[$requested]) {
                throw new NonDeterministicWorkflow(
                    "{$type} history at sequence {$sequence} changes the {$field} of its request.",
                    $sequence,
                    $request[$requested],
                    is_scalar($payload[$field]) ? (string) $payload[$field] : get_debug_type($payload[$field]),
                    'external_signal_history_invalid',
                );
            }
        }
        $string = static fn (mixed $value): ?string => is_string($value) && $value !== '' ? $value : null;

        return new ExternalSignalResult(
            $outcome,
            $request['workflow_id'],
            $request['signal_name'],
            $string($payload['target_workflow_run_id'] ?? null),
            $outcome === ExternalSignalOutcome::Delivered ? null : $string($payload['reason'] ?? null),
            $string($payload['message'] ?? null),
            $string($payload['target_command_id'] ?? null),
            $string($payload['target_signal_id'] ?? null),
            $string($payload['request_id'] ?? null),
            ($payload['retained'] ?? false) === true,
        );
    }

    /**
     * A replayed signal must name the same target, run, signal and arguments
     * it recorded. Diagnostics never include argument values.
     *
     * @param array<string, mixed> $step
     */
    private function assertExternalSignalMatches(WorkflowCommand $command, array $step): void
    {
        $recorded = $step['external_signal'] ?? null;
        if (!is_array($recorded)) {
            throw new NonDeterministicWorkflow('A signal to another workflow has no recorded request.', $step['sequence'],
                reason: 'external_signal_history_invalid');
        }
        $authored = $command->attributes;
        foreach (['workflow_id' => 'target workflow', 'run_id' => 'target run', 'signal_name' => 'signal name'] as $field => $label) {
            if (($authored[$field] ?? null) !== $recorded[$field]) {
                throw new NonDeterministicWorkflow(
                    "A replayed signal to another workflow changed its {$label}.",
                    $step['sequence'],
                    $recorded[$field] ?? '<none>',
                    $authored[$field] ?? '<none>',
                    'external_signal_mismatch',
                );
            }
        }
        $found = ArgumentComparison::between($recorded['arguments'], $this->codec->encode($authored['arguments_value'] ?? []));
        if ($this->argumentCheck?->signals === true) {
            $this->argumentCheck->take('signal', $recorded['signal_name'], $step['sequence'], $found);
        } elseif ($found->differences !== []) {
            throw new NonDeterministicWorkflow(
                "A replayed signal to another workflow changed its arguments at {$found->paths()}.",
                $step['sequence'],
                'the recorded arguments',
                'different arguments',
                'external_signal_mismatch',
            );
        }
    }

    /**
     * @param list<array<string, mixed>> $parallelPath
     * @return array{
     *     sequence: int,
     *     shape: string,
     *     detail: ?string,
     *     resolved: bool,
     *     value: mixed,
     *     failure: ?Throwable,
     *     condition_key: ?string,
     *     condition_definition_fingerprint: ?string,
     *     timeout_seconds: ?int,
     *     parallel_path: list<array<string, mixed>>,
     *     resolution_order: int,
     * }
     */
    private function step(
        int $sequence,
        string $shape,
        ?string $detail = null,
        ?string $conditionKey = null,
        ?string $conditionDefinitionFingerprint = null,
        ?int $timeoutSeconds = null,
        array $parallelPath = [],
        int $resolutionOrder = PHP_INT_MAX,
    ): array {
        return [
            'sequence' => $sequence,
            'shape' => $shape,
            'detail' => $detail,
            'resolved' => false,
            'value' => null,
            'failure' => null,
            'condition_key' => $conditionKey,
            'condition_definition_fingerprint' => $conditionDefinitionFingerprint,
            'timeout_seconds' => $timeoutSeconds,
            'parallel_path' => $parallelPath,
            'resolution_order' => $resolutionOrder,
        ];
    }

    /**
     * @param list<array<string, mixed>> $parallelPath
     * @return array{
     *     sequence: int,
     *     shape: string,
     *     detail: ?string,
     *     resolved: bool,
     *     value: mixed,
     *     failure: ?Throwable,
     *     condition_key: ?string,
     *     condition_definition_fingerprint: ?string,
     *     timeout_seconds: ?int,
     *     parallel_path: list<array<string, mixed>>,
     *     resolution_order: int,
     * }
     */
    private function resolvedStep(
        int $sequence,
        string $shape,
        mixed $value,
        ?Throwable $failure = null,
        ?string $detail = null,
        ?string $conditionKey = null,
        ?string $conditionDefinitionFingerprint = null,
        ?int $timeoutSeconds = null,
        array $parallelPath = [],
        int $resolutionOrder = PHP_INT_MAX,
    ): array
    {
        return [
            'sequence' => $sequence,
            'shape' => $shape,
            'detail' => $detail,
            'resolved' => true,
            'value' => $value,
            'failure' => $failure,
            'condition_key' => $conditionKey,
            'condition_definition_fingerprint' => $conditionDefinitionFingerprint,
            'timeout_seconds' => $timeoutSeconds,
            'parallel_path' => $parallelPath,
            'resolution_order' => $resolutionOrder,
        ];
    }

    /** @param array<string, mixed> $step */
    private function assertCommandMatchesStep(WorkflowCommand $command, array $step): void
    {
        if ($step['value'] instanceof ServiceOperationHistory) {
            $step['value']->assertIntent($command);
        }
        if (($command->attributes['cancellation_scope_id'] ?? 'root') !== ($step['cancellation_scope_id'] ?? 'root')) {
            throw new NonDeterministicWorkflow('Authored operation cancellation scope changed.', $step['sequence'],
                reason: 'cancellation_scope_membership_changed');
        }
        if ($step['shape'] !== $command->historyShape) {
            throw new NonDeterministicWorkflow(
                "History contains {$step['shape']} but workflow scheduled {$command->historyShape}.",
                $step['sequence'],
                $step['shape'],
                $command->historyShape,
            );
        }

        if ($command->historyShape === 'search_attributes') {
            $authored = $this->canonicalSearchAttributes($command->attributes['attributes'] ?? null, $step['sequence'], 'authored');
            $difference = self::searchAttributesDifference($step['search_attributes'] ?? [], $authored);
            if ($difference !== null) {
                // Diagnostics name the key, never the values.
                throw new NonDeterministicWorkflow(
                    "Recorded search attributes changed during replay: {$difference}.",
                    $step['sequence'],
                    'the recorded search attributes',
                    $difference,
                    'search_attribute_value_mismatch',
                );
            }
            $recordedTypes = $step['search_attribute_types'] ?? null;
            if ($recordedTypes !== null && array_key_exists('attribute_types', $command->attributes)
                && $recordedTypes !== $command->attributes['attribute_types']) {
                throw new NonDeterministicWorkflow(
                    'Declared search-attribute types changed during replay.',
                    $step['sequence'], reason: 'search_attribute_type_mismatch',
                );
            }
        }

        if ($command->historyShape === 'external_signal') {
            $this->assertExternalSignalMatches($command, $step);
        }

        if ($command->type === 'start_child_workflow'
            && ($command->attributes['workflow_id'] ?? null) !== ($step['requested_child_id'] ?? null)) {
            throw new NonDeterministicWorkflow(
                'The requested child workflow ID changed during replay.',
                $step['sequence'], reason: 'child_workflow_identity_mismatch',
            );
        }

        $actualDetail = $this->commandDetail($command);
        if ($command->historyShape === 'scope_cancellation' && $step['detail'] !== $actualDetail) {
            throw new NonDeterministicWorkflow('The workflow requested the cancellation of another scope at this sequence.',
                $step['sequence'], $step['detail'], $actualDetail, 'cancellation_scope_request_changed');
        }
        if ($command->type !== 'open_condition_wait'
            && $step['detail'] !== null
            && $actualDetail !== null
            && $step['detail'] !== $actualDetail) {
            throw new NonDeterministicWorkflow(
                "Recorded {$step['shape']} detail changed from {$step['detail']} to {$actualDetail}.",
                $step['sequence'],
                $step['detail'],
                $actualDetail,
            );
        }
        if ($command->historyShape === 'activity') {
            $this->argumentCheck?->activity($command, $step, $this->argumentHistory, $this->codec, $this->payloadProtection, $this->namespace);
        }
    }

    /**
     * @param array<string, mixed> $step
     * @param list<array<string, mixed>> $expectedPath
     */
    private function assertParallelPathMatches(array $step, array $expectedPath): void
    {
        if ($step['parallel_path'] === []) {
            throw new NonDeterministicWorkflow(
                'Recorded parallel member is missing its durable group path.',
                $step['sequence'],
                json_encode($expectedPath, JSON_THROW_ON_ERROR),
                '<missing>',
                'parallel_group_metadata_missing',
            );
        }
        if ($step['parallel_path'] !== $expectedPath) {
            throw new NonDeterministicWorkflow(
                'Recorded parallel-group identity or path changed during replay.',
                $step['sequence'],
                json_encode($step['parallel_path'], JSON_THROW_ON_ERROR),
                json_encode($expectedPath, JSON_THROW_ON_ERROR),
                'parallel_group_shape_mismatch',
            );
        }
    }

    /** @param list<array<string, mixed>> $history */
    private function validateParallelPolicyHistory(array $history): void
    {
        $policies = [];
        $firstFailures = [];
        foreach ($history as $event) {
            $payload = $event['payload'] ?? null;
            if (!is_array($payload)) {
                continue;
            }
            $rawPath = $payload['parallel_group_path'] ?? null;
            $frames = is_array($rawPath) ? $rawPath : [$payload];
            $explicit = array_key_exists(ParallelGroupPolicies::FIELD, $payload);
            foreach ($frames as $frame) {
                $explicit = $explicit || (is_array($frame) && array_key_exists(ParallelGroupPolicies::FIELD, $frame));
            }
            $hasCause = array_key_exists('parallel_group_cancellation', $payload);
            if (!$explicit && !$hasCause) {
                continue;
            }

            $base = $payload['parallel_group_base_sequence'] ?? null;
            $index = $payload['parallel_group_index'] ?? null;
            $ordinal = $event['sequence'] ?? null;
            if (!is_int($base) || !is_int($index) || $base < 1 || $index < 0 || $base > PHP_INT_MAX - $index
                || !is_int($ordinal) || $ordinal < 1) {
                throw new NonDeterministicWorkflow('Explicit parallel groups require canonical group metadata and durable event ordinals.',
                    reason: 'parallel_group_metadata_invalid');
            }

            $slot = $base + $index;
            $path = $this->parallelPath($payload, $slot);
            $root = $path[0] ?? [];
            $policy = $root[ParallelGroupPolicies::FIELD] ?? null;
            $group = $root['parallel_group_id'] ?? null;
            if (!is_string($group) || !is_string($policy)) {
                throw new NonDeterministicWorkflow('Explicit parallel group metadata is missing its root policy.',
                    $slot, reason: 'parallel_group_metadata_invalid');
            }
            foreach ($path as $frame) {
                $id = $frame['parallel_group_id'];
                if (($frame[ParallelGroupPolicies::FIELD] ?? null) !== $policy
                    || (isset($policies[$id]) && $policies[$id] !== $policy)) {
                    throw new NonDeterministicWorkflow('Recorded failure policies disagree within a parallel group.',
                        $slot, reason: 'parallel_group_history_conflict');
                }
                $policies[$id] = $policy;
            }

            $type = $event['event_type'] ?? $event['type'] ?? null;
            if ($hasCause) {
                $cause = $payload['parallel_group_cancellation'];
                $failureOrdinal = is_array($cause) ? ($cause['failure_event_sequence'] ?? null) : null;
                $failedIndex = is_array($cause) ? ($cause['failed_member_index'] ?? null) : null;
                if ($policy !== ParallelGroupPolicies::CANCEL_REMAINING
                    || !in_array($type, ['ActivityCancelled', 'TimerCancelled', 'ConditionWaitCancelled',
                        'SignalWaitCancelled', 'ChildCancellationRequested'], true)
                    || !is_array($cause) || count($cause) !== 4
                    || ($cause['schema'] ?? null) !== 'durable-workflow.parallel-group-cancellation/v1'
                    || ($cause['policy'] ?? null) !== $policy
                    || !is_int($failureOrdinal) || $failureOrdinal < 1 || $failureOrdinal >= $ordinal
                    || !is_int($failedIndex) || $failedIndex === $root['parallel_group_index']
                    || ($firstFailures[$group] ?? null) !== [$failureOrdinal, $failedIndex]) {
                    throw new NonDeterministicWorkflow('Recorded sibling cancellation does not identify its first member failure.',
                        $slot, reason: 'parallel_group_cancellation_history_invalid');
                }
            }
            if ($policy === ParallelGroupPolicies::CANCEL_REMAINING && self::initiatesParallelCancellation($type)) {
                $firstFailures[$group] ??= [$ordinal, $root['parallel_group_index']];
            }
        }
    }

    private static function initiatesParallelCancellation(mixed $eventType): bool
    {
        return in_array($eventType, ['ActivityFailed', 'ActivityTimedOut', 'ChildRunFailed',
            'ChildRunCancelled', 'ChildRunTerminated'], true);
    }

    /**
     * @param array<string, mixed> $payload
     * @return list<array<string, mixed>>
     */
    private function parallelPath(array $payload, int $sequence): array
    {
        $fields = [
            'parallel_group_id',
            'parallel_group_kind',
            'parallel_group_base_sequence',
            'parallel_group_size',
            'parallel_group_index',
            'parallel_group_mode',
            ParallelGroupPolicies::FIELD,
            'selection_member_key',
            'selection_member_index',
            'selection_member_base_sequence',
            'selection_member_size',
            'selection_member_kind',
        ];
        $hasMetadata = array_key_exists('parallel_group_path', $payload);
        foreach ($fields as $field) {
            $hasMetadata = $hasMetadata || array_key_exists($field, $payload);
        }
        if (!$hasMetadata) {
            return [];
        }

        $topLevel = $this->parallelEntry($payload, $sequence);
        $rawPath = $payload['parallel_group_path'] ?? null;
        if ($rawPath === null && !array_key_exists(ParallelGroupPolicies::FIELD, $payload)) {
            return [$topLevel];
        }
        if (!is_array($rawPath) || !array_is_list($rawPath) || $rawPath === []) {
            throw new NonDeterministicWorkflow(
                'Parallel-group history contains an invalid group path.',
                $sequence,
                'non-empty parallel_group_path list',
                get_debug_type($rawPath),
                'parallel_group_metadata_invalid',
            );
        }

        $path = [];
        foreach ($rawPath as $entry) {
            if (!is_array($entry)) {
                throw new NonDeterministicWorkflow(
                    'Parallel-group history contains a non-object path entry.',
                    $sequence,
                    'parallel group metadata object',
                    get_debug_type($entry),
                    'parallel_group_metadata_invalid',
                );
            }
            $path[] = $this->parallelEntry($entry, $sequence);
        }

        if ($path[array_key_last($path)] !== $topLevel) {
            throw new NonDeterministicWorkflow(
                'Parallel-group history top-level fields do not match the innermost path entry.',
                $sequence,
                json_encode($path[array_key_last($path)], JSON_THROW_ON_ERROR),
                json_encode($topLevel, JSON_THROW_ON_ERROR),
                'parallel_group_metadata_invalid',
            );
        }

        return $path;
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private function parallelEntry(array $payload, int $sequence): array
    {
        $id = $payload['parallel_group_id'] ?? null;
        $kind = $payload['parallel_group_kind'] ?? null;
        $base = $payload['parallel_group_base_sequence'] ?? null;
        $size = $payload['parallel_group_size'] ?? null;
        $index = $payload['parallel_group_index'] ?? null;
        $mode = $payload['parallel_group_mode'] ?? (is_string($id) && str_starts_with($id, 'select-calls:')
            ? 'select'
            : 'all');
        $policy = $payload[ParallelGroupPolicies::FIELD] ?? null;
        if (!is_string($id) || $id === ''
            || !is_string($kind) || !in_array($kind, ['activity', 'child', 'timer', 'condition', 'mixed'], true)
            || !is_string($mode) || !in_array($mode, ['all', 'select'], true)
            || !is_int($base) || $base < 1
            || !is_int($size) || $size < 1 || $size > WorkflowContext::MAX_PARALLEL_OPERATIONS
            || !is_int($index) || $index < 0 || $index >= $size
            || $sequence !== $base + $index
            || (array_key_exists(ParallelGroupPolicies::FIELD, $payload)
                && ($mode !== 'all' || !ParallelGroupPolicies::supports($policy)))) {
            throw new NonDeterministicWorkflow(
                'Parallel-group history contains invalid identity, bounds, or path fields.',
                $sequence,
                'valid group, base-sequence, size, index, and path identity',
                json_encode($payload, JSON_THROW_ON_ERROR),
                'parallel_group_metadata_invalid',
            );
        }

        $prefix = $mode === 'select' ? 'select-calls' : match ($kind) {
            'activity' => 'parallel-activities',
            'child' => 'parallel-children',
            'timer' => 'parallel-timers',
            default => 'parallel-calls',
        };
        $expectedId = sprintf('%s:%d:%d', $prefix, $base, $size);
        if ($id !== $expectedId) {
            throw new NonDeterministicWorkflow(
                'Parallel-group history contains an incompatible stable group ID.',
                $sequence,
                $expectedId,
                $id,
                'parallel_group_metadata_invalid',
            );
        }

        $entry = array_filter([
            'parallel_group_id' => $id,
            'parallel_group_kind' => $kind,
            'parallel_group_mode' => $mode === 'select' ? 'select' : null,
            ParallelGroupPolicies::FIELD => $policy,
            'parallel_group_base_sequence' => $base,
            'parallel_group_size' => $size,
            'parallel_group_index' => $index,
        ], static fn (mixed $value): bool => $value !== null);

        if ($mode === 'select') {
            $memberKey = $payload['selection_member_key'] ?? null;
            $memberIndex = $payload['selection_member_index'] ?? null;
            $memberBase = $payload['selection_member_base_sequence'] ?? null;
            $memberSize = $payload['selection_member_size'] ?? null;
            $memberKind = $payload['selection_member_kind'] ?? null;
            if (!((is_string($memberKey) && $memberKey !== '') || (is_int($memberKey) && $memberKey >= 0))
                || !is_int($memberIndex) || $memberIndex < 0
                || !is_int($memberBase) || $memberBase < $base
                || !is_int($memberSize) || $memberSize < 1
                || !is_string($memberKind)
                || !in_array($memberKind, ['activity', 'child', 'timer', 'signal', 'condition', 'group'], true)
                || $sequence < $memberBase || $sequence >= $memberBase + $memberSize) {
                throw new NonDeterministicWorkflow(
                    'Selection-group history contains invalid durable member identity.',
                    $sequence,
                    'stable member key, index, base sequence, and size',
                    json_encode($payload, JSON_THROW_ON_ERROR),
                    'selection_group_metadata_invalid',
                );
            }
            $entry = [
                ...$entry,
                'selection_member_key' => $memberKey,
                'selection_member_index' => $memberIndex,
                'selection_member_base_sequence' => $memberBase,
                'selection_member_size' => $memberSize,
                'selection_member_kind' => $memberKind,
            ];
        }

        return $entry;
    }

    /**
     * @param array<string, mixed> $payload
     * @param array<string, mixed>|null $previous
     * @return list<array<string, mixed>>
     */
    private function resolutionParallelPath(array $payload, ?array $previous, int $sequence): array
    {
        $current = $this->parallelPath($payload, $sequence);
        $recorded = is_array($previous['parallel_path'] ?? null) ? $previous['parallel_path'] : [];
        if ($current !== [] && $recorded !== [] && $current !== $recorded) {
            throw new NonDeterministicWorkflow(
                'Parallel-group metadata changed between scheduling and resolution history.',
                $sequence,
                json_encode($recorded, JSON_THROW_ON_ERROR),
                json_encode($current, JSON_THROW_ON_ERROR),
                'parallel_group_history_conflict',
            );
        }

        return $current !== [] ? $current : $recorded;
    }

    private function commandDetail(WorkflowCommand $command): ?string
    {
        if ($command->historyShape === 'activity') {
            $activityType = $command->attributes['activity_type'] ?? null;

            return is_string($activityType) && $activityType !== ''
                ? ($command->type === 'record_local_activity' ? 'local:' : '').$activityType
                : null;
        }

        $value = match ($command->historyShape) {
            'child_workflow' => $command->attributes['workflow_type'] ?? null,
            'version_marker' => $command->attributes['change_id'] ?? null,
            'scope_cancellation' => $command->attributes['scope_id'] ?? null,
            'memo' => $this->codec->encode(
                WorkflowCommand::canonicalMemoEntries($command->attributes['entries'] ?? []),
            ),
            'condition_wait' => $this->conditionDetail(
                $this->stringValue($command->attributes['condition_key'] ?? null),
                $this->stringValue($command->attributes['condition_definition_fingerprint'] ?? null),
            ),
            default => null,
        };

        return $value === null ? null : (string) $value;
    }

    private const SEARCH_ATTRIBUTE_MAX_STRING_LENGTH = 2048;

    private const SEARCH_ATTRIBUTE_MAX_KEYWORD_LENGTH = 255;

    /**
     * @param array<string, mixed> $attributes
     * @return array<string, string>
     */
    private function recordedSearchAttributeTypes(array $attributes, mixed $types, int $sequence): array
    {
        try {
            // The Server records an empty text as it was sent, with a type beside it.
            $values = array_map(static fn (mixed $value): mixed => is_string($value) && trim($value) === '' ? null : $value, $attributes);

            return SearchAttributeTypes::canonical($values, $types);
        } catch (\InvalidArgumentException $error) {
            throw new NonDeterministicWorkflow(
                $error->getMessage(), $sequence, reason: 'search_attribute_types_malformed',
            );
        }
    }

    /**
     * The canonical replay identity of a search-attribute upsert's values.
     *
     * History keeps the values as Core's UpsertSearchAttributesCall normalizes
     * them: a non-empty map with 1-64 character URL-safe string keys; each
     * value null, a bool, an int, a finite float, a string of at most 2048
     * characters or a list of strings of at most 255 characters each; strings
     * and list items trimmed, an empty scalar string as a deletion, keys
     * sorted. The authored call is normalized the same way. Anything outside
     * that set, recorded or authored, refuses replay instead of being coerced.
     *
     * Explicitly authored types bind separately against known recorded types.
     * Legacy one-argument calls remain value-only because effective types may
     * come from a namespace registration the worker cannot see. Histories
     * without type metadata also retain value-only compatibility.
     *
     * @return array<string, null|bool|int|float|string|list<string>>
     */
    private function canonicalSearchAttributes(mixed $attributes, int $sequence, string $origin): array
    {
        $refuse = static function (string $detail) use ($sequence, $origin): never {
            throw new NonDeterministicWorkflow(
                "The {$origin} search attributes at sequence {$sequence} are not portable: {$detail}.",
                $sequence,
                'a non-empty map of portable keys to null, bool, int, finite float, string or string-list values',
                $detail,
                'search_attributes_unportable',
            );
        };
        if (!is_array($attributes) || $attributes === []) {
            $refuse('expected a non-empty map');
        }
        $normalized = [];
        foreach ($attributes as $key => $value) {
            if (!is_string($key) || preg_match('/\A[A-Za-z0-9_.:-]{1,64}\z/', $key) !== 1) {
                $refuse(is_string($key) ? 'a key is not a 1-64 character URL-safe string' : 'a key is not a string');
            }
            if (is_string($value)) {
                $value = trim($value);
                $length = self::characterLength($value);
                if ($length === null || $length > self::SEARCH_ATTRIBUTE_MAX_STRING_LENGTH) {
                    $refuse("[{$key}] is not a UTF-8 string of at most ".self::SEARCH_ATTRIBUTE_MAX_STRING_LENGTH.' characters');
                }
                $value = $value === '' ? null : $value;
            } elseif (is_float($value)) {
                if (!is_finite($value)) {
                    $refuse("[{$key}] is not a finite number");
                }
            } elseif (is_array($value)) {
                if (!array_is_list($value)) {
                    $refuse("[{$key}] is a map, not a list");
                }
                foreach ($value as $index => $item) {
                    if (!is_string($item)) {
                        $refuse("[{$key}] list value {$index} is not a string");
                    }
                    $item = trim($item);
                    $length = self::characterLength($item);
                    if ($length === null || $length > self::SEARCH_ATTRIBUTE_MAX_KEYWORD_LENGTH) {
                        $refuse("[{$key}] list value {$index} is not a UTF-8 string of at most ".self::SEARCH_ATTRIBUTE_MAX_KEYWORD_LENGTH.' characters');
                    }
                    $value[$index] = $item;
                }
            } elseif ($value !== null && !is_bool($value) && !is_int($value)) {
                $refuse("[{$key}] is a ".get_debug_type($value));
            }
            $normalized[$key] = $value;
        }
        ksort($normalized, SORT_STRING);

        return $normalized;
    }

    private static function characterLength(string $value): ?int
    {
        $length = preg_match_all('/./su', $value);

        return $length === false ? null : $length;
    }

    /**
     * Compare two canonical maps structurally and type-strictly, without any
     * JSON or php.ini dependent formatting. An int and a float are different
     * values; floats compare numerically, so -0.0 equals 0.0.
     *
     * @param array<string, mixed> $recorded
     * @param array<string, mixed> $authored
     * @return string|null a payload-free description of the first difference
     */
    private static function searchAttributesDifference(array $recorded, array $authored): ?string
    {
        if (array_keys($recorded) !== array_keys($authored)) {
            return 'the key set changed';
        }
        foreach ($recorded as $key => $value) {
            $other = $authored[$key];
            $same = match (true) {
                is_float($value) => is_float($other) && $value == $other,
                is_array($value) => is_array($other) && $value === $other,
                default => $value === $other,
            };
            if (!$same) {
                return "[{$key}] changed";
            }
        }

        return null;
    }

    /** @param array<string, mixed> $payload */
    private function payloadDetail(array $payload, string $shape): ?string
    {
        if ($shape === 'activity') {
            $activityType = $payload['activity_type'] ?? $payload['activity_name'] ?? null;

            return is_string($activityType) && $activityType !== ''
                ? (($payload['execution_mode'] ?? null) === 'local' ? 'local:' : '').$activityType
                : null;
        }

        $value = match ($shape) {
            'timer' => $payload['delay_seconds'] ?? null,
            'child_workflow' => $payload['child_workflow_type'] ?? $payload['workflow_type'] ?? null,
            'version_marker' => $payload['change_id'] ?? null,
            'condition_wait' => $this->conditionDetail(
                $this->stringValue($payload['condition_key'] ?? null),
                $this->stringValue($payload['condition_definition_fingerprint'] ?? null),
            ),
            default => null,
        };

        return $value === null ? null : (string) $value;
    }

    /**
     * The result that the history has for a step. It is read when the workflow gets it and not kept, so the memory of
     * a replay doesn't grow with every result, only with what the workflow itself keeps.
     *
     * @param array<string, mixed> $step
     */
    private static function recordedValue(array $step): mixed
    {
        return $step['value'] instanceof \Closure ? ($step['value'])() : $step['value'];
    }

    /**
     * Bind a recorded activity or child-workflow result to the kind the workflow declared.
     *
     * Runs before the result reaches workflow code, so the fault cannot be caught there.
     *
     * @param array<string, mixed> $step
     */
    private function bindRecordedResult(WorkflowCommand $command, array $step): mixed
    {
        $value = self::recordedValue($step);
        $expected = $command->activityResultKind;
        if ($expected === null) {
            return $value;
        }

        $actual = ActivityResultKind::forValue($value);
        if ($actual !== $expected) {
            if ($command->historyShape === 'child_workflow') {
                throw new HistoryPayloadTypeMismatch('ChildRunCompleted', $step['result_event_sequence'] ?? null,
                    HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH);
            }
            throw new ActivityResultTypeMismatch(
                (string) $command->attributes['activity_type'],
                $step['result_event_sequence'] ?? null,
                $expected->value,
                $actual->value ?? get_debug_type($value),
            );
        }

        return $value;
    }

    /** @param array<string, mixed> $event */
    private static function eventSequence(array $event): ?int
    {
        return is_int($event['sequence'] ?? null) ? $event['sequence'] : null;
    }

    /**
     * Decode a recorded activity, child-workflow or side-effect result.
     *
     * Bytes this worker cannot decode or open, and an external object whose
     * bytes differ from its recorded SHA-256, fault the workflow task at the
     * event's sequence instead of failing the workflow.
     *
     * @param array<string, mixed> $payload
     */
    private function decodeResult(
        array $payload,
        string $boundary = 'workflow_result',
        string $event = 'ChildRunCompleted',
        ?int $sequence = null,
    ): mixed {
        $raw = $payload['result'] ?? $payload['output'] ?? null;
        if (($unreadable = RuntimePayloads::unreadableReason($raw)) !== null) {
            throw HistoryPayloadTypeMismatch::external($unreadable, $event, $sequence);
        }
        try {
            if ($this->payloadProtection !== null) {
                return $this->payloadProtection->openEnvelope($raw, new PayloadProtectionContext($this->namespace, $boundary));
            }
            if (is_array($raw) || is_string($raw)) {
                return $this->codec->decodeEnvelope($raw);
            }
        } catch (CodecException|PayloadProtectionException) {
            throw new HistoryPayloadTypeMismatch($event, $sequence);
        }

        return $raw;
    }

    /**
     * The run's close cancelled this activity after the workflow had moved
     * past it. The workflow never observed it, so it is not an outcome: it
     * never resolves a step, a selection member or a group failure, and the
     * activity stays open for replay.
     *
     * @param array<string, mixed> $payload
     */
    private static function settledAtRunClose(string $type, array $payload): bool
    {
        return $type === 'ActivityCancelled'
            && ($payload['cancellation_reason'] ?? null) === self::RUN_CLOSED_CANCELLATION_REASON;
    }

    /** @param array<string, mixed> $payload */
    private function sequence(array $payload): ?int
    {
        $value = $payload['sequence'] ?? $payload['workflow_sequence'] ?? null;

        return is_numeric($value) ? (int) $value : null;
    }

    /** @param array<string, mixed> $payload */
    private function memoSequence(array $payload): int
    {
        $sequence = $payload['sequence'] ?? $payload['workflow_sequence'] ?? null;
        if ($sequence === null) {
            throw new NonDeterministicWorkflow(
                'MemoUpserted history is missing its replay sequence.',
                null,
                'positive integer sequence',
                'missing sequence',
                'memo_sequence_missing',
            );
        }
        if (!is_int($sequence) || $sequence <= 0) {
            throw new NonDeterministicWorkflow(
                'MemoUpserted history replay sequence must be a positive integer.',
                is_int($sequence) ? $sequence : null,
                'positive integer sequence',
                is_scalar($sequence) ? (string) $sequence : get_debug_type($sequence),
                'memo_sequence_invalid',
            );
        }

        return $sequence;
    }

    /**
     * The sequences a cancellation delivery reserves: its interrupted call's
     * sequence through sequence + sequence_span - 1, inclusive, as Core counts
     * them. A span that is present must be a positive integer.
     *
     * @param array<string, mixed> $payload
     * @return array{int, int}
     */
    private function deliveryRange(string $type, array $payload): array
    {
        $sequence = $payload['sequence'] ?? null;
        $span = $payload['sequence_span'] ?? 1;
        if (!is_int($sequence) || $sequence <= 0 || !is_int($span) || $span <= 0 || $sequence > PHP_INT_MAX - $span) {
            throw new NonDeterministicWorkflow(
                "{$type} history must name a positive workflow sequence and span.",
                is_int($sequence) ? $sequence : null,
                'positive integer sequence and sequence_span',
                'invalid delivery position',
                'durable_command_sequence_invalid',
            );
        }

        return [$sequence, $sequence + $span - 1];
    }

    private function refuseUpsertCollision(int $sequence, string $type, string $existing, string $incoming): never
    {
        throw new NonDeterministicWorkflow(
            "Workflow sequence {$sequence} records {$type} after a {$existing} command.",
            $sequence,
            'one durable command per workflow sequence',
            "{$existing} and {$incoming}",
            'durable_command_sequence_collision',
        );
    }

    /**
     * The command kind that owns a durable history row, or null for a row that
     * only points at a step. A wait's internal timeout timer belongs to that
     * wait, not to a workflow timer.
     *
     * @param array<string, mixed> $payload
     */
    private function durableCommandKind(string $type, array $payload): ?string
    {
        $kind = self::DURABLE_COMMAND_KINDS[$type] ?? null;
        if ($kind !== 'timer') {
            return $kind;
        }
        $timerKind = $payload['timer_kind'] ?? null;
        if ($timerKind === 'condition_timeout' || $this->stringValue($payload['condition_wait_id'] ?? null) !== null) {
            return 'condition';
        }
        if ($timerKind === 'signal_timeout' || $this->stringValue($payload['signal_wait_id'] ?? null) !== null) {
            return 'signal';
        }

        return 'timer';
    }

    /**
     * A recorded search-attribute upsert must name its own workflow step;
     * replay never synthesizes one. The reasons match sdk-rust.
     *
     * @param array<string, mixed> $payload
     */
    private function searchAttributeSequence(array $payload): int
    {
        if (!array_key_exists('sequence', $payload) || $payload['sequence'] === null) {
            throw new NonDeterministicWorkflow(
                'SearchAttributesUpserted history has no workflow sequence.',
                null,
                'positive integer sequence',
                'missing sequence',
                'durable_command_sequence_missing',
            );
        }
        $sequence = $payload['sequence'];
        if (!is_int($sequence) || $sequence <= 0) {
            throw new NonDeterministicWorkflow(
                'SearchAttributesUpserted history uses an invalid workflow sequence.',
                is_int($sequence) ? $sequence : null,
                'positive integer sequence',
                is_scalar($sequence) ? (string) $sequence : get_debug_type($sequence),
                'durable_command_sequence_invalid',
            );
        }

        return $sequence;
    }

    /** @param array<string, mixed> $payload */
    private function versionMarkerSequence(array $payload): int
    {
        $sequence = $payload['sequence'] ?? null;
        if (!is_int($sequence) || $sequence <= 0) {
            throw new NonDeterministicWorkflow(
                'Version-marker history is missing a positive integer workflow sequence.',
                is_int($sequence) ? $sequence : null,
                'positive integer sequence',
                is_scalar($sequence) ? (string) $sequence : get_debug_type($sequence),
                'version_marker_sequence_invalid',
            );
        }

        return $sequence;
    }

    /**
     * @param array<string, mixed> $payload
     * @return array{string, int}
     */
    private function versionMarker(array $payload, int $sequence): array
    {
        $changeId = $payload['change_id'] ?? null;
        if (!is_string($changeId) || trim($changeId) === '') {
            throw new NonDeterministicWorkflow(
                "Version-marker history at workflow sequence {$sequence} is missing its stable change ID.",
                $sequence,
                'non-empty change_id',
                is_scalar($changeId) ? (string) $changeId : get_debug_type($changeId),
                'version_marker_field_missing',
            );
        }

        $version = $this->versionMarkerInteger($payload, 'version', $sequence);
        $minSupported = $this->versionMarkerInteger($payload, 'min_supported', $sequence);
        $maxSupported = $this->versionMarkerInteger($payload, 'max_supported', $sequence);
        if ($minSupported > $maxSupported || $version < $minSupported || $version > $maxSupported) {
            throw new NonDeterministicWorkflow(
                "Version marker {$changeId} at workflow sequence {$sequence} contains an incompatible recorded range.",
                $sequence,
                'min_supported <= version <= max_supported',
                "{$minSupported} <= {$version} <= {$maxSupported}",
                'version_marker_history_range_invalid',
            );
        }

        return [$changeId, $version];
    }

    /** @param array<string, mixed> $payload */
    private function versionMarkerInteger(array $payload, string $field, int $sequence): int
    {
        $value = $payload[$field] ?? null;
        if (!is_int($value) || $value < self::MIN_VERSION || $value > self::MAX_VERSION) {
            throw new NonDeterministicWorkflow(
                "Version-marker history at workflow sequence {$sequence} has a missing or invalid {$field} field.",
                $sequence,
                "32-bit integer {$field}",
                is_scalar($value) ? (string) $value : get_debug_type($value),
                'version_marker_field_missing',
            );
        }

        return $value;
    }

    /** @param array<string, mixed> $payload */
    private function historyEventShape(string $type, array $payload): ?string
    {
        if (in_array($type, ['ServiceCallStarted', 'ServiceCallCompleted', 'ServiceCallFailed', 'ServiceCallCancelled'], true)) {
            return 'service_operation';
        }
        if (str_starts_with($type, 'Activity')) {
            return 'activity';
        }
        if (in_array($type, ['TimerScheduled', 'TimerFired'], true)) {
            return in_array($payload['timer_kind'] ?? null, ['condition_timeout', 'signal_timeout'], true)
                ? null
                : 'timer';
        }
        if ($type === 'ChildWorkflowScheduled' || str_starts_with($type, 'ChildRun')) {
            return 'child_workflow';
        }

        return match ($type) {
            'CancellationScopeOpened' => 'cancellation_scope',
            'ScopeCancellationRequested' => 'scope_cancellation',
            'SideEffectRecorded' => 'side_effect',
            'ExternalSignalRequested', 'ExternalSignalDelivered', 'ExternalSignalFailed' => 'external_signal',
            'VersionMarkerRecorded' => 'version_marker',
            'MemoUpserted' => 'memo',
            'SearchAttributesUpserted' => 'search_attributes',
            'ConditionWaitOpened', 'ConditionWaitSatisfied', 'ConditionWaitTimedOut' => 'condition_wait',
            default => null,
        };
    }

    /**
     * @param array{version: int, sequence: ?int} $decision
     */
    private function assertVersionDecisionCompatible(
        string $changeId,
        array $decision,
        WorkflowCommand $command,
    ): void {
        $this->assertVersionSupported(
            $changeId,
            $decision['version'],
            (int) $command->attributes['min_supported'],
            (int) $command->attributes['max_supported'],
            $decision['sequence'],
        );
    }

    private function assertVersionSupported(
        string $changeId,
        int $version,
        int $minSupported,
        int $maxSupported,
        ?int $sequence,
    ): void {
        if ($version >= $minSupported && $version <= $maxSupported) {
            return;
        }

        throw new NonDeterministicWorkflow(
            "Recorded version {$version} for change ID {$changeId} is outside the supported range {$minSupported}..{$maxSupported}.",
            $sequence,
            "{$minSupported}..{$maxSupported}",
            (string) $version,
            'version_marker_incompatible_range',
        );
    }

    /**
     * @param array<string, mixed> $payload
     * @param array<string, string> $conditionStepsByWaitId
     */
    private function conditionStepKey(array $payload, array $conditionStepsByWaitId): ?string
    {
        $waitId = $this->stringValue($payload['condition_wait_id'] ?? null);
        if ($waitId !== null && isset($conditionStepsByWaitId[$waitId])) {
            return $conditionStepsByWaitId[$waitId];
        }

        $sequence = $this->sequence($payload);

        return $sequence === null ? null : (string) $sequence;
    }

    /**
     * @param array{
     *     sequence: int,
     *     shape: string,
     *     detail: ?string,
     *     resolved: bool,
     *     value: mixed,
     *     failure: ?Throwable,
     *     condition_key: ?string,
     *     condition_definition_fingerprint: ?string,
     *     timeout_seconds: ?int
     * } $step
     */
    private function assertConditionWaitCompatible(array $step, WorkflowCommand $command): void
    {
        $currentKey = $this->stringValue($command->attributes['condition_key'] ?? null);
        $currentFingerprint = $this->stringValue(
            $command->attributes['condition_definition_fingerprint'] ?? null,
        );

        if ($step['condition_key'] !== $currentKey) {
            throw new NonDeterministicWorkflow(
                sprintf(
                    'Condition wait key changed from %s to %s during replay.',
                    $step['condition_key'] ?? '<none>',
                    $currentKey ?? '<none>',
                ),
                $step['sequence'],
                $step['condition_key'],
                $currentKey,
            );
        }
        if ($step['condition_definition_fingerprint'] !== null
            && !$command->conditionDefinitionMatches($step['condition_definition_fingerprint'])) {
            throw new NonDeterministicWorkflow(
                'Condition wait predicate fingerprint changed during replay.',
                $step['sequence'],
                $step['condition_definition_fingerprint'],
                $currentFingerprint,
            );
        }
    }

    private function conditionDetail(?string $conditionKey, ?string $definitionFingerprint): string
    {
        return sprintf(
            'key=%s;predicate=%s',
            $conditionKey ?? '<none>',
            $definitionFingerprint ?? '<none>',
        );
    }

    private function stringValue(mixed $value): ?string
    {
        return is_string($value) && $value !== '' ? $value : null;
    }

    private function intValue(mixed $value): ?int
    {
        return is_int($value) ? $value : (is_numeric($value) ? (int) $value : null);
    }

    /** @return array{type: string, result: array{codec: string, blob: string}} */
    private function completeCommand(mixed $result): array
    {
        return ['type' => 'complete_workflow', 'result' => $this->codec->envelope($result)];
    }
}
