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
use DurableWorkflow\Exception\StepNeverStarted;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowFiberDiscarded;
use DurableWorkflow\Model\ExternalSignalOutcome;
use DurableWorkflow\Model\ExternalSignalResult;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Transport\RuntimePayloads;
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

    /** The occurrence-deadline opt-in on an anchored condition-wait open (#269). */
    public const CONDITION_DEADLINE_POLICY = 'occurrence';

    /** Whether this task's Server advertises condition_wait_occurrence_deadline. */
    private bool $conditionOccurrenceDeadline = false;

    private ?LoggerInterface $workflowLogger = null;

    private ?string $workflowLogNamespace = null;

    /** @var list<array{level: mixed, message: string, context: array<array-key, mixed>, progress: string}> */
    private array $workflowLogRecords = [];

    /** @var list<string> */
    private array $stepsNotStarted = [];

    /** @var (Closure(): string)|null the current replay's durable progress */
    private ?Closure $durableProgress = null;

    private mixed $lastSuspended = null;

    private ?WorkflowPatchReplay $patchReplay = null;

    private ?ArgumentCheck $argumentCheck = null;

    /** @var list<array<string, mixed>> the history that $argumentCheck reads */
    private array $argumentHistory = [];

    /** @var Fiber<mixed, mixed, mixed, mixed>|null */
    private ?Fiber $lastExecution = null;

    /** @var ?\WeakReference<WorkflowContext> weak, so that a finished run doesn't stay in memory (sdk-php#795) */
    private ?\WeakReference $replayedContext = null;

    public function __construct(
        private readonly PayloadCodec $codec,
        private readonly ?PayloadProtection $payloadProtection = null,
        private readonly string $namespace = 'default',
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
     * steps. Applied-signal markers are not authored steps, and a selection
     * cancellation is replayed from its SelectionOperationCancelled marker
     * without consuming a step, so neither counts as durable progress.
     */
    private static function authoredCommandCount(mixed $commands): int
    {
        if (!is_array($commands)) {
            return 0;
        }

        return count(array_filter(
            $commands,
            static fn (mixed $command): bool => !is_array($command)
                || (($command['change_id'] ?? null) !== AppliedSignals::CHANGE_ID
                    && ($command['type'] ?? null) !== 'cancel_selection_operation'),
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

    /**
     * @internal The Worker sets this from the Server's advertised
     * condition_wait_occurrence_deadline capability on every workflow poll. It
     * decides whether a new chain's first open opts in. A recorded anchored
     * chain keeps its first open's policy on every reopen, and reopens only
     * while the capability is advertised; otherwise the claim is aborted
     * before the reopen is sent (#269).
     */
    public function useConditionOccurrenceDeadline(bool $supported): void
    {
        $this->conditionOccurrenceDeadline = $supported;
    }

    /**
     * Names the Server that refuses new condition waits inside groups (sdk-php#278), or returns
     * null when they're allowed. Asked only when such a wait is about to be sent.
     *
     * @var (Closure(): ?string)|null
     */
    private ?Closure $groupedConditionWaitRefusal = null;
    /** @var list<string> */
    private array $parallelGroupPolicies = [];

    /**
     * @internal
     * @param (Closure(): ?string)|null $refusal
     */
    public function refuseNewGroupedConditionWaits(?Closure $refusal): void
    {
        $this->groupedConditionWaitRefusal = $refusal;
    }

    /** @internal
     *  @param list<string> $policies Policies acknowledged by the Server for this worker incarnation.
     */
    public function useParallelGroupPolicies(array $policies): void
    {
        $this->parallelGroupPolicies = ParallelGroupPolicies::canonical($policies);
    }

    private ?BusinessReplayClock $lastBusinessReplayClock = null;

    /** The physical wait this replay confirmed satisfied in the task that first ran past it (.github#525). */
    private ?string $conditionClockConfirmation = null;

    /** How many commands of this pass open a condition again that lost its race. */
    private int $lostConditionReopens = 0;

    /**
     * Send the applied-only signal marker once, the first time that view
     * changed a live decision of this task (sdk-php#434).
     *
     * @param list<array<string, mixed>> $commands
     * @phpstan-impure
     */
    private function recordAppliedSignalMarker(
        AppliedSignals $appliedSignals,
        array &$commands,
        int &$nextSequence,
        string $taskQueue,
        ?WorkflowContext $context,
    ): ?ReplayResult {
        if (!$appliedSignals->takeMarker()) {
            return null;
        }
        $failure = $this->appendWorkflowCommand($commands,
            WorkflowCommand::versionMarker(AppliedSignals::CHANGE_ID, -1, 1, 'patched'), $taskQueue, $context);
        ++$nextSequence;

        return $failure;
    }

    /** @internal The marked wait the most recent replay pass confirmed, even when the pass stopped early. */
    public function conditionClockConfirmation(): ?string
    {
        return $this->conditionClockConfirmation;
    }

    /**
     * @internal Whether an SDK behaviour flag applies to the logical turn the
     * current replay is executing. Turns before and at the activating turn
     * replay without it.
     */
    public function sdkBehaviorFlag(string $id): bool
    {
        return $this->patchReplay?->behaviorFlag($id) ?? false;
    }

    /** @internal Whether the most recent replay asked for business time it could not have. */
    public function lastReplayReadUnavailableTime(): bool
    {
        return ($this->lastBusinessReplayClock?->unavailableReads() ?? 0) > 0;
    }

    /**
     * Replay an intact, complete revision-1 portable history envelope offline.
     *
     * It fails with a NonDeterministicWorkflow if the workflow takes other steps than the recorded
     * ones, or if an activity or a signal to another workflow gets other arguments.
     *
     * @param callable(WorkflowContext, mixed ...$input): mixed $handler
     * @param list<string>|null $stagedPatchIds Patch IDs supported by the replaying workflow.
     * @param list<string> $acceptChangedArguments Activity types and signal names whose arguments
     *     you changed on purpose.
     */
    public function replayPortableHistory(
        callable $handler,
        string $json,
        string $taskQueue,
        ?string $signingKey = null,
        ?array $stagedPatchIds = null,
        array $acceptChangedArguments = [],
    ): ReplayResult {
        $history = PortableReplayHistory::read($json, $this->codec, $signingKey);

        return $this->replay($handler, $history['events'], $history['input'], $history['queue'] ?? $taskQueue,
            $history['task'], stagedPatchIds: $stagedPatchIds, acceptChangedArguments: $acceptChangedArguments);
    }

    /**
     * @param callable(WorkflowContext, mixed ...$input): mixed $handler
     * @param list<array<string, mixed>> $history
     * @param list<mixed> $input
     * @param array<string, mixed> $task
     * @param list<string> $localActivityCancellationPolicies
     * @param list<string>|null $stagedPatchIds Patch IDs from an acknowledged worker registration.
     * @param ?DateTimeImmutable $now The time that decides whether a request held in a shield can still be delivered.
     * @param list<string> $acceptChangedArguments Activity types and signal names whose arguments you changed
     *     on purpose. Without it, a replay fails if an activity or a signal to another workflow gets other
     *     arguments than the recorded ones.
     * @param ?ArgumentCheck $argumentCheck What a running worker does instead of failing.
     */
    public function replay(
        callable $handler,
        array $history,
        array $input,
        string $taskQueue,
        array $task = [],
        ?callable $localActivityExecutor = null,
        bool $prepareLocalActivities = false,
        bool $prepareLocalActivityGroups = false,
        array $localActivityCancellationPolicies = [],
        bool $allowCancellationScopeAuthoring = false,
        bool $replayCommittedCancellationScopes = false,
        bool $prepareCancellationScopeDelivery = false,
        bool $allowScopedPreparedLocalActivities = false,
        bool $allowContinueAsNewTargetBuild = false,
        ?array $stagedPatchIds = null,
        bool $allowNewSideEffects = true,
        ?CancellationScopeCapability $cancellationScopes = null,
        ?DateTimeImmutable $now = null,
        array $acceptChangedArguments = [],
        ?ArgumentCheck $argumentCheck = null,
    ): ReplayResult {
        if ($prepareLocalActivityGroups && !$prepareLocalActivities) {
            throw new LogicException('Prepared local groups require prepared local activity admission.');
        }
        if ($localActivityCancellationPolicies !== [] && !$prepareLocalActivities) {
            throw new LogicException('Local cancellation policies require prepared local activity admission.');
        }
        if ($replayCommittedCancellationScopes && !$allowCancellationScopeAuthoring) {
            throw new LogicException('Committed scope replay requires candidate scope authoring.');
        }
        if ($prepareCancellationScopeDelivery && !$replayCommittedCancellationScopes) {
            throw new LogicException('Pending scope selection requires canonical committed scope replay.');
        }
        if ($allowScopedPreparedLocalActivities && (!$prepareLocalActivities || !$prepareCancellationScopeDelivery)) {
            throw new LogicException('Scoped local callbacks require prepared admission and canonical scope delivery.');
        }
        $this->stepsNotStarted = [];
        $this->workflowLogRecords = [];
        $this->durableProgress = null;
        $this->lastSuspended = null;
        $this->lastExecution = null;
        $this->conditionClockConfirmation = null;
        $this->lostConditionReopens = 0;
        $this->argumentCheck = $argumentCheck ?? ArgumentCheck::test($acceptChangedArguments);
        $this->argumentHistory = $history;
        if ($argumentCheck === null) {
            // A replay test has no worker. It reads recorded local activities, and runs none.
            $localActivityExecutor ??= static fn (string $activityType): mixed => throw new WorkflowClaimAborted(
                "The history has no result for local activity \"{$activityType}\", and a replay runs no activities.",
            );
        }
        $patchReplay = $this->patchReplay = WorkflowPatchReplay::read($history, $task);
        $input = WorkflowEntryArguments::validate($handler, $input, (string) ($task['workflow_type'] ?? ''));
        $this->validateParallelPolicyHistory($history);
        $hasScopes = $this->assertCancellationScopeReplaySupported($history, $allowCancellationScopeAuthoring, $task,
            $replayCommittedCancellationScopes, $cancellationScopes !== null);
        $scopes = new CancellationScopeHistory($hasScopes ? $history : [], (string) ($task['run_id'] ?? ''));
        // Unfrozen source profile, enabled only by the Worker's explicit scope opt-in.
        $scopeDeliveries = [];
        $committedScopes = null;
        if ($replayCommittedCancellationScopes) {
            $committedScopes = new CommittedCancellationScopeHistory($history, (string) ($task['run_id'] ?? ''),
                (string) ($task['workflow_id'] ?? ''), $scopes, requireCommittedDelivery: !$prepareCancellationScopeDelivery,
                inspectOperationProjections: true, allowPreparedLocalBoundary: $allowScopedPreparedLocalActivities);
            $deliveredScopeIds = [];
            foreach ($committedScopes->deliveries as $scopeSequence => $delivery) {
                $states = $committedScopes->scopeStatesForDelivery($delivery);
                if (array_intersect_key($deliveredScopeIds, $states) !== []) {
                    throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: this PHP worker has not qualified overlapping subtree deliveries.');
                }
                $deliveredScopeIds += $states;
                $scopeDeliveries[$scopeSequence] = [...$delivery, 'states' => $states];
            }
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
        $strictSequences = $cancellation->request !== null || $scopes->openings !== [];
        // sdk-php#434: the applied-only signal marker is transparent to the
        // authored command sequence; only its position selects the view.
        // A wait its scope's fence cancelled raises the scope's cancellation wherever it is awaited.
        $scopedWaitClock = static function () use (&$context): DateTimeImmutable {
            /** @var WorkflowContext|null $workflow */
            $workflow = $context;
            if (!$workflow instanceof WorkflowContext) {
                throw new LogicException('Cancellation remaining() requires an active workflow.');
            }

            return ($workflow->scopedCancellationClock())();
        };
        $steps = $this->recordedSteps($history, $strictSequences, $scopes, $scopedWaitClock);
        // Update-authored scope requests are transparent to the body too (sdk-php#704).
        $unauthoredSequences = AppliedSignals::markerSequences($history) + self::updateScopeRequestSequences($history);
        $appliedSignals = AppliedSignals::fromHistory($history, $task);
        $orderedConditions = new ConditionInputOrder($history);
        $authorOrderedConditions = ($task[ConditionInputOrder::AUTHORING] ?? null) === true;
        $stepsBySequence = [];
        foreach ($steps as $step) {
            $stepsBySequence[$step['sequence']] = $step;
        }
        // A committed cancellation is durable authority even without an opened wait.
        /** @var list<CancellationDelivery|null> $cancellationBoundaries */
        $cancellationBoundaries = [
            $cancellation->delivery,
            ...array_column($scopeDeliveries, 'boundary'),
            ...array_column($committedScopes->preparations ?? [], 'boundary'),
        ];
        $cancelledConditionSequences = [];
        foreach ($cancellationBoundaries as $conditionCancellation) {
            if ($conditionCancellation?->callKind === 'condition') {
                $cancelledConditionSequences[$conditionCancellation->sequence] = true;
            }
        }
        $authoredScopeRequests = self::authoredScopeRequests($history);
        $selectionResolutionOrders = [];
        $selectionResolutions = $this->selectionResolutions($history, $selectionResolutionOrders);
        $selectionCancellationOrders = [];
        $selectionCancellations = $this->selectionCancellations($history, $selectionCancellationOrders);
        $selectionOperationIdentities = $this->selectionOperationIdentities($history);
        [$completedHistory, $recordedContinueAsNew, $hasBuildTransition] = $this->terminalHistory($history);
        $allowContinueAsNewTargetBuild = $allowContinueAsNewTargetBuild || $recordedContinueAsNew !== null;
        $allowScopeAuthoring = $allowCancellationScopeAuthoring
            && ($cancellation->request === null || $replayCommittedCancellationScopes);
        $context = null;
        $businessReplayClock = new BusinessReplayClock($history, (string) ($task['workflow_id'] ?? ''), (string) ($task['run_id'] ?? ''),
            WorkerReplayClock::fromTask($task['replay_clock'] ?? null, (string) ($task['run_id'] ?? '')));
        $this->lastBusinessReplayClock = $businessReplayClock;
        // Recorded steps remain while the code being run already ran before (#227).
        $replaying = static function () use (&$stepCursor, &$steps, &$consumedConditionTail, $completedHistory, $patchReplay): bool {
            return $completedHistory || $patchReplay?->committed() === true || $stepCursor < count($steps)
                // A legacy condition tail is held outside $steps while the code between its waits runs.
                || $consumedConditionTail !== null; // @phpstan-ignore notIdentical.alwaysFalse (assigned by reference after this closure)
        };
        // Durable progress: recorded steps consumed and new commands appended,
        // leaving out the applied-signal markers, which are not authored steps.
        $this->durableProgress = static function () use (&$stepCursor, &$commands): string {
            $authored = self::authoredCommandCount($commands);

            return ((int) $stepCursor).':'.$authored;
        };
        $execution = new Fiber(ExecutionTelemetry::bind(function () use ($handler, $history, $input, $task, $businessReplayClock, $appliedSignals, $cancellation, $scopes, $localActivityExecutor, $prepareLocalActivities, $prepareLocalActivityGroups, $localActivityCancellationPolicies, $allowScopeAuthoring, $allowScopedPreparedLocalActivities, $allowContinueAsNewTargetBuild, $replaying, $cancellationScopes, $allowNewSideEffects, &$context): mixed {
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
                $prepareLocalActivities,
                $prepareLocalActivityGroups,
                $localActivityCancellationPolicies,
                $allowScopeAuthoring,
                $scopes->openings !== [],
                $allowScopedPreparedLocalActivities,
                $businessReplayClock,
                $appliedSignals,
                $allowContinueAsNewTargetBuild,
                $this->payloadProtection,
                $this->namespace,
                $allowScopeAuthoring ? $cancellationScopes : null,
                HistoryBudget::fromTask($task, $history),
            );

            $this->replayedContext = \WeakReference::create($context);
            $context->bindReplayObservation($replaying, $this->collectWorkflowLog(...), [
                'namespace' => $this->workflowLogNamespace,
                'workflow_type' => isset($task['workflow_type']) ? (string) $task['workflow_type'] : null,
            ]);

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
        $nextSequence = 1;
        $unauthoredSequences += self::groupedReopenSequences($steps);
        $appliedSignals->bind(static function () use (&$nextSequence, &$stepCursor, &$steps, $completedHistory): array {
            return [$nextSequence, $stepCursor >= count($steps) && !$completedHistory];
        });
        /** @var array<string, array{version: int, sequence: ?int}> $versionDecisions */
        $versionDecisions = [];
        $this->lastExecution = $execution;
        try {
            $suspended = $this->lastSuspended = WorkflowFiberSuspension::command($businessReplayClock->invoke($execution->start(...)));
        } catch (Throwable $failure) {
            throw self::historyPayloadFault($context) ?? $this->forgottenStepBehind($failure, $execution, $context, $history) ?? $failure;
        }
        $cancellationConsumed = false;
        $consumedScopeDeliveries = [];
        $consumedConditionTail = null;
        /** @var ?array{step: array<string, mixed>, command: WorkflowCommand} $passedCondition */
        $passedCondition = null;

        try {
            while (!$execution->isTerminated()) {
                if ($suspended instanceof LeftToTheTask) {
                    return $this->result([], $context);
                }
                while (isset($unauthoredSequences[$nextSequence])) {
                    ++$nextSequence;
                }
                if (($encodingFailure = $this->recordAppliedSignalMarker($appliedSignals, $commands, $nextSequence, $taskQueue, $context)) !== null) {
                    return $encodingFailure;
                }
                if ($consumedConditionTail !== null) {
                    $remaining = $this->restoreConsumedConditionTail($suspended, $consumedConditionTail);
                    if ($remaining !== []) {
                        array_splice($steps, $stepCursor, 0, $remaining);
                    }
                    $consumedConditionTail = null;
                }
                $recordedStep = $steps[$stepCursor] ?? null;
                if ($suspended instanceof RefusedStep) {
                    if ($suspended->unlessRecorded === '' || ($recordedStep['shape'] ?? null) !== 'activity' || $recordedStep['sequence'] !== $nextSequence
                        || $recordedStep['detail'] !== 'local:'.$suspended->unlessRecorded) {
                        throw $suspended->refusal;
                    }
                    // This local activity ran before the workflow opened a scope. No step lies in between, so the clock stays.
                    $suspended = $this->lastSuspended = WorkflowFiberSuspension::command($businessReplayClock->invoke(static fn (): mixed => $execution->resume()));
                    continue;
                }
                if ($passedCondition !== null && $passedCondition['step']['sequence'] !== ($recordedStep['sequence'] ?? null)) {
                    $passedCondition = null;
                }
                // A cancelled condition boundary belongs to this call unless the wait recorded there is a later call's.
                $conditionResult = $suspended instanceof WorkflowCommand
                    && (!isset($cancelledConditionSequences[$nextSequence])
                        || ($recordedStep !== null && $recordedStep['sequence'] === $nextSequence
                            && $recordedStep['shape'] === 'condition_wait' && !$this->recordsConditionCall($recordedStep, $suspended)))
                    ? $this->unrecordedConditionResult($suspended, $recordedStep) : null;
                if (($encodingFailure = $this->recordAppliedSignalMarker($appliedSignals, $commands, $nextSequence, $taskQueue, $context)) !== null) {
                    return $encodingFailure;
                }
                if ($suspended instanceof DurableOperationHandle
                    && $this->selectionCancellationForHandle($suspended, $selectionCancellations) === null) {
                    $delivery = $cancellationConsumed ? null : $cancellation->delivery;
                    $delivery = $delivery?->sequence === $nextSequence ? $delivery : ($scopeDeliveries[$nextSequence]['boundary'] ?? null);
                    $held = $this->awaitedConditionHeld($suspended, $stepsBySequence[$suspended->baseSequence] ?? null,
                        $steps[$stepCursor] ?? null, isset($consumedScopeDeliveries[$nextSequence]) ? null : $delivery, $history, $appliedSignals);
                    if (($encodingFailure = $this->recordAppliedSignalMarker($appliedSignals, $commands, $nextSequence, $taskQueue, $context)) !== null) {
                        return $encodingFailure;
                    }
                    if ($held) {
                        $this->assertDurableHandleExecutionIdentity($suspended, $context);
                        $suspended = $this->resumeUnrecorded($execution, $businessReplayClock, true);
                        continue;
                    }
                }
                if ($suspended instanceof ParallelWorkflowCommand) {
                    // A cancellation due here is delivered to the complete group, as its span records.
                    $cancelled = ($recordedStep['sequence'] ?? null) !== $nextSequence
                        && ((!$cancellationConsumed && $cancellation->request !== null && !$context->isCancellationShielded())
                            || (isset($scopeDeliveries[$nextSequence]) && !isset($consumedScopeDeliveries[$nextSequence]))
                            || $this->pendingScopeRequest($context, $committedScopes, $scopes, $steps, $stepCursor, $nextSequence, $now) !== null);
                    $decided = $cancelled || $suspended->mode !== 'select' ? null
                        : $this->decidedMember($suspended, $steps, $stepCursor, $nextSequence, $strictSequences);
                    $group = $cancelled || $suspended->mode !== 'all' ? $suspended
                        : $this->withoutUnrecordedConditions($suspended, $steps, $stepCursor, $nextSequence, $strictSequences);
                    if (($encodingFailure = $this->recordAppliedSignalMarker($appliedSignals, $commands, $nextSequence, $taskQueue, $context)) !== null) {
                        return $encodingFailure;
                    }
                    if ($decided !== null) {
                        $passedCondition ??= $this->passedCondition($recordedStep, $decided['command']);
                        $suspended = $this->resumeUnrecorded($execution, $businessReplayClock,
                            $suspended->decidedResult($decided['index'], $decided['value'], $context));
                        continue;
                    }
                    if (!$cancelled && $suspended->mode === 'select' && $recordedStep === null && !$completedHistory
                        && $appliedSignals->onceApplied(fn (): bool => $this->decidedMember($suspended, $steps, $stepCursor, $nextSequence, $strictSequences) !== null)) {
                        // A signal that is received but not applied yet decides this race. The Server delivers it in the next
                        // workflow task, so this one ends here and starts no member.
                        return $this->result($commands, $context);
                    }
                    if ($group->operations === []) {
                        $passedCondition ??= $this->passedCondition($recordedStep, $suspended->leafDescriptors($nextSequence)[0]['operation']->command);
                        $suspended = $this->resumeUnrecorded($execution, $businessReplayClock, $group->failurePolicy === ParallelGroupPolicies::SETTLE
                            ? $group->settledResults([], []) : $group->nestedResults([]));
                        continue;
                    }
                    $suspended = $group;
                }
                if ($conditionResult !== null) {
                    $passedCondition ??= $this->passedCondition($recordedStep, $suspended);
                    $suspended = $this->resumeCondition($execution, $businessReplayClock, $conditionResult);
                    continue;
                }
                if (!$cancellationConsumed && $cancellation->delivery?->sequence === $nextSequence
                    && !$this->isRootCancellationBoundary($suspended, $cancellation->delivery, $stepsBySequence, $context)) {
                    throw new NonDeterministicWorkflow('Committed root cancellation cannot replace a scoped operation.', $nextSequence,
                        reason: 'cooperative_cancellation_boundary_mismatch');
                }
                foreach ($scopeDeliveries as $scopeSequence => $scopeDelivery) {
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
                    $boundary = $this->cancellationBoundary($suspended, $nextSequence, $stepsBySequence, $delivery->requestId, $delivery);
                    $activeScope = $context->currentCancellationScopeId();
                    if ($boundary != $delivery || !isset($scopeDelivery['states'][$activeScope])
                        || $context->isShieldedFrom($scopeDelivery['states'][$activeScope]['context']->rootScopeId)) {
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
                    ), $scopeDelivery['states']));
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
                if ($prepareCancellationScopeDelivery) {
                    $pending = $this->pendingScopeRequest($context, $committedScopes, $scopes, $steps, $stepCursor,
                        $nextSequence + ($suspended instanceof ParallelWorkflowCommand ? count($suspended->leafDescriptors($nextSequence)) : ($suspended instanceof WorkflowCommand ? 1 : 0)), $now);
                    // A request this workflow authored is delivered only at an await after its own
                    // sequence: the calls before it had already run when it was requested.
                    if ($pending !== null && ($authoredScopeRequests[$pending['context']->requestId] ?? 0) >= $nextSequence) {
                        $pending = null;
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
                            && !$this->handleBelongsToScope($suspended, $context->currentCancellationScopeId())) {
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
                            $qualified = in_array($boundary->callKind, ['activity', 'timer', 'condition', 'child', 'parallel'], true)
                                || ($boundary->callKind === 'local_activity' && $allowScopedPreparedLocalActivities)
                                || ($boundary->callKind === 'selection_handle' && $cancellationScopes !== null);
                            if (!$qualified || ($cancellationScopes !== null && !$cancellationScopes->deliversAt($boundary->callKind))) {
                                throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: this pending operation kind is not qualified by this PHP worker.');
                            }
                            $this->assertCancellationCallMatches($suspended, $boundary, $stepsBySequence, $context);
                            if ($suspended instanceof ParallelWorkflowCommand) {
                                $this->assertPendingScopeGroup($suspended, $boundary, $stepsBySequence, $context->currentCancellationScopeId());
                            }
                            if ($preparation !== null && !isset($committedScopes->scopeStatesForDelivery($preparation)[$context->currentCancellationScopeId()])) {
                                throw new NonDeterministicWorkflow('Pending scope call is absent from its original frozen subtree.', $nextSequence,
                                    reason: 'cancellation_scope_boundary_mismatch');
                            }

                            return new ReplayResult($commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                                cancellationScopeDelivery: new CancellationScopeDeliveryIntent($request, $boundary,
                                    $preparation['event']['id'] ?? null,
                                    $preparation === null ? null : new DateTimeImmutable($preparation['event']['payload']['authority_deadline_at'])),
                                conditionWaitResolutionClockWaitId: $this->conditionClockConfirmation);
                        }
                    }
                }
                if ($cancellation->request !== null && !$cancellationConsumed) {
                    $boundary = $this->cancellationBoundary($suspended, $nextSequence, $stepsBySequence, $cancellation->request->requestId, $cancellation->delivery);
                    $delivery = $cancellation->delivery;
                    if ($delivery !== null && $delivery->sequence < $nextSequence) {
                        throw new NonDeterministicWorkflow(
                            'Workflow passed its committed cancellation boundary.', $delivery->sequence,
                            reason: 'cooperative_cancellation_boundary_mismatch',
                        );
                    }
                    if ($delivery !== null && $delivery->sequence === $nextSequence) {
                        if ($boundary != $delivery || $context->isCancellationShielded()
                            || !$this->isRootCancellationBoundary($suspended, $delivery, $stepsBySequence, $context)) {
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
                    if ($delivery === null && $boundary?->callKind === 'local_activity' && !$prepareLocalActivities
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
                        if ($this->isRootCancellationBoundary($suspended, $boundary, $stepsBySequence, $context)) {
                            $this->assertCancellationCallMatches($suspended, $boundary, $stepsBySequence, $context);

                            return new ReplayResult(
                                $commands, $context->messageStreamCursorAcknowledgements(), $context->messageStreamPendingWaits(),
                                cancellationDelivery: $boundary,
                                conditionWaitResolutionClockWaitId: $this->conditionClockConfirmation,
                            );
                        }
                        if ($context->currentCancellationScopeId() === 'root') {
                            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: root delivery cannot replace deferred scoped group or selection members.');
                        }
                    }
                }
                if ($suspended instanceof ParallelWorkflowCommand) {
                    $policy = $suspended->failurePolicy;
                    $settle = $policy === ParallelGroupPolicies::SETTLE;
                    if ($policy !== null && !in_array($policy, $this->parallelGroupPolicies, true)) {
                        throw new WorkflowClaimDeferred("parallel_group_policy_not_supported: {$policy} requires a qualified worker registration.");
                    }
                    $commandsBeforeGroup = count($commands);
                    $baseSequence = !$strictSequences && isset($steps[$stepCursor])
                        ? $steps[$stepCursor]['sequence']
                        // A lost condition that opens again in this task takes a sequence before the new group.
                        : $nextSequence + (isset($steps[$stepCursor]) ? 0 : $this->lostConditionReopens);
                    $descriptors = $suspended->leafDescriptors($baseSequence);
                    $preparedGroup = false;
                    if ($prepareLocalActivities) {
                        foreach ($descriptors as $descriptor) {
                            if ($descriptor['operation']->command->type === 'record_local_activity') {
                                if (!$prepareLocalActivityGroups || $suspended->mode !== 'all') {
                                    throw new WorkflowClaimAborted(
                                        'prepared_local_parallel_admission_unavailable: a complete all group requires the negotiated atomic admission capability.',
                                    );
                                }
                                $preparedGroup = true;
                            }
                        }
                    }
                    if ($preparedGroup && count($descriptors) > 100) {
                        throw new WorkflowClaimAborted('prepared_local_group_limit_exceeded: atomic admission supports at most 100 members.');
                    }
                    if ($preparedGroup) {
                        foreach ($descriptors as $descriptor) {
                            if (in_array($descriptor['operation']->command->type, ['open_condition_wait', 'open_signal_wait'], true)) {
                                throw new WorkflowClaimAborted('prepared_local_group_wait_admission_unavailable: this atomic group cannot include turn-closing waits.');
                            }
                        }
                    }
                    $preparedCalls = [];
                    $results = [];
                    $pending = false;
                    $matched = 0;
                    $failure = null;
                    $failures = [];
                    $resolvedOrders = [];
                    $clockMembers = [];
                    $missingMember = false;

                    foreach ($descriptors as $offset => $descriptor) {
                        $command = $descriptor['operation']->command;
                        $path = $descriptor['group_path'];
                        $step = $steps[$stepCursor + $offset] ?? null;
                        if ($step === null) {
                            $missingMember = true;
                            if ($this->groupedConditionWaitRefusal !== null
                                && in_array($command->type, ['open_condition_wait', 'open_signal_wait'], true)
                                && ($server = ($this->groupedConditionWaitRefusal)()) !== null) {
                                // Recorded groups still replay; only a new grouped wait is refused (server#1142).
                                throw new WorkflowClaimAborted(sprintf(
                                    'grouped_condition_wait_unsupported: condition waits inside all()/parallel() aren\'t supported; '
                                    .'await the condition outside the group (server#1142). Refused by Server %s.',
                                    $server,
                                ));
                            }
                            if ($preparedGroup) {
                                continue;
                            }
                            $metadata = $path[array_key_last($path)] ?? [];
                            $command = $command->withAttributes([
                                ...$metadata,
                                'parallel_group_path' => $path,
                            ]);
                            if ($command->type === 'open_condition_wait') {
                                $command = $this->anchorNewConditionChain($command,
                                    $authorOrderedConditions && $suspended->mode === 'select');
                            }
                            if (($encodingFailure = $this->appendWorkflowCommand(
                                $commands,
                                $command,
                                $taskQueue,
                                $context,
                            )) !== null) {
                                return $encodingFailure;
                            }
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
                            $command = $command->withRecordedConditionDefinition($step['condition_definition_fingerprint']);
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
                                if ($waitScope !== 'root' && $committedScopes?->pendingRequestForScope($waitScope, $scopes) !== null) {
                                    // A scoped wait stays open, neither decided nor reopened, for its scope's
                                    // pending delivery, which fences it.
                                    $pending = true;
                                    continue;
                                }
                                $waitId = $this->stringValue($step['condition_wait_id'] ?? null);
                                if ($waitId !== null && $orderedConditions->has($waitId)) {
                                    $groupId = $path[0]['parallel_group_id'] ?? '';
                                    if (!isset($selectionResolutions[$groupId])) {
                                        $decision = $orderedConditions->decide($waitId, $task, $context, $command, $groupId);
                                        if ($decision !== null) {
                                            $commands[] = $decision;
                                        }
                                    }
                                    $pending = true;
                                    continue;
                                }
                                if ($command->conditionSatisfied()) {
                                    $results[$offset] = true;
                                    continue;
                                }

                                if ($cancellation->request !== null && $this->conditionStaysOpen($step, $task)) {
                                    $pending = true;
                                    continue;
                                }

                                if (isset($selectionResolutions[$path[0]['parallel_group_id'] ?? ''])) {
                                    if ($this->lostConditionStaysOpen($step, $steps, $task)) {
                                        $pending = true;
                                        continue;
                                    }
                                    ++$this->lostConditionReopens;
                                }

                                $metadata = $path[array_key_last($path)] ?? [];
                                if (($step['deadline_policy'] ?? null) !== null) {
                                    // The Server keeps the first open's deadline. Without one, as in a group
                                    // that 3.69.0 opened, it accepts only the authored time.
                                    $command = $this->conditionReopen($command, $step, $history, $task);
                                }
                                $command = $command->withAttributes([
                                    ...$metadata,
                                    'parallel_group_path' => $path,
                                ]);
                                if (($encodingFailure = $this->appendWorkflowCommand(
                                    $commands,
                                    $command,
                                    $taskQueue,
                                    $context,
                                )) !== null) {
                                    return $encodingFailure;
                                }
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

                        $results[$offset] = $this->bindRecordedResult($command, $step);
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
                                $groupCommands[] = [...$call->descriptor($this->codec), 'type' => 'prepare_local_activity'];
                            } else {
                                $groupCommands[] = $command->toWire($this->codec, $taskQueue);
                            }
                        }
                        json_encode($groupCommands, JSON_THROW_ON_ERROR);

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
                            ksort($results);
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
                            $markerOrder = $selectionResolutionOrders[(string) $groupId];
                            $this->advanceCancellationClock($context, $history, [$markerOrder]);
                            $this->patchReplay?->resumeAt($winner['_resolution_order']);
                            $clockStep = $markerOrder > $winner['_resolution_order']
                                ? ['shape' => 'selection', 'sequence' => $baseSequence, 'resolution_order' => $markerOrder]
                                : null;
                            $suspended = $this->resumeExecution($execution, $businessReplayClock, $selection, $clockStep);
                            continue;
                        }
                        return $this->result($commands, $context);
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
                    if ($pending || count($commands) > $commandsBeforeGroup) {
                        return $this->result($commands, $context);
                    }

                    ksort($results);
                    $this->advanceCancellationClock($context, $history, $resolvedOrders);
                    $groupResult = $settle ? $suspended->settledResults($results, $failures)
                        : $suspended->nestedResults(array_values($results));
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
                        return $this->result($commands, $context);
                    }
                    $this->advanceCancellationClock($context, $history, $resolution['resolution_orders']);
                    foreach ($resolution['resolution_orders'] as $order) {
                        $this->patchReplay?->resumeAt($order);
                    }
                    $suspended = $resolution['failure'] instanceof Throwable
                        ? $this->throwIntoExecution($execution, $businessReplayClock, $resolution['failure'])
                        : $this->resumeExecution($execution, $businessReplayClock, $resolution['value']);
                    continue;
                }

                if ($suspended instanceof CancelDurableOperationCommand) {
                    $this->assertDurableHandleExecutionIdentity($suspended->handle, $context);
                    if ($this->selectionCancellationForHandle($suspended->handle, $selectionCancellations) === null) {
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
                        || ($step['scope_parent'] ?? null) !== $suspended->attributes['parent_scope_id']
                        || !in_array($step['scope_shield'] ?? null, [$suspended->attributes['shield_parent'], $suspended->attributes['authored_shield_parent']], true)) {
                        throw new NonDeterministicWorkflow('Authored scope opening, parent or shielding changed.', $nextSequence,
                            reason: 'cancellation_scope_opening_changed');
                    }
                    ++$stepCursor;
                    ++$nextSequence;
                    $suspended = $this->resumeExecution($execution, $businessReplayClock, $step['value']);
                    continue;
                }
                if ($suspended->type === 'continue_as_new') {
                    $this->assertCancellationConsumed($cancellation, $cancellationConsumed);
                    $this->assertPassedConditionClaimed($steps[$stepCursor] ?? null, $passedCondition);
                    $this->assertNoRemainingSteps($steps, $stepCursor, 'continue_as_new');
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
                    if (($encodingFailure = $this->appendWorkflowCommand(
                        $commands,
                        $suspended,
                        $taskQueue,
                        $context,
                    )) !== null) {
                        return $encodingFailure;
                    }

                    return $this->result($commands, $context);
                }

                if ($context->recordsInDeliveredScope($suspended)
                    && $this->refusedByAnEarlierWorker($suspended, $steps[$stepCursor] ?? null, $completedHistory)) {
                    $suspended = $this->throwIntoExecution($execution, $businessReplayClock, WorkflowContext::refusedInDeliveredScope());
                    continue;
                }

                if ($suspended->type === 'record_version_marker') {
                    $changeId = (string) $suspended->attributes['change_id'];
                    $min = (int) $suspended->attributes['min_supported'];
                    $max = (int) $suspended->attributes['max_supported'];
                    // A run without staged decisions treats only the staged range as declared, so a
                    // getVersion() call that reuses the ID keeps the ordinary rule it always had there.
                    $declared = $stagedPatchIds !== null && in_array($changeId, $stagedPatchIds, true)
                        && ($patchReplay !== null || ($min === -1 && $max === 1));
                    $staged = $declared || $patchReplay?->staged($changeId) === true;
                    if ($staged && ($min !== -1 || $max !== 1)) {
                        throw new NonDeterministicWorkflow("Staged workflow patch {$changeId} requires range -1..1.",
                            $nextSequence, reason: 'version_marker_incompatible_range');
                    }
                    $decision = $versionDecisions[$changeId] ?? null;
                    if ($decision !== null) {
                        $this->assertVersionDecisionCompatible($changeId, $decision, $suspended);
                        $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->versionResult($decision['version']));
                        continue;
                    }

                    $step = $steps[$stepCursor] ?? null;
                    $recordedMarker = $step !== null && $step['shape'] === 'version_marker'
                        && ($patchReplay === null || $patchReplay->containsMarker($step['resolution_order']));
                    if ($recordedMarker && ($step['detail'] === $changeId || !$staged)) {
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

                    // Consuming a turn's last command still leaves its remaining code in that turn.
                    $state = $patchReplay?->state($changeId) ?? ($declared ? 'unready' : null);
                    $record = $step === null && !$completedHistory && $patchReplay?->committed() !== true && $state !== 'unready';
                    $version = !$record || $state === 'inactive' ? -1 : $max;
                    $this->assertVersionSupported($changeId, $version, $min, $max, $step['sequence'] ?? null);
                    if ($record) {
                        $suspended = $suspended->withAttributes(['version' => $version]);
                        if (($encodingFailure = $this->appendWorkflowCommand($commands, $suspended, $taskQueue, $context)) !== null) {
                            return $encodingFailure;
                        }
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
                        return $this->result($commands, $context);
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
                        $nextStep = $steps[$stepCursor] ?? null;
                        if ($nextStep !== null && $this->isConditionReopen($step, $nextStep)
                            && ($cancellation->request !== null || $this->sameRecordedCondition($step, $nextStep))) {
                            // A signal closed this open and left the condition false, so the same
                            // call opened again. Its result is the last open's.
                            continue;
                        }
                        if ($step['resolved'] && $step['failure'] instanceof WorkflowCancelled) {
                            // A wait its scope's fence cancelled is never evaluated or reopened again.
                            $this->advanceCancellationClock($context, $history, $this->blockingResolutionOrders($step));
                            $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $step['failure'], $step);
                            continue;
                        }
                        if ($step['resolved']) {
                            $this->advanceCancellationClock($context, $history, $this->blockingResolutionOrders($step));
                            $consumedConditionTail = $this->conditionTailAfterConsumption($step, $suspended, $step['value'] === true);
                            $suspended = $this->resumeCondition($execution, $businessReplayClock, $step['value'], $step);
                            continue;
                        }
                        $waitId = $this->stringValue($step['condition_wait_id'] ?? null);
                        if ($waitId !== null && $orderedConditions->has($waitId)) {
                            $decision = $orderedConditions->decide($waitId, $task, $context, $suspended);
                            if ($decision === null) {
                                return $this->result($commands, $context);
                            }
                            $commands[] = $decision;
                            if ($decision['satisfied'] === true) {
                                // An explicit positive resolution records the candidate the claim bound to this wait.
                                $businessReplayClock->consumeConditionResolution($step, $this->liveConditionResolution($step, $task, $history));
                            }
                            $patchReplay?->resumePendingCondition();
                            $suspended = $this->resumeCondition($execution, $businessReplayClock, $decision['satisfied']);
                            continue;
                        }
                        $satisfied = $appliedSignals->live(static fn (): bool => $suspended->conditionSatisfied());
                        if (($encodingFailure = $this->recordAppliedSignalMarker($appliedSignals, $commands, $nextSequence, $taskQueue, $context)) !== null) {
                            return $encodingFailure;
                        }
                        if ($satisfied) {
                            // Recorded steps after this root wait mean its continuation already
                            // committed in an earlier task, so this task must not confirm it late.
                            $patchReplay?->resumePendingCondition();
                            $this->confirmConditionResolution($step, $task, $history, $businessReplayClock, $replaying());
                            $consumedConditionTail = $this->conditionTailAfterConsumption($step, $suspended, true);
                            $suspended = $this->resumeCondition($execution, $businessReplayClock, true);
                            continue;
                        }

                        if ($cancellation->request !== null && $this->conditionStaysOpen($step, $task)) {
                            return $this->result($commands, $context);
                        }
                        if (($encodingFailure = $this->appendWorkflowCommand(
                            $commands,
                            $this->conditionReopen($suspended, $step, $history, $task),
                            $taskQueue,
                            $context,
                        )) !== null) {
                            return $encodingFailure;
                        }

                        return $this->result($commands, $context);
                    }
                    if ($step['resolved'] === false) {
                        if ($prepareLocalActivities && $suspended->type === 'record_local_activity') {
                            return $this->result($commands, $context, preparedLocalActivity: $this->preparedLocalCall(
                                $suspended, $step['sequence'], PreparedLocalActivityCall::needsRecovery($history, $step['sequence']),
                                $history, $cancellation, $context, $cancellationConsumed,
                            ));
                        }
                        return $this->result($commands, $context);
                    }
                    if ($prepareLocalActivities || $suspended->type !== 'record_local_activity') {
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

                if ($suspended->type === 'record_side_effect') {
                    if (!$allowNewSideEffects) {
                        // A speculative continuation cannot record this callback's result.
                        return $this->result([], $context);
                    }
                    $suspended = $suspended->resolveSideEffect();
                }
                if ($suspended->type === 'record_local_activity') {
                    if ($prepareLocalActivities) {
                        return $this->result($commands, $context, preparedLocalActivity: $this->preparedLocalCall(
                            $suspended, $nextSequence, false, $history, $cancellation, $context, $cancellationConsumed,
                        ));
                    }
                    try {
                        $suspended = $suspended->resolveLocalActivity($this->codec);
                    } catch (Throwable $failure) {
                        return $this->payloadEncodingFailure($commands, $context, $failure);
                    }
                    if (($encodingFailure = $this->appendWorkflowCommand(
                        $commands,
                        $suspended,
                        $taskQueue,
                        $context,
                    )) !== null) {
                        return $encodingFailure;
                    }
                    ++$nextSequence;
                    try {
                        if ($suspended->localResult instanceof Throwable) {
                            $suspended = $this->throwIntoExecution($execution, $businessReplayClock, $suspended->localResult);
                        } else {
                            $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->localResult);
                        }
                    } catch (Throwable $failure) {
                        if ($this->forgottenStepBehind($failure, $execution, $context, $history) !== null) {
                            throw $failure;
                        }

                        return $this->result($commands, $context, $failure);
                    }
                    continue;
                }
                if ($suspended->type === 'open_condition_wait') {
                    $suspended = ConditionWaitResolutionClock::author(
                        $this->anchorNewConditionChain($suspended, $authorOrderedConditions), $task);
                }
                if (($encodingFailure = $this->appendWorkflowCommand(
                    $commands,
                    $suspended,
                    $taskQueue,
                    $context,
                )) !== null) {
                    return $encodingFailure;
                }
                ++$nextSequence;
                if (in_array($suspended->type, ['record_side_effect', 'upsert_memo', 'upsert_search_attributes', 'request_scope_cancellation'], true)) {
                    $suspended = $this->resumeExecution($execution, $businessReplayClock, $suspended->localResult);
                    continue;
                }

                return $this->result($commands, $context);
            }
        } catch (CodecException $failure) {
            $forgotten = $this->forgottenStepBehind($failure, $execution, $context, $history);
            if ($forgotten !== null) {
                throw $forgotten;
            }

            return $this->payloadEncodingFailure($commands, $context, $failure);
        } catch (NonDeterministicWorkflow $mismatch) {
            $source = WorkflowFiberSuspension::workflowSource($execution);
            if ($source !== null) {
                $mismatch->recordWorkflowSource($source);
            }

            throw self::historyPayloadFault($context) ?? $mismatch;
        } catch (Throwable $failure) {
            throw self::historyPayloadFault($context) ?? $this->forgottenStepBehind($failure, $execution, $context, $history) ?? $failure;
        }
        // Workflow code that caught the fault and then ended early must not look like a history mismatch.
        $fault = self::historyPayloadFault($context);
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
        if ($prepareCancellationScopeDelivery) {
            foreach ($committedScopes->preparations as $preparation) {
                if (!isset($consumedScopeDeliveries[$preparation['boundary']->sequence])) {
                    throw new NonDeterministicWorkflow('Workflow terminated without selecting its original prepared scope boundary.',
                        $preparation['boundary']->sequence, reason: 'cancellation_scope_boundary_mismatch');
                }
            }
        }
        $this->assertPassedConditionClaimed($steps[$stepCursor] ?? null, $passedCondition);
        $this->assertNoRemainingSteps($steps, $stepCursor, 'complete_workflow');
        if ($recordedContinueAsNew !== null) {
            throw new NonDeterministicWorkflow('Workflow replay finished without its recorded continue-as-new.',
                $nextSequence, reason: 'continue_as_new_target_changed');
        }
        if (($encodingFailure = $this->recordAppliedSignalMarker($appliedSignals, $commands, $nextSequence, $taskQueue, $context)) !== null) {
            return $encodingFailure;
        }
        $this->assertNoForgottenSteps($context, $history);
        $result = $execution->getReturn();
        if ($result instanceof \Generator) {
            throw new LogicException(
                'Workflow handlers must call WorkflowContext operations directly; Generator results are not supported.',
            );
        }
        if (($encodingFailure = $this->appendCompleteCommand($commands, $result, $context)) !== null) {
            return $encodingFailure;
        }

        return $this->result($commands, $context);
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
            || ($failure instanceof CodecException && str_starts_with($failure->getMessage(), 'avro_value_encode_failed'))) {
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
     * A run that already ended with a forgotten step still replays.
     *
     * @param list<array<string, mixed>> $history
     */
    private static function endedInHistory(array $history): bool
    {
        return array_intersect(['WorkflowCompleted', 'WorkflowFailed', 'WorkflowCancelled', 'WorkflowContinuedAsNew'],
            array_map(static fn (array $event): mixed => $event['event_type'] ?? $event['type'] ?? null, $history)) !== [];
    }

    /**
     * Up to 3.65.0, a cancelled scope refused these records. Workflow code that caught the refusal went on, so its
     * history has another entry in the record's place, or none if the workflow then ended. It gets the refusal again.
     * A version marker is no such case: without its entry, the call counts as added later and selects the old path.
     *
     * @param array<string, mixed>|null $step
     */
    private function refusedByAnEarlierWorker(WorkflowCommand $record, ?array $step, bool $completedHistory): bool
    {
        if ($record->type === 'record_version_marker') {
            return false;
        }

        return $step === null ? $completedHistory : $step['shape'] !== $record->historyShape;
    }

    /** @param array<string, mixed>|null $step */
    private function unrecordedConditionResult(WorkflowCommand $command, ?array $step): ?bool
    {
        if ($command->type !== 'open_condition_wait'
            || ($step !== null && $step['shape'] === 'condition_wait' && $this->recordsConditionCall($step, $command))) {
            return null;
        }

        // Immediate sequential conditions have no durable step. Leave the next
        // history entry and sequence untouched, including cancellation boundaries.
        // A recorded wait still owns its original identity and resolved outcome.
        if ($command->conditionSatisfied()) {
            return true;
        }

        return ($command->attributes['timeout_seconds'] ?? null) === 0 ? false : null;
    }

    /**
     * Whether await() on a condition that lost its race returns true although no event says so (#859). A signal
     * closes only the newest open wait, so an earlier one stays open while its condition holds.
     *
     * Nothing records that such an await() returned, but what the workflow did next is recorded. If that is older
     * than the wait's own outcome, the await() was over by then. Otherwise the condition decides now.
     *
     * @param ?array<string, mixed> $wait the condition's own step
     * @param ?array<string, mixed> $next the first step recorded after the await()
     * @param ?CancellationDelivery $delivery a cancellation recorded where the await() stands
     * @param list<array<string, mixed>> $history
     */
    private function awaitedConditionHeld(
        DurableOperationHandle $handle,
        ?array $wait,
        ?array $next,
        ?CancellationDelivery $delivery,
        array $history,
        AppliedSignals $appliedSignals,
    ): bool {
        $command = $handle->operation instanceof DeferredWorkflowOperation ? $handle->operation->command : null;
        if ($command?->type !== 'open_condition_wait' || $wait === null) {
            return false;
        }
        if ($delivery !== null) {
            // The cancellation reached this await(), or a later call.
            return $delivery->operationSequence !== $handle->baseSequence
                && !($wait['resolved'] && $wait['resolution_order'] < $this->firstOrder($history, $delivery->sequence));
        }
        if ($next !== null) {
            return !$wait['resolved'] || $wait['resolution_order'] > $this->firstOrder($history, $next['sequence']);
        }

        return !$wait['resolved'] && $appliedSignals->live(static fn (): bool => $command->conditionSatisfied());
    }

    /**
     * The position in the history of the first event of a workflow sequence.
     *
     * @param list<array<string, mixed>> $history
     */
    private function firstOrder(array $history, int $sequence): int
    {
        foreach ($history as $order => $event) {
            if (($event['payload']['sequence'] ?? null) === $sequence) {
                return $order;
            }
        }

        return PHP_INT_MAX;
    }

    /**
     * Whether a recorded condition wait is this authored call's own. Two calls
     * can share a key, or have none, so an earlier call that was satisfied at
     * once, and so recorded nothing, must not claim the wait a later call
     * recorded (#771). The occurrence id names the call. Waits recorded before
     * 3.9.3 have no id; there a different predicate fingerprint shows another
     * call. A wait that shows neither stays this call's, and the compatibility
     * check decides.
     *
     * @param array<string, mixed> $step
     */
    private function recordsConditionCall(array $step, WorkflowCommand $command): bool
    {
        if ($step['condition_key'] !== $this->stringValue($command->attributes['condition_key'] ?? null)) {
            return false;
        }
        $recorded = $this->stepOccurrence($step);
        $current = $this->stringValue($command->attributes['condition_wait_occurrence_id'] ?? null);
        if ($recorded !== null) {
            // Ordinals only grow, so a lower recorded one can't be a later call's.
            return $current === null
                || sscanf($recorded, 'php:condition-wait:%d', $recordedOrdinal) !== 1
                || sscanf($current, 'php:condition-wait:%d', $currentOrdinal) !== 1
                || $recordedOrdinal <= $currentOrdinal;
        }
        $fingerprint = $step['condition_definition_fingerprint'];

        return $fingerprint === null || $command->conditionDefinitionMatches($fingerprint);
    }

    /**
     * A group member whose condition holds when the group starts records
     * nothing, like a sequential wait that holds. Left open, it would keep the
     * group waiting for an input or its own timeout (#771).
     *
     * A group recorded by an earlier release has every member, and replays as it
     * was recorded. For a recorded group with fewer members, the history names
     * the members left out: a wait that was open may hold by now.
     *
     * @param list<array<string, mixed>> $steps
     */
    private function withoutUnrecordedConditions(
        ParallelWorkflowCommand $group,
        array $steps,
        int $stepCursor,
        int $nextSequence,
        bool $strictSequences,
    ): ParallelWorkflowCommand {
        $first = $steps[$stepCursor] ?? null;
        $base = !$strictSequences && $first !== null ? $first['sequence'] : $nextSequence;
        $descriptors = $group->leafDescriptors($base);
        $conditions = array_filter($descriptors,
            static fn (array $leaf): bool => $leaf['operation']->command->type === 'open_condition_wait');
        if ($conditions === [] || $this->recordsGroup($descriptors, $steps, $stepCursor)) {
            return $group;
        }

        $held = null;
        if ($first !== null) {
            $held = $this->conditionsMissingFromGroup($descriptors, $steps, $stepCursor);
            if ($held === null && count($conditions) !== count($descriptors)) {
                return $group;
            }
        }
        $omitted = [];
        foreach ($held ?? $conditions as $offset => $leaf) {
            if ($leaf['operation']->command->conditionSatisfied()) {
                $omitted[$offset] = true;
            } elseif ($first !== null) {
                return $group;
            }
        }
        if ($omitted === []) {
            return $group;
        }
        $remaining = $group->withoutHeldConditions($omitted);

        return $remaining->operations !== [] && $first !== null
            && !$this->recordsGroup($remaining->leafDescriptors($base), $steps, $stepCursor) ? $group : $remaining;
    }

    /**
     * The first condition of a select() that is decided when the select() begins. Opened, its wait would miss
     * the signal or update that has already arrived, because the Server only wakes a run for a later one.
     *
     * Up to 3.66.0, select() opened every member. A race that was recorded that way replays as it was recorded.
     *
     * @param list<array<string, mixed>> $steps
     * @return ?array{index: int, value: bool, command: WorkflowCommand}
     */
    private function decidedMember(
        ParallelWorkflowCommand $selection,
        array $steps,
        int $stepCursor,
        int $nextSequence,
        bool $strictSequences,
    ): ?array {
        $first = $steps[$stepCursor] ?? null;
        $descriptors = $selection->leafDescriptors(!$strictSequences && $first !== null ? $first['sequence'] : $nextSequence);
        if ($this->recordsSelection($descriptors, $steps, $stepCursor)) {
            return null;
        }
        foreach ($selection->operations as $index => $operation) {
            $value = $operation instanceof DeferredWorkflowOperation ? $this->unrecordedConditionResult($operation->command, null) : null;
            if ($value !== null) {
                return ['index' => $index, 'value' => $value, 'command' => $operation->command];
            }
        }

        return null;
    }

    /**
     * Whether the next recorded steps are the members of this select(). The group's ID alone doesn't tell: after a
     * select() that recorded nothing, the next one has the same ID. The IDs of its condition waits tell them apart.
     *
     * @param list<array<string, mixed>> $descriptors
     * @param list<array<string, mixed>> $steps
     */
    private function recordsSelection(array $descriptors, array $steps, int $stepCursor): bool
    {
        if (($steps[$stepCursor]['parallel_path'][0]['parallel_group_id'] ?? null) !== $descriptors[0]['group_path'][0]['parallel_group_id']) {
            return false;
        }
        foreach ($descriptors as $offset => $leaf) {
            $step = $steps[$stepCursor + $offset] ?? null;
            $command = $leaf['operation']->command;
            if ($step !== null && $step['shape'] === 'condition_wait' && $command->type === 'open_condition_wait'
                && !$this->recordsConditionCall($step, $command)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Whether the next recorded steps are this group's members.
     *
     * @param list<array<string, mixed>> $descriptors
     * @param list<array<string, mixed>> $steps
     */
    private function recordsGroup(array $descriptors, array $steps, int $stepCursor): bool
    {
        if (!isset($steps[$stepCursor])) {
            return false;
        }
        foreach ($descriptors as $offset => $leaf) {
            $step = $steps[$stepCursor + $offset] ?? null;
            if ($step === null) {
                break;
            }
            if (!$this->recordsGroupLeaf($step, $leaf['operation']->command)
                || $step['parallel_path'] !== $leaf['group_path']) {
                return false;
            }
        }

        return true;
    }

    /** @param array<string, mixed> $step */
    private function recordsGroupLeaf(array $step, WorkflowCommand $command): bool
    {
        return $step['shape'] === $command->historyShape
            && ($command->type !== 'open_condition_wait' || $this->recordsConditionCall($step, $command));
    }

    /**
     * The condition members a smaller recorded group leaves out, or null when
     * the next recorded steps aren't this group's other members.
     *
     * @param list<array<string, mixed>> $descriptors
     * @param list<array<string, mixed>> $steps
     * @return ?array<int, array<string, mixed>>
     */
    private function conditionsMissingFromGroup(array $descriptors, array $steps, int $stepCursor): ?array
    {
        $size = $steps[$stepCursor]['parallel_path'][0]['parallel_group_size'] ?? null;
        if (!is_int($size) || $size >= count($descriptors)) {
            return null;
        }
        $missing = [];
        $matched = 0;
        foreach ($descriptors as $offset => $leaf) {
            $command = $leaf['operation']->command;
            $step = $matched < $size ? ($steps[$stepCursor + $matched] ?? null) : null;
            if ($step !== null && $this->recordsGroupLeaf($step, $command)) {
                ++$matched;
            } elseif ($command->type === 'open_condition_wait') {
                $missing[$offset] = $leaf;
            } else {
                return null;
            }
        }

        return $matched === $size && $missing !== [] ? $missing : null;
    }

    /**
     * @param ?array<string, mixed> $step
     * @return ?array{step: array<string, mixed>, command: WorkflowCommand}
     */
    private function passedCondition(?array $step, WorkflowCommand $command): ?array
    {
        return $step !== null && $step['shape'] === 'condition_wait'
            && $step['condition_key'] === $this->stringValue($command->attributes['condition_key'] ?? null)
                ? ['step' => $step, 'command' => $command] : null;
    }

    /**
     * A satisfied call passed over a recorded wait with its key, and no later
     * call claimed that wait. Report how the wait differs from the call.
     *
     * @param ?array<string, mixed> $step
     * @param ?array{step: array<string, mixed>, command: WorkflowCommand} $passed
     */
    private function assertPassedConditionClaimed(?array $step, ?array $passed): void
    {
        if ($step !== null && $passed !== null && $step['sequence'] === $passed['step']['sequence']) {
            $this->assertConditionWaitCompatible($passed['step'], $passed['command']);
        }
    }

    /**
     * The accepted scope request due at this call. A shield holds back the requests from outside it, but not
     * one for a scope opened inside it.
     *
     * Workers before 3.65.1 held that one back too and went on (sdk-php#814). A run that already recorded
     * a step after this call keeps its outcome, and a later call gets the cancellation. If the scope's cleanup
     * time is over, the Server takes no delivery any more (server#2054), so the run goes on as with those workers.
     *
     * @param list<array<string, mixed>> $steps
     * @return array{context: ScopedCancellationContext, time: DateTimeImmutable, index: int}|null
     */
    private function pendingScopeRequest(
        WorkflowContext $context,
        ?CommittedCancellationScopeHistory $committedScopes,
        CancellationScopeHistory $scopes,
        array $steps,
        int $stepCursor,
        int $followingSequence,
        ?DateTimeImmutable $now,
    ): ?array {
        $outermost = $context->outermostReachableScopeId();
        if ($committedScopes === null || $outermost === null) {
            return null;
        }
        $pending = $committedScopes->pendingRequestForScope($context->currentCancellationScopeId(), $scopes, $outermost);
        if ($pending === null || !$context->isCancellationShielded()) {
            return $pending;
        }
        if ($context->isShieldedFrom($pending['context']->rootScopeId)
            || (count($steps) > $stepCursor && $steps[count($steps) - 1]['sequence'] >= $followingSequence)) {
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
        $command = self::withRecordedLocalTimeouts($command, $sequence, $history);
        if ($context->cancellationContext() instanceof ScopedCancellationContext) {
            if (!$context->isShieldedFrom($context->currentCancellationScopeId())) {
                throw new NonDeterministicWorkflow('Prepared scoped cleanup requires a shield after canonical delivery.', $sequence,
                    reason: 'local_activity_cleanup_authority_missing');
            }

            return PreparedLocalActivityCall::fromCommittedScopeDelivery(
                $command, $sequence, $recover, $history, $context->runId, $context->workflowId,
            );
        }
        if ($cancellation->request === null) {
            return new PreparedLocalActivityCall($command, $sequence, $recover);
        }
        $delivery = $cancellation->delivery;
        $eventId = $cancellation->deliveryIndex === null ? null : ($history[$cancellation->deliveryIndex]['id'] ?? null);
        if (!$cancellationConsumed || !$context->isCancellationShielded()
            || $delivery === null || $cancellation->request->context === null
            || $sequence < $delivery->sequence + $delivery->sequenceSpan
            || !is_string($eventId) || trim($eventId) === '') {
            throw new NonDeterministicWorkflow(
                'Prepared local cleanup requires a shield after canonical cancellation delivery.', $sequence,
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
     * Materialize and JSON-validate a command before adding it to the task
     * completion. Once a local activity has run, a later payload failure must
     * return its durable record instead of discarding it on task redelivery.
     *
     * @param list<array<string, mixed>> $commands
     */
    private function appendWorkflowCommand(
        array &$commands,
        WorkflowCommand $command,
        string $taskQueue,
        ?WorkflowContext $context,
    ): ?ReplayResult {
        try {
            $wire = $command->toWire($this->codec, $taskQueue);
            json_encode($wire, JSON_THROW_ON_ERROR);
        } catch (Throwable $failure) {
            return $this->payloadEncodingFailure($commands, $context, $failure);
        }

        $commands[] = $wire;

        return null;
    }

    /** @param list<array<string, mixed>> $commands */
    private function appendCompleteCommand(
        array &$commands,
        mixed $result,
        ?WorkflowContext $context,
    ): ?ReplayResult {
        try {
            $wire = $this->completeCommand($result);
            json_encode($wire, JSON_THROW_ON_ERROR);
        } catch (Throwable $failure) {
            return $this->payloadEncodingFailure($commands, $context, $failure);
        }

        $commands[] = $wire;

        return null;
    }

    /** @param list<array<string, mixed>> $commands */
    private function payloadEncodingFailure(
        array $commands,
        ?WorkflowContext $context,
        Throwable $failure,
    ): ReplayResult {
        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'record_local_activity') {
                return $this->result($commands, $context, $failure);
            }
        }

        throw self::historyPayloadFault($context) ?? $failure;
    }

    /** @param list<array<string, mixed>> $commands */
    private function result(
        array $commands,
        ?WorkflowContext $context,
        ?Throwable $terminalFailure = null,
        ?int $failedActivitySequence = null,
        ?string $failedActivityExecutionId = null,
        ?PreparedLocalActivityCall $preparedLocalActivity = null,
        ?PreparedLocalActivityGroup $preparedLocalActivityGroup = null,
        ?CancellationScopeOpening $cancellationScopeOpening = null,
    ): ReplayResult {
        $fault = self::historyPayloadFault($context);
        if ($fault !== null) {
            throw $fault;
        }
        if ($cancellationScopeOpening !== null && count($commands) === $this->lostConditionReopens) {
            // No wait can open in front of a scope. The task's completion opens the lost condition again.
            $commands = [];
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
            conditionWaitResolutionClockWaitId: $this->conditionClockConfirmation,
            argumentsNotCompared: $this->argumentCheck?->notCompared() ?? [],
        );
    }

    /**
     * A committed signal or update payload this worker could not decode outranks
     * whatever workflow code did after reading it, including catching the fault.
     */
    private static function historyPayloadFault(?WorkflowContext $context): ?HistoryPayloadTypeMismatch
    {
        return $context?->historyPayloadFault();
    }

    /**
     * The task that first runs past a marked wait confirms the exact physical
     * wait, whatever resumed it (server#1424 rules 2 and 7). The candidate the
     * claim bound to that wait becomes the portable time; without one the
     * clock keeps its value, as the confirmation then records no clock
     * (.github#525). A wait whose continuation already committed in an earlier
     * task is never confirmed late (rules 3 and 4): its recorded following
     * steps replay with the prior value.
     *
     * @param array<string, mixed> $step
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     */
    private function confirmConditionResolution(
        array $step,
        array $task,
        array $history,
        BusinessReplayClock $clock,
        bool $continuationCommitted,
    ): void {
        $waitId = $this->stringValue($step['condition_wait_id'] ?? null);
        if ($waitId === null || ($step['resolution_clock_policy'] ?? false) !== true || $continuationCommitted
            || !ConditionWaitResolutionClock::authoring($task)) {
            return;
        }
        $this->conditionClockConfirmation = $waitId;
        $clock->consumeConditionResolution($step, $this->liveConditionResolution($step, $task, $history));
    }

    /**
     * @param array<string, mixed> $step
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     */
    private function liveConditionResolution(array $step, array $task, array $history): DateTimeImmutable|false|null
    {
        $waitId = $this->stringValue($step['condition_wait_id'] ?? null);
        if ($waitId === null || ($step['resolution_clock_policy'] ?? false) !== true || !ConditionWaitResolutionClock::authoring($task)) {
            return false;
        }
        $candidate = ConditionWaitResolutionClock::candidate($task, $waitId);

        return $candidate === null ? false : ConditionWaitResolutionClock::liveEvidence($history, $step, $candidate);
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
            if ($type === 'SignalWaitOpened' || ($type === 'ConditionWaitOpened'
                && !$this->isSelectedConditionReopen($payload))) {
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

    /** @param array<string, mixed> $payload */
    private function isSelectedConditionReopen(array $payload): bool
    {
        return ($payload['parallel_group_mode'] ?? null) === 'select'
            && ($payload['selection_member_kind'] ?? null) === 'condition'
            && is_int($payload['sequence'] ?? null)
            && is_int($payload['selection_member_base_sequence'] ?? null)
            && $payload['sequence'] > $payload['selection_member_base_sequence'];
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
        } elseif ($command instanceof WorkflowCommand) {
            $kind = match ($command->type) {
                'schedule_activity' => 'activity',
                'record_local_activity' => 'local_activity',
                'start_timer' => 'timer',
                'start_child_workflow' => 'child',
                'start_service_operation' => ($command->attributes['wait_for'] ?? 'completed') !== 'accepted'
                    && ($command->attributes['mode_override'] ?? 'sync') !== 'async' ? 'service_operation' : null,
                'open_condition_wait' => isset($stepsBySequence[$sequence])
                    || $delivery?->sequence === $sequence
                    || (!$command->conditionSatisfied() && ($command->attributes['timeout_seconds'] ?? null) !== 0)
                        ? 'condition' : null,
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

    /** Whether every operation a selection handle awaits was authored in this scope. */
    private function handleBelongsToScope(mixed $handle, string $scopeId): bool
    {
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
            if (!in_array($command->type, ['schedule_activity', 'start_timer', 'start_child_workflow', 'open_condition_wait'], true)
                || ($command->attributes['cancellation_scope_id'] ?? 'root') !== $scopeId) {
                throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: a scope delivery at a group requires every member to be a supported operation of that scope.');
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
        if ($boundary->callKind !== 'activity' || !$command instanceof WorkflowCommand || $command->type !== 'schedule_activity'
            || ($command->attributes['cancellation_policy'] ?? null) !== CancellationPolicy::Abandon->value) {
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
        WorkflowContext $context,
    ): bool {
        if ($context->currentCancellationScopeId() !== 'root') {
            return false;
        }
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
            if (($leaf['operation']->command->attributes['cancellation_scope_id'] ?? 'root') !== 'root'
                || ($stepsBySequence[$base + $offset]['cancellation_scope_id'] ?? 'root') !== 'root') {
                return false;
            }
        }

        return true;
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

    /** @param array<string, mixed> $step */
    private function stepOccurrence(array $step): ?string
    {
        $occurrence = $step['occurrence_id'] ?? null;

        return is_string($occurrence) && $occurrence !== '' ? $occurrence : null;
    }

    /** @param array<string, mixed> $previous
     *  @param array<string, mixed> $next
     */
    private function isConditionReopen(array $previous, array $next, bool $grouped = false): bool
    {
        return $previous['shape'] === 'condition_wait' && $next['shape'] === 'condition_wait'
            && $previous['condition_key'] === $next['condition_key']
            && $previous['condition_definition_fingerprint'] === $next['condition_definition_fingerprint']
            && ($previous['timeout_seconds'] === $next['timeout_seconds']
                || (is_int($previous['timeout_seconds']) && is_int($next['timeout_seconds'])
                    && $next['timeout_seconds'] < $previous['timeout_seconds']))
            && $this->conditionWaitStillLive($previous, $next)
            // Two physical opens with different recorded occurrences are two calls (#281).
            && ($this->stepOccurrence($previous) === null || $this->stepOccurrence($next) === null
                || $this->stepOccurrence($previous) === $this->stepOccurrence($next))
            && $previous['parallel_path'] === $next['parallel_path']
            && ($grouped
                ? $previous['parallel_path'] !== [] && $this->stepOccurrence($previous) !== null
                    && $this->stepOccurrence($previous) === $this->stepOccurrence($next)
                : $previous['parallel_path'] === []);
    }

    /**
     * A later open continues a wait the Server satisfied (a false wake) or a
     * wait that was still open when the later one opened (a repeated open,
     * #269 part 2). What counts is the state at that open: a repeated open's
     * orphan may time out afterwards (#283) and is still the same wait. A wait
     * that timed out or failed before the later open is finished, so that
     * open is a separate call, such as a grace period.
     *
     * @param array<string, mixed> $previous
     * @param array<string, mixed> $next
     */
    private function conditionWaitStillLive(array $previous, array $next): bool
    {
        if ($previous['resolved'] !== true || ($previous['value'] === true && $previous['failure'] === null)) {
            return true;
        }
        $nextOpened = $next['opened_order'] ?? null;
        $resolved = $previous['resolution_order'] ?? null;

        return is_int($nextOpened) && is_int($resolved) && $resolved > $nextOpened;
    }

    /**
     * Two physical opens that both recorded the same call. Opens without a recorded
     * occurrence can also be two calls with the same key.
     *
     * @param array<string, mixed> $previous
     * @param array<string, mixed> $next
     */
    private function sameRecordedCondition(array $previous, array $next): bool
    {
        $recorded = fn (array $step): ?string => $this->stepOccurrence($step['physical_condition_steps'][0] ?? $step);

        return $recorded($previous) !== null && $recorded($previous) === $recorded($next);
    }

    /**
     * A physical reopen of one logical condition wait keeps that wait's first
     * opening time and authored timeout. Workers before #269 reopened with the
     * full timeout; later ones reopen with the time remaining, so a reopen may
     * record a smaller timeout than the wait it continues.
     *
     * @param list<array<string, mixed>> $steps
     * @return list<array<string, mixed>>
     */
    private function bindConditionReopens(array $steps): array
    {
        foreach ($steps as $index => $step) {
            $previous = $steps[$index - 1] ?? null;
            if ($previous !== null && $this->isConditionReopen($previous, $step)) {
                $this->assertConditionChainPolicy($previous, $step);
                $steps[$index]['timeout_seconds'] = $previous['timeout_seconds'];
                $steps[$index]['opened_at'] = $previous['opened_at'] ?? null;
                // The first open owns the logical wait's id. A first open from a
                // worker before #274 has none, and a later open must not lend it one.
                $steps[$index]['occurrence_id'] = $this->stepOccurrence($previous);
                // The chain keeps its first open's deadline policy (#269).
                $steps[$index]['deadline_policy'] = $previous['deadline_policy'] ?? null;
                $steps[$index]['timeout_budget'] = $previous['timeout_budget'] ?? null;
            } elseif (($step['shape'] ?? null) === 'condition_wait' && ($step['deadline_policy'] ?? null) !== null
                && $step['timeout_budget'] !== $step['timeout_seconds']) {
                // A chain's first anchored open authors its whole budget.
                throw new NonDeterministicWorkflow('Anchored condition wait opened with a budget other than its timeout.',
                    $step['sequence'], reason: 'condition_wait_occurrence_mismatch');
            }
        }

        return $steps;
    }

    /**
     * Group members can reopen after intervening sibling events. Keep their
     * original slot while accounting for each committed physical sequence.
     *
     * @param list<array<string, mixed>> $steps
     * @return list<array<string, mixed>>
     */
    private function collapseGroupedConditionReopens(array $steps): array
    {
        $result = [];
        $positions = [];
        foreach ($steps as $step) {
            $occurrence = ($step['shape'] ?? null) === 'condition_wait' && $step['parallel_path'] !== []
                ? $this->stepOccurrence($step)
                : null;
            if ($occurrence === null || !isset($positions[$occurrence])) {
                if ($occurrence !== null) {
                    $positions[$occurrence] = count($result);
                }
                $result[] = $step;
                continue;
            }

            $index = $positions[$occurrence];
            $original = $result[$index];
            if (!$this->isConditionReopen($original, $step, grouped: true)
                || $step['sequence'] <= ($original['last_physical_sequence'] ?? $original['sequence'])) {
                throw new NonDeterministicWorkflow('A grouped condition reopen changed its authored wait.',
                    $step['sequence'], reason: 'condition_wait_occurrence_mismatch');
            }
            $this->assertConditionChainPolicy($original, $step);
            $step['last_physical_sequence'] = $step['sequence'];
            $step['sequence'] = $original['sequence'];
            $step['timeout_seconds'] = $original['timeout_seconds'];
            $step['opened_at'] = $original['opened_at'] ?? null;
            $step['physical_condition_steps'] = [
                ...($original['physical_condition_steps'] ?? []),
                ...($step['physical_condition_steps'] ?? []),
            ];
            $result[$index] = $step;
        }

        return $result;
    }

    /**
     * Every physical open of one anchored chain names the same policy, its
     * original authored budget and the chain's occurrence; a chain that began
     * without the policy never gains it (#269).
     *
     * @param array<string, mixed> $first The chain so far, carrying its first open's policy.
     * @param array<string, mixed> $reopen
     */
    private function assertConditionChainPolicy(array $first, array $reopen): void
    {
        $policy = $first['deadline_policy'] ?? null;
        if (($reopen['deadline_policy'] ?? null) !== $policy
            || ($policy !== null && (($reopen['timeout_budget'] ?? null) !== ($first['timeout_budget'] ?? null)
                || $this->stepOccurrence($first) === null || $this->stepOccurrence($reopen) !== $this->stepOccurrence($first)))) {
            throw new NonDeterministicWorkflow('Condition wait reopen changed its occurrence deadline policy or budget.',
                $reopen['sequence'], reason: 'condition_wait_occurrence_mismatch');
        }
        // Every physical open of a chain keeps its first open's resolution clock policy (.github#525).
        if (($reopen['resolution_clock_policy'] ?? false) !== ($first['resolution_clock_policy'] ?? false)) {
            throw new NonDeterministicWorkflow('Condition wait reopen changed its resolution clock policy.',
                $reopen['sequence'], reason: 'condition_wait_occurrence_mismatch');
        }
    }

    /**
     * The recorded opt-in of one physical open. Both fields are present
     * together, with the only defined policy and a non-negative integer budget
     * no smaller than this open's non-negative remaining timeout, or both are
     * absent. The check runs on every physical open, before a reopen's timeout
     * is replaced by its chain's first-open value.
     *
     * @param array<string, mixed> $payload
     * @return array{policy: string, budget: int}|null
     */
    private function recordedConditionDeadlinePolicy(array $payload, int $sequence): ?array
    {
        $hasPolicy = array_key_exists('deadline_policy', $payload);
        $hasBudget = array_key_exists('condition_wait_timeout_budget_seconds', $payload);
        if (!$hasPolicy && !$hasBudget) {
            return null;
        }
        $policy = $payload['deadline_policy'] ?? null;
        $budget = $payload['condition_wait_timeout_budget_seconds'] ?? null;
        $timeout = $payload['timeout_seconds'] ?? null;
        $occurrence = $this->stringValue($payload['condition_wait_occurrence_id'] ?? null);
        if ($policy !== self::CONDITION_DEADLINE_POLICY || !is_int($budget) || $budget < 0
            || !is_int($timeout) || $timeout < 0 || $timeout > $budget || $occurrence === null) {
            throw new NonDeterministicWorkflow('Recorded condition wait has an invalid occurrence deadline policy.',
                $sequence, reason: 'condition_wait_deadline_policy_invalid');
        }

        return ['policy' => $policy, 'budget' => $budget];
    }

    /**
     * A new chain opts in only when the Server advertises the capability and
     * the call has an occurrence id and a timeout. The budget is the authored
     * timeout; timeout_seconds stays the replay input (#269). This holds for a
     * member of all() or select() too (#873).
     */
    private function anchorNewConditionChain(WorkflowCommand $command, bool $authorOrderedConditions): WorkflowCommand
    {
        $timeout = $command->attributes['timeout_seconds'] ?? null;
        if (!$this->conditionOccurrenceDeadline || !is_int($timeout)
            || !is_string($command->attributes['condition_wait_occurrence_id'] ?? null)) {
            return $command;
        }

        return $command->withAttributes([
            'deadline_policy' => self::CONDITION_DEADLINE_POLICY,
            'condition_wait_timeout_budget_seconds' => $timeout,
            ...($authorOrderedConditions ? [ConditionInputOrder::CAPABILITY => ConditionInputOrder::ORDER] : []),
        ]);
    }

    /**
     * Keep the raw opens until workflow code has consumed the earlier result.
     * Equal keys/fingerprints alone cannot decide whether a later legacy open
     * was another false wake or a new authored call. Only a recorded satisfied
     * wait followed by a different recorded wait identity can supply a tail;
     * its own original timeout/opening is used if code actually authors it.
     *
     * @param array<string, mixed> $step
     * @return array{consumed: bool, occurrence: ?string, terminal: array<string, mixed>, steps: list<array<string, mixed>>}|null
     */
    private function conditionTailAfterConsumption(array $step, WorkflowCommand $command, bool $satisfied): ?array
    {
        $physical = $step['physical_condition_steps'] ?? [];
        foreach ($physical as $index => $previous) {
            if (!$this->isLegacySatisfiedCondition($previous)) {
                continue;
            }
            foreach (array_slice($physical, $index + 1) as $offset => $next) {
                if (is_int($next['opened_order'] ?? null)
                    && $next['opened_order'] > $previous['resolution_order']) {
                    return ['consumed' => $satisfied,
                        'occurrence' => $this->stringValue($command->attributes['condition_wait_occurrence_id'] ?? null),
                        'terminal' => $previous,
                        'steps' => array_slice($physical, $index + $offset + 1)];
                }
            }
        }

        return null;
    }

    /** @param array<string, mixed> $step */
    private function isLegacySatisfiedCondition(array $step): bool
    {
        return $this->stepOccurrence($step) === null && $step['resolved'] === true
            && $step['value'] === true && $step['failure'] === null
            && is_string($step['condition_definition_fingerprint'] ?? null)
            && preg_match('/\Asha256:[a-f0-9]{64}\z/', $step['condition_definition_fingerprint']) === 1;
    }

    /**
     * @param array{consumed: bool, occurrence: ?string, terminal: array<string, mixed>, steps: list<array<string, mixed>>} $pending
     * @return list<array<string, mixed>>
     */
    private function restoreConsumedConditionTail(mixed $command, array $pending): array
    {
        $first = $pending['steps'][0];
        if (!$command instanceof WorkflowCommand || $command->type !== 'open_condition_wait'
            || $first['condition_key'] !== $this->stringValue($command->attributes['condition_key'] ?? null)) {
            return [];
        }
        if ($this->stepOccurrence($first) !== null && $this->stepOccurrence($first) === $pending['occurrence']) {
            // A later canonical id can prove this was still the consumed call,
            // even when its first legacy open had no occurrence metadata.
            return [];
        }
        if (!$pending['consumed'] || !$this->conditionTerminalIdentityMatches($pending['terminal'])
            || !is_string($first['condition_wait_id'] ?? null)
            || ($first['condition_open_sequence'] ?? null) !== $first['sequence']
            || $first['condition_wait_id'] === $pending['terminal']['condition_wait_id']) {
            throw new NonDeterministicWorkflow(
                'Legacy condition history cannot distinguish this authored call from a physical reopen.',
                $first['sequence'], reason: 'legacy_condition_call_boundary_ambiguous',
            );
        }
        $this->assertConditionWaitCompatible($first, $command);
        $steps = $pending['steps'];
        foreach ($steps as $index => $step) {
            $steps[$index]['physical_condition_steps'] = [$step];
        }

        return $this->collapseConditionReopens($this->bindConditionReopens($steps));
    }

    /** @param array<string, mixed> $step */
    private function conditionTerminalIdentityMatches(array $step): bool
    {
        $terminal = $step['condition_terminal'] ?? [];

        return is_string($step['condition_wait_id'] ?? null)
            && ($step['condition_open_sequence'] ?? null) === $step['sequence']
            && ($terminal['condition_wait_id'] ?? null) === $step['condition_wait_id']
            && ($terminal['sequence'] ?? null) === $step['sequence']
            && is_int($step['opened_order'] ?? null) && $step['resolution_order'] > $step['opened_order'];
    }

    /**
     * Whether a recorded wait stays open when a task ends without a command for it (sdk-php#815). Once the
     * run's cancellation is requested, the Server refuses `open_condition_wait`. It ends an open wait only
     * for a signal's task, and with the resolution clock policy not even then unless the task confirms it.
     *
     * @param array<string, mixed> $step
     * @param array<string, mixed> $task
     */
    private function conditionStaysOpen(array $step, array $task): bool
    {
        return ($step['resolution_clock_policy'] ?? false) === true || ($task['resume_source_kind'] ?? null) !== 'workflow_signal';
    }

    /**
     * The sequences at which a group's conditions opened again. No authored call has them.
     *
     * @param list<array<string, mixed>> $steps
     * @return array<int, true>
     */
    private static function groupedReopenSequences(array $steps): array
    {
        $sequences = [];
        foreach ($steps as $step) {
            if (($step['shape'] ?? null) !== 'condition_wait' || !isset($step['last_physical_sequence'])) {
                continue;
            }
            foreach ($step['physical_condition_steps'] ?? [] as $physical) {
                if ($physical['sequence'] !== $step['sequence']) {
                    $sequences[$physical['sequence']] = true;
                }
            }
        }

        return $sequences;
    }

    /**
     * Whether a condition that lost its race is still open after this task, so that it must not open again.
     * Only a signal closes a condition, and only the newest open one. The Server would ignore the command,
     * or refuse the whole task: with condition_wait_resolution_clock_confirmation_required while the run
     * waits for a newer condition, and in front of a new cancellation scope or a new race.
     *
     * @param array<string, mixed> $lost
     * @param list<array<string, mixed>> $steps
     * @param array<string, mixed> $task
     */
    private function lostConditionStaysOpen(array $lost, array $steps, array $task): bool
    {
        if (($task['resume_source_kind'] ?? null) !== 'workflow_signal') {
            return true;
        }
        $opened = $lost['last_physical_sequence'] ?? $lost['sequence'];
        foreach ($steps as $step) {
            if (($step['shape'] ?? null) === 'condition_wait' && $step['resolved'] === false
                && ($step['last_physical_sequence'] ?? $step['sequence']) > $opened) {
                return true;
            }
        }

        return false;
    }

    /**
     * The command that reopens a recorded condition wait, bounded by the wait's
     * original deadline as embedded await($condition, $timeout) is. The Server
     * satisfies an open wait on any signal and starts a new timer from each
     * physical open, so the full timeout would move the deadline forward.
     * A chain with the resolution clock policy keeps it on every reopen.
     *
     * @param array<string, mixed> $step
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     */
    private function conditionReopen(WorkflowCommand $command, array $step, array $history, array $task): WorkflowCommand
    {
        $command = $this->remainingConditionReopen($command, $step, $history);
        if (($step['resolution_clock_policy'] ?? false) === true) {
            if (!ConditionWaitResolutionClock::authoring($task)) {
                // A lease that may not author the policy cannot reopen this chain
                // without changing it. Leave the claim for a capable lease, as an
                // anchored chain does when its capability is withdrawn.
                throw new WorkflowClaimDeferred('condition_wait_resolution_clock_authoring_unavailable: a condition wait '
                    .'with the resolution clock policy cannot reopen on a lease that may not author it.');
            }
            // The same occurrence keeps its recorded policy (.github#525).
            $command = $command->withAttributes([ConditionWaitResolutionClock::POLICY_FIELD => ConditionWaitResolutionClock::POLICY]);
        }
        if (($step['deadline_policy'] ?? null) === self::CONDITION_DEADLINE_POLICY && is_int($step['timeout_budget'] ?? null)) {
            if (!$this->conditionOccurrenceDeadline) {
                // A Server that does not advertise the capability on this task
                // (an older binary after a rollback, or a withdrawn capability)
                // strips the policy fields and records a legacy reopen inside
                // the anchored chain, moving its wall deadline. Leave the claim
                // before any command is sent, without completing or failing the
                // task: it stays until its lease or another ordinary authority
                // transition ends it, so no retry task is created, and a capable
                // Server resumes the run.
                throw new WorkflowClaimDeferred('condition_wait_occurrence_deadline_unavailable: an anchored condition wait cannot reopen '
                    .'because this Server does not advertise condition_wait_occurrence_deadline.');
            }
            // Same chain, same policy: the Server keeps the first open's
            // deadline; timeout_seconds stays the remaining replay budget.
            return $command->withAttributes([
                'deadline_policy' => self::CONDITION_DEADLINE_POLICY,
                'condition_wait_timeout_budget_seconds' => $step['timeout_budget'],
            ]);
        }

        return $command;
    }

    /**
     * @param array<string, mixed> $step
     * @param list<array<string, mixed>> $history
     */
    private function remainingConditionReopen(WorkflowCommand $command, array $step, array $history): WorkflowCommand
    {
        $command = $command->withRecordedConditionDefinition($step['condition_definition_fingerprint']);
        $timeout = $step['timeout_seconds'] ?? null;
        $openedAt = $step['opened_at'] ?? null;
        if (!is_int($timeout) || !$openedAt instanceof DateTimeImmutable) {
            return $command;
        }
        $now = null;
        foreach ($history as $event) {
            $time = $this->eventTime($event);
            if ($time !== null && ($now === null || $time > $now)) {
                $now = $time;
            }
        }
        if ($now === null) {
            return $command;
        }
        $elapsed = (float) $now->format('U.u') - (float) $openedAt->format('U.u');
        $remaining = max(0, min($timeout, (int) ceil($timeout - $elapsed)));

        return $command->withAttributes(['timeout_seconds' => $remaining]);
    }

    /** @param mixed $event */
    private function eventTime(mixed $event): ?DateTimeImmutable
    {
        $value = is_array($event) ? ($event['timestamp'] ?? $event['recorded_at'] ?? null) : null;
        // RFC 3339 with an explicit offset only: "now" or a zoneless time would
        // read the wall clock or the host time zone and break determinism.
        if (!is_string($value)
            || preg_match('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\z/', $value) !== 1) {
            return null;
        }
        try {
            return new DateTimeImmutable($value);
        } catch (\Exception) {
            return null;
        }
    }

    /**
     * sdk-php#704: the sequences of scope requests an update handler made.
     * The Server records them in the update task's completion, ahead of its
     * UpdateApplied or UpdateCompleted, so they share that event's
     * workflow_task_id. The body never authors them: its sequence skips them.
     *
     * @param list<array<string, mixed>> $history
     * @return array<int, true>
     */
    public static function updateScopeRequestSequences(array $history): array
    {
        $updateTasks = [];
        foreach ($history as $event) {
            $taskId = $event['workflow_task_id'] ?? null;
            if (in_array($event['event_type'] ?? $event['type'] ?? null, ['UpdateApplied', 'UpdateCompleted'], true)
                && is_string($taskId) && $taskId !== '') {
                $updateTasks[$taskId] = true;
            }
        }
        $sequences = [];
        foreach ($history as $event) {
            $taskId = $event['workflow_task_id'] ?? null;
            $sequence = is_array($event['payload'] ?? null) ? ($event['payload']['sequence'] ?? null) : null;
            if (($event['event_type'] ?? $event['type'] ?? null) === 'ScopeCancellationRequested'
                && is_string($taskId) && isset($updateTasks[$taskId]) && is_int($sequence)) {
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
    private function assertCancellationScopeReplaySupported(array $history, bool $allowAuthoring, array $task, bool $replayCommittedScopes,
        bool $scopeExecution = false): bool
    {
        $hasScopes = false;
        $hasCancellation = ($task['cancellation_request'] ?? null) !== null || ($task['cancel_requested'] ?? false) === true;
        $hasRunRequest = ($task['cancellation_request'] ?? null) !== null;
        foreach ($history as $event) {
            $kind = $event['event_type'] ?? $event['type'] ?? null;
            $hasCancellation = $hasCancellation || in_array($kind, [CancellationHistory::REQUEST_EVENT, CancellationHistory::DELIVERY_EVENT], true);
            $hasRunRequest = $hasRunRequest || $kind === CancellationHistory::REQUEST_EVENT;
            if (($kind === 'CancellationScopeRequestConflicted' && !$scopeExecution)
                || (!$replayCommittedScopes && in_array($kind, ['CancellationScopeRequested', 'CancellationScopeDeliveryPrepared', 'CancellationScopeDelivered'], true))
                || (!$allowAuthoring && $kind === 'CancellationScopeOpened')) {
                throw new WorkflowClaimAborted(
                    'cancellation_scope_execution_not_supported: this PHP worker has not qualified canonical scope replay and delivery.',
                );
            }
            $hasScopes = $hasScopes || $kind === 'CancellationScopeOpened';
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            foreach ([$payload, $payload['activity'] ?? [], $payload['timer'] ?? [], $payload['child_workflow'] ?? []] as $snapshot) {
                if (is_array($snapshot) && array_key_exists('cancellation_scope_id', $snapshot)
                    && $snapshot['cancellation_scope_id'] !== 'root') {
                    $hasScopes = true;
                    if (!$allowAuthoring) {
                        throw new WorkflowClaimAborted(
                            'cancellation_scope_execution_not_supported: this PHP worker cannot execute scoped operations without qualified scope replay and delivery.',
                        );
                    }
                }
            }
        }
        if ($hasScopes && $hasCancellation && (!$replayCommittedScopes || !$hasRunRequest)) {
            throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: this PHP worker has not qualified cancellation delivery into authored scopes.');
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
     *     child_policies?: array<string, string>,
     *     activity_cancellation_policy?: string,
     *     cancellation_scope_id?: string,
     *     cancellation_cleanup?: array<string, string>,
     *     scope_parent?: string,
     *     scope_shield?: bool,
     *     external_signal?: array{workflow_id: string, run_id: ?string, signal_name: string, arguments: string}
     * }>
     * @param (Closure(): DateTimeImmutable)|null $scopedWaitClock
     */
    private function recordedSteps(array $history, bool $preserveConditionReopens, CancellationScopeHistory $scopes,
        ?Closure $scopedWaitClock = null): array
    {
        $steps = [];
        $childPolicies = [];
        $activityPolicies = [];
        $timerCleanup = [];
        $conditionStepsByWaitId = [];
        $conditionOpenedAt = [];
        $childIdentities = [];
        $requestedChildIds = [];
        $conditionOpenedOrder = [];
        $conditionOccurrences = [];
        $groupedConditionSequences = [];
        $conditionWaitIds = [];
        $conditionOpenSequences = [];
        $conditionDeadlinePolicies = [];
        $conditionClockPolicies = [];
        $conditionTerminals = [];
        $versionMarkerSequences = [];
        $versionMarkerChangeIds = [];
        $memoSequences = [];
        $commandKindsBySequence = [];
        $deliveryRanges = [];
        $upsertSequences = [];
        $fallbackSequence = 1_000_000;
        foreach ($history as $resolutionOrder => $event) {
            $type = (string) ($event['event_type'] ?? $event['type'] ?? '');
            if ($type === SdkBehaviorFlags::ACTIVATION_EVENT) {
                // A flag activation is neither a command step nor an input application.
                if ($this->patchReplay?->boundActivation($resolutionOrder) !== true) {
                    throw new NonDeterministicWorkflow('An SDK behaviour flag activation has no validated logical turn.',
                        reason: 'sdk_behavior_flag_history_invalid');
                }
                continue;
            }
            $payload = isset($event['payload']) && is_array($event['payload']) ? $event['payload'] : [];
            $sequence = match ($type) {
                'VersionMarkerRecorded' => $this->versionMarkerSequence($payload),
                'MemoUpserted' => $this->memoSequence($payload),
                'SearchAttributesUpserted' => $this->searchAttributeSequence($payload),
                default => $this->sequence($payload) ?? $fallbackSequence++,
            };
            $key = (string) $sequence;

            $incomingShape = $this->historyEventShape($type, $payload);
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
                    'scope_parent' => $opening['parent_scope_id'], 'scope_shield' => $opening['shield_parent'],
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
                    $this->decodeResult($payload, 'activity_result', $type, self::eventSequence($event)),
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
                    $this->payloadDetail($payload, 'activity') ?? ($steps[$key]['detail'] ?? null),
                    parallelPath: $this->resolutionParallelPath($payload, $steps[$key] ?? null, $sequence),
                    resolutionOrder: $resolutionOrder,
                );
            } elseif ($type === 'TimerScheduled') {
                if (isset($payload['cancellation_cleanup'])) {
                    $timerCleanup[$key] = array_intersect_key($payload['cancellation_cleanup'],
                        array_flip(['scope_id', 'request_id', 'delivery_history_event_id']));
                }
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
                    if (ConditionInputOrder::marked($payload)) {
                        continue;
                    }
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
                    $this->decodeResult($payload, 'workflow_result', $type, self::eventSequence($event)),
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
                    $this->decodeResult($payload, 'side_effect_result', $type, self::eventSequence($event)),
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
                $occurrence = $this->stringValue($payload['condition_wait_occurrence_id'] ?? null);
                $groupedSequence = $occurrence === null ? null : ($groupedConditionSequences[$occurrence] ?? null);
                $path = $this->parallelPath($payload, $groupedSequence ?? $sequence);
                if ($groupedSequence !== null && $path === []) {
                    throw new NonDeterministicWorkflow('A grouped condition reopen is missing its group path.',
                        $sequence, reason: 'condition_wait_occurrence_mismatch');
                }
                if ($occurrence !== null && $path !== []) {
                    $groupedConditionSequences[$occurrence] ??= $sequence;
                }
                $steps[$key] ??= $this->step(
                    $sequence,
                    'condition_wait',
                    $this->conditionDetail($conditionKey, $conditionDefinitionFingerprint),
                    $conditionKey,
                    $conditionDefinitionFingerprint,
                    $timeoutSeconds,
                    $path,
                );
                if ($groupedSequence !== null) {
                    $steps[$key]['group_slot_sequence'] = $groupedSequence;
                }
                $conditionWaitId = $this->stringValue($payload['condition_wait_id'] ?? null);
                if ($conditionWaitId !== null) {
                    $conditionStepsByWaitId[$conditionWaitId] = $key;
                    $conditionWaitIds[$key] = $conditionWaitId;
                }
                $conditionOpenedAt[$key] ??= $this->eventTime($event);
                $conditionOpenedOrder[$key] ??= $resolutionOrder;
                $conditionOccurrences[$key] ??= $occurrence;
                $conditionOpenSequences[$key] ??= $this->sequence($payload);
                $conditionDeadlinePolicies[$key] ??= $this->recordedConditionDeadlinePolicy($payload, $sequence);
                $conditionClockPolicies[$key] ??= ConditionWaitResolutionClock::marked($payload);
            } elseif (in_array($type, ['ConditionWaitSatisfied', 'ConditionWaitTimedOut'], true)
                || ($type === 'ConditionWaitCancelled' && isset($payload['parallel_group_cancellation']))
                || ($type === 'ConditionWaitCancelled' && CancellationScopeWaitFence::isScopedCancellation($event))) {
                $conditionStepKey = $this->conditionStepKey($payload, $conditionStepsByWaitId);
                if ($conditionStepKey !== null
                    && isset($steps[$conditionStepKey])
                    && $steps[$conditionStepKey]['resolved'] === false) {
                    $cancelled = null;
                    if ($type === 'ConditionWaitCancelled') {
                        $cancelled = CancellationScopeWaitFence::isScopedCancellation($event)
                            ? $this->scopedWaitCancellation($payload, $sequence, $scopedWaitClock)
                            : new WorkflowCancelled('Durable condition wait was cancelled.');
                    }
                    $steps[$conditionStepKey] = $this->resolvedStep(
                        $steps[$conditionStepKey]['sequence'],
                        'condition_wait',
                        $type === 'ConditionWaitSatisfied',
                        failure: $cancelled,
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
                    $conditionTerminals[$conditionStepKey] = [
                        'sequence' => $this->sequence($payload),
                        'condition_wait_id' => $this->stringValue($payload['condition_wait_id'] ?? null),
                    ];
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
        foreach ($childPolicies as $key => $policies) {
            if (($steps[$key]['shape'] ?? null) === 'child_workflow') {
                $steps[$key]['child_policies'] = $policies;
            }
        }
        foreach ($activityPolicies as $key => $policy) {
            if (($steps[$key]['shape'] ?? null) === 'activity') {
                $steps[$key]['activity_cancellation_policy'] = $policy;
            }
        }
        foreach ($timerCleanup as $key => $proof) {
            if (isset($steps[$key])) { $steps[$key]['cancellation_cleanup'] = $proof; }
        }
        foreach ($conditionOpenedAt as $key => $openedAt) {
            if (($steps[$key]['shape'] ?? null) === 'condition_wait') {
                $steps[$key]['opened_at'] = $openedAt;
                $steps[$key]['opened_order'] = $conditionOpenedOrder[$key] ?? null;
                $steps[$key]['occurrence_id'] = $conditionOccurrences[$key] ?? null;
                $steps[$key]['condition_wait_id'] = $conditionWaitIds[$key] ?? null;
                $steps[$key]['condition_open_sequence'] = $conditionOpenSequences[$key] ?? null;
                $steps[$key]['condition_terminal'] = $conditionTerminals[$key] ?? null;
                $steps[$key]['deadline_policy'] = $conditionDeadlinePolicies[$key]['policy'] ?? null;
                $steps[$key]['timeout_budget'] = $conditionDeadlinePolicies[$key]['budget'] ?? null;
                $steps[$key]['resolution_clock_policy'] = $conditionClockPolicies[$key] ?? false;
                // Snapshot before bindConditionReopens changes timeout/opening
                // metadata. This is internal replay state, never a wire field.
                $steps[$key]['physical_condition_steps'] = [$steps[$key]];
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
        ksort($steps, SORT_NUMERIC);
        // The applied-only signal marker is not an authored step (sdk-php#434).
        // Leave it out before physical condition opens are chained: the marker
        // is recorded when a reopened wait's predicate first hides an unapplied
        // signal, so it sits between two opens of one wait, and left in it
        // would split that wait into a satisfied one and a new one
        // (durable-workflow/server#1750).
        // An update handler's scope request is not authored by the body either
        // (sdk-php#704): the update's completion recorded it.
        $updateRequests = self::updateScopeRequestSequences($history);
        $steps = array_filter($steps, static fn (array $step): bool => !AppliedSignals::isMarkerStep($step)
            && !(($step['shape'] ?? null) === 'scope_cancellation' && isset($updateRequests[$step['sequence']])));
        $steps = $this->bindConditionReopens($this->collapseGroupedConditionReopens(array_values($steps)));

        return $preserveConditionReopens ? $steps : $this->collapseConditionReopens($steps);
    }

    /**
     * The scope's cancellation for a wait its fence cancelled: the same
     * {@see WorkflowCancelled} the delivery raises, with the scope's context.
     *
     * @param array<string, mixed> $payload
     * @param (Closure(): DateTimeImmutable)|null $clock
     */
    private function scopedWaitCancellation(array $payload, int $sequence, ?Closure $clock): WorkflowCancelled
    {
        try {
            $context = ScopedCancellationContext::fromArray($payload['cancellation_scope']['cancellation'] ?? null);
            $authority = CancellationScopeOperationProjection::timestamp($payload['cancellation_scope']['authority_deadline_at'] ?? null);
            if ($clock !== null) {
                // The same budget the delivery gave the scope: its preparation's authority ceiling.
                $context = $context->withReplayClock($clock, $authority);
            }
        } catch (\InvalidArgumentException|\TypeError $error) {
            throw new NonDeterministicWorkflow('A scoped wait cancellation lacks its scope\'s cancellation context.', $sequence,
                reason: 'cancellation_scope_wait_history_invalid');
        }

        return WorkflowCancelled::forContext($context->requestId, $context);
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
     * @return array{resolved: bool, value: mixed, failure: ?Throwable, resolution_orders: list<int>}
     */
    private function durableHandleResolution(
        DurableOperationHandle $handle,
        array $stepsBySequence,
        array $selectionCancellations,
        array $selectionCancellationOrders,
    ): array {
        if ($this->selectionCancellationForHandle($handle, $selectionCancellations) !== null) {
            return [
                'resolved' => true,
                'value' => null,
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
                ? ['resolved' => true, 'value' => $step['value'], 'failure' => $step['failure'],
                    'resolution_orders' => $this->blockingResolutionOrders($step)]
                : ['resolved' => false, 'value' => null, 'failure' => null, 'resolution_orders' => []];
        }

        $results = [];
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
            $results[$descriptor['offset']] = $step['value'];
        }
        if ($failures !== []) {
            usort($failures, static fn (array $left, array $right): int =>
                $left['resolution_order'] <=> $right['resolution_order']);

            return ['resolved' => true, 'value' => null, 'failure' => $failures[0]['failure'],
                'resolution_orders' => [...array_values(array_filter($resolvedOrders,
                    static fn (int $order): bool => $order <= $failures[0]['resolution_order'])),
                    ...$this->blockingResolutionOrders($failures[0])]];
        }
        if ($pending) {
            return ['resolved' => false, 'value' => null, 'failure' => null, 'resolution_orders' => []];
        }
        ksort($results);

        return [
            'resolved' => true,
            'value' => $handle->operation->nestedResults(array_values($results)),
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
        $this->patchReplay?->resumeAt($step['resolution_order'] ?? -1);
        $clock->consume($step);

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /**
     * A call that recorded nothing keeps the replay clock where it was.
     *
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     */
    private function resumeUnrecorded(Fiber $execution, BusinessReplayClock $clock, mixed $value): mixed
    {
        $this->patchReplay?->resumeAt(-1);

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /**
     * Resume a scalar condition wait under the replay-clock contract (#215).
     * Satisfied outcomes and ordered-input or zero-timeout timeouts keep the
     * value read before the wait, so the first execution and replay agree. A
     * recorded non-ordered timeout reads its condition-timeout TimerFired.
     * Opening a cancellation scope already leaves the clock unavailable, and
     * scoped timer evidence is not scalar, so a scoped wait stays unavailable.
     *
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param array<string, mixed>|null $step
     */
    private function resumeCondition(Fiber $execution, BusinessReplayClock $clock, mixed $value, ?array $step = null): mixed
    {
        if (!is_bool($value)) {
            return $this->resumeExecution($execution, $clock, $value, $step);
        }
        $this->patchReplay?->resumeAt($step['resolution_order'] ?? -1);
        if ($value === false && $step !== null) {
            $clock->consumeConditionTimeout($step);
        } elseif ($step !== null) {
            // A recorded resolution clock advances the clock; an absent one keeps it (.github#525).
            $clock->consumeConditionResolution($step, $clock->recordedConditionResolution($step));
        }

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /**
     * @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param array<string, mixed>|null $step
     */
    private function throwIntoExecution(Fiber $execution, BusinessReplayClock $clock, Throwable $failure, ?array $step = null): mixed
    {
        $this->patchReplay?->resumeAt($step['resolution_order'] ?? -1);
        $clock->consume($step);

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->throw($failure)));
    }

    /** @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param list<array{step: array<string, mixed>, path: list<array<string, mixed>>, offset: int}> $members
     */
    private function resumeGroupExecution(Fiber $execution, BusinessReplayClock $clock, mixed $value, array $members, int $size): mixed
    {
        foreach ($members as $member) {
            $this->patchReplay?->resumeAt($member['step']['resolution_order'] ?? -1);
        }
        $clock->consumeGroup($members, $size, $this->groupClockPathMatches(...));

        return $this->lastSuspended = WorkflowFiberSuspension::command($clock->invoke(static fn (): mixed => $execution->resume($value)));
    }

    /** @param Fiber<mixed, mixed, mixed, mixed> $execution
     * @param list<array{step: array<string, mixed>, path: list<array<string, mixed>>, offset: int}> $members
     */
    private function throwGroupIntoExecution(Fiber $execution, BusinessReplayClock $clock, Throwable $failure, array $members, int $size, int $order): mixed
    {
        foreach ($members as $member) {
            $resolved = $member['step']['resolution_order'] ?? -1;
            if ($resolved <= $order) {
                $this->patchReplay?->resumeAt($resolved);
            }
        }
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
     *     resolution_order: int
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
     *     resolution_order: int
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
        // Workers before 3.65.2 kept a shielded timer in the cancelled scope. It may stay there.
        if (!isset($step['cancellation_cleanup'])
            && ($command->attributes['cancellation_scope_id'] ?? 'root') !== ($step['cancellation_scope_id'] ?? 'root')) {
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
            $actualPolicy = $command->attributes['cancellation_policy'] ?? CancellationPolicy::TryCancel->value;
            $recordedPolicy = $step['activity_cancellation_policy'] ?? CancellationPolicy::TryCancel->value;
            if ($actualPolicy !== $recordedPolicy) {
                throw new NonDeterministicWorkflow(
                    'Activity cancellation_policy changed during replay.',
                    $step['sequence'],
                    $recordedPolicy,
                    $actualPolicy,
                    'activity_cancellation_policy_changed',
                );
            }
            $this->argumentCheck?->activity($command, $step, $this->argumentHistory, $this->codec, $this->payloadProtection, $this->namespace);
        }
        if ($command->historyShape === 'child_workflow') {
            $actualPolicies = array_merge(
                ['parent_close_policy' => ParentClosePolicy::Abandon->value, 'cancellation_policy' => CancellationPolicy::Abandon->value],
                WorkflowCommand::canonicalChildWorkflowPolicies($command->attributes),
            );
            $recordedPolicies = $step['child_policies'] ?? [
                'parent_close_policy' => ParentClosePolicy::Abandon->value,
                'cancellation_policy' => CancellationPolicy::Abandon->value,
            ];
            foreach ($recordedPolicies as $field => $value) {
                if ($actualPolicies[$field] !== $value) {
                    throw new NonDeterministicWorkflow(
                        "Child workflow {$field} changed during replay.",
                        $step['sequence'],
                        $value,
                        $actualPolicies[$field],
                        'child_workflow_policy_changed',
                    );
                }
            }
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
            if (!in_array($policy, $this->parallelGroupPolicies, true)) {
                throw new WorkflowClaimDeferred('parallel_group_policy_not_supported: explicit history requires a qualified policy consumer.');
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
        $current = $this->parallelPath($payload, $previous['group_slot_sequence'] ?? $sequence);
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
            'timer' => $command->attributes['delay_seconds'] ?? null,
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
            return SearchAttributeTypes::canonical($attributes, $types);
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
     * Bind a recorded activity or child-workflow result to the kind the workflow declared.
     *
     * Runs before the result reaches workflow code, so the fault cannot be caught there.
     *
     * @param array<string, mixed> $step
     */
    private function bindRecordedResult(WorkflowCommand $command, array $step): mixed
    {
        $value = $step['value'];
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
        if (RuntimePayloads::isUnverifiedHistoryPayload($raw)) {
            throw new HistoryPayloadTypeMismatch($event, $sequence, HistoryPayloadTypeMismatch::EXTERNAL_PAYLOAD_SHA256_MISMATCH);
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
     *     resolution_order: int,
     *     physical_condition_steps?: list<array<string, mixed>>
     * }> $steps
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
     *     physical_condition_steps?: list<array<string, mixed>>
     * }>
     */
    private function collapseConditionReopens(array $steps): array
    {
        $collapsed = [];
        foreach ($steps as $step) {
            $last = array_key_last($collapsed);
            if ($last !== null
                && $step['shape'] === 'condition_wait'
                && $collapsed[$last]['shape'] === 'condition_wait'
                && $step['condition_key'] === $collapsed[$last]['condition_key']
                && $step['condition_definition_fingerprint'] === $collapsed[$last]['condition_definition_fingerprint']
                && $step['timeout_seconds'] === $collapsed[$last]['timeout_seconds']
                && $this->conditionWaitStillLive($collapsed[$last], $step)
                && ($this->stepOccurrence($collapsed[$last]) === null || $this->stepOccurrence($step) === null
                    || $this->stepOccurrence($collapsed[$last]) === $this->stepOccurrence($step))
                && $step['parallel_path'] === [] && $collapsed[$last]['parallel_path'] === []) {
                $step['sequence'] = $collapsed[$last]['sequence'];
                $step['opened_at'] = $collapsed[$last]['opened_at'] ?? null;
                $step['occurrence_id'] = $this->stepOccurrence($collapsed[$last]);
                $step['physical_condition_steps'] = [
                    ...($collapsed[$last]['physical_condition_steps'] ?? []),
                    ...($step['physical_condition_steps'] ?? []),
                ];
                $collapsed[$last] = $step;
                continue;
            }

            $collapsed[] = $step;
        }

        return $collapsed;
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
        $currentTimeout = $this->intValue($command->attributes['timeout_seconds'] ?? null);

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
        $recordedOccurrence = $this->stepOccurrence($step);
        $currentOccurrence = $this->stringValue($command->attributes['condition_wait_occurrence_id'] ?? null);
        // Only ids in this SDK's own format (php:condition-wait:N, #274) are
        // compared. A history without an id, or with an id in another format,
        // is not checked against the call.
        if ($recordedOccurrence !== null && $currentOccurrence !== null
            && str_starts_with($recordedOccurrence, 'php:condition-wait:') && $recordedOccurrence !== $currentOccurrence) {
            throw new NonDeterministicWorkflow(
                sprintf('Condition wait occurrence changed from %s to %s during replay.', $recordedOccurrence, $currentOccurrence),
                $step['sequence'],
                $recordedOccurrence,
                $currentOccurrence,
                'condition_wait_occurrence_mismatch',
            );
        }
        if ($step['timeout_seconds'] !== $currentTimeout) {
            throw new NonDeterministicWorkflow(
                sprintf(
                    'Condition wait timeout changed from %s to %s during replay.',
                    $step['timeout_seconds'] === null ? '<none>' : (string) $step['timeout_seconds'],
                    $currentTimeout === null ? '<none>' : (string) $currentTimeout,
                ),
                $step['sequence'],
                $step['timeout_seconds'] === null ? null : (string) $step['timeout_seconds'],
                $currentTimeout === null ? null : (string) $currentTimeout,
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
