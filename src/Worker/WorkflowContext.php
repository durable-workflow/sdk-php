<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\StepNeverStarted;
use DurableWorkflow\Model\ExternalSignalResult;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\Model\ScheduleOrigin;
use DurableWorkflow\Model\ServiceOperationOptions;
use DurableWorkflow\Model\ServiceOperationResult;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Transport\RuntimePayloads;
use InvalidArgumentException;
use Closure;
use DateTimeImmutable;
use Fiber;
use LogicException;
use Throwable;
use WeakReference;

/** Straight-line deterministic operations available while a workflow Fiber is replayed. */
final class WorkflowContext
{
    /**
     * The recorded time at this invocation's consumed replay boundary. Step
     * times come from history. Before the first resume the value is the run's
     * entry instant: a redrive start that history proves, otherwise the
     * workflow task's `replay_clock` when the Server supplies a valid one. With
     * neither, entry is unavailable. Any resume replaces the entry value,
     * including sideEffect() and version markers, which leave the clock
     * unavailable until the next supported boundary. While a value is
     * available, repeated reads before the next resume return the same value.
     * An unhandled ReplayClockUnavailable fails the workflow. Order emitted
     * events by stream offset, outbox sequence or a workflow-local counter, not
     * by this timestamp.
     */
    public function replayNow(): DateTimeImmutable
    {
        if ($this->execution === null || Fiber::getCurrent() !== $this->execution || $this->isCapturing()
            || $this->cancellationRequested || $this->deliveredCancellationRequestId !== null || $this->cancellationContext() !== null
            || $this->businessReplayClock === null) {
            $this->businessReplayClock?->noteUnavailableRead();
            if ($this->execution !== null && Fiber::getCurrent() === $this->execution) {
                $this->leaveToTheTask();
            }
            throw new ReplayClockUnavailable('Business replay time requires an active, validated consumed boundary.');
        }

        try {
            return $this->businessReplayClock->time();
        } catch (ReplayClockUnavailable $unavailable) {
            $this->leaveToTheTask();
            throw $unavailable;
        }
    }

    /**
     * Where this code runs relative to the run's committed history.
     *
     * Use it for logging and diagnostics only; never choose durable commands
     * from it.
     */
    public function replayState(): WorkflowReplayState
    {
        if ($this->replaying === null || $this->execution === null || Fiber::getCurrent() !== $this->execution) {
            return WorkflowReplayState::Unavailable;
        }

        return ($this->replaying)() ? WorkflowReplayState::Replaying : WorkflowReplayState::Executing;
    }

    /** True while this code is being replayed rather than run for the first time. */
    public function isReplaying(): bool
    {
        return $this->replayState() === WorkflowReplayState::Replaying;
    }

    /**
     * A PSR-3 logger that writes through the Worker's logger only when this code
     * runs for the first time, adding the run's identity to every line.
     *
     * Ordinary logging from workflow code repeats on every workflow task,
     * because the worker replays the workflow from its history each time.
     */
    public function logger(): WorkflowLogger
    {
        return new WorkflowLogger($this, [
            ...$this->logIdentity,
            'workflow_id' => $this->workflowId,
            'workflow_run_id' => $this->runId,
        ]);
    }

    /**
     * @internal Bound by the Replayer before workflow code starts.
     *
     * @param Closure(): bool $replaying
     * @param Closure(mixed, string, array<array-key, mixed>): void $logSink collects new-code lines
     * @param array<string, string|null> $identity
     */
    public function bindReplayObservation(Closure $replaying, Closure $logSink, array $identity): void
    {
        $this->replaying = $replaying;
        $this->logSink = $logSink;
        $this->logIdentity = $identity;
    }

    /** @internal This replay runs ahead of the workflow task, so it ends at a call that only the task can answer. */
    public function runAheadOfTheTask(): void
    {
        $this->aheadOfTheTask = true;
    }

    /** End a replay that runs ahead of the workflow task. Nothing is thrown into the workflow, which could catch it. */
    private function leaveToTheTask(): void
    {
        if ($this->aheadOfTheTask) {
            WorkflowFiberSuspension::suspend(new LeftToTheTask());
        }
    }

    /**
     * @internal Hand a new-code line to the Replayer, which writes it once the
     * workflow task that ran it is submitted.
     *
     * @param array<array-key, mixed> $context
     */
    public function collectWorkflowLog(mixed $level, string $message, array $context): void
    {
        if ($this->logSink !== null) {
            ($this->logSink)($level, $message, $context);
        }
    }

    /**
     * The schedule fire that started this run, or null for a run no schedule started.
     * It comes from recorded history, so it is identical on every replay.
     */
    public function scheduleOrigin(): ?ScheduleOrigin
    {
        foreach ($this->history as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) !== 'ScheduleTriggered') {
                continue;
            }
            $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];
            $scheduleId = $payload['schedule_id'] ?? null;
            if (!is_string($scheduleId) || $scheduleId === '') {
                return null;
            }
            $occurrence = $payload['occurrence_time'] ?? null;
            $trigger = $payload['trigger_number'] ?? null;

            return new ScheduleOrigin(
                $scheduleId,
                is_string($occurrence) ? self::scheduleOccurrence($occurrence) : null,
                is_int($trigger) && $trigger > 0 ? $trigger : null,
            );
        }

        return null;
    }

    private static function scheduleOccurrence(string $value): ?DateTimeImmutable
    {
        try {
            return new DateTimeImmutable($value);
        } catch (\Exception) {
            return null;
        }
    }

    public const MESSAGE_STREAM_SIGNAL = '__durable_workflow_message_stream';

    public const MESSAGE_STREAM_SCHEMA = 'durable-workflow.v2.message-stream.message';

    public const MESSAGE_STREAM_CURSOR_SCHEMA = 'durable-workflow.v2.message-stream.cursor';

    public const MAX_PARALLEL_OPERATIONS = 1000;

    /** @var array<int, true>|null */
    private ?array $conditionInputReceipts = null;

    private ?HistoryPayloadTypeMismatch $historyPayloadFault = null;

    /**
     * @internal Limit only a condition predicate's observations to the applied input prefix.
     * @param array<int, true> $receipts
     * @param Closure(): bool $predicate
     */
    public function withConditionInputReceipts(array $receipts, Closure $predicate): bool
    {
        $previous = $this->conditionInputReceipts;
        $this->conditionInputReceipts = $receipts;
        try {
            return $predicate();
        } finally {
            $this->conditionInputReceipts = $previous;
        }
    }

    /**
     * Call a registered service through a durable workflow command, without HTTP in workflow code.
     * The default waits for completion. Set wait_for=accepted to receive the original acceptance.
     *
     * @param array<string, mixed>|ServiceOperationOptions $options
     */
    public function serviceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        mixed $request = null,
        array|ServiceOperationOptions $options = [],
    ): ServiceOperationResult {
        $this->assertActiveFiber();
        if ($this->isCapturing() || $this->cancellationScopeId !== 'root') {
            $this->refuse(new WorkflowClaimAborted('service_operation_authoring_not_supported: call sequentially outside cancellation scopes and operation groups.'));
        }
        $options = $options instanceof ServiceOperationOptions ? $options->toArray() : $options;
        $ordinal = $this->serviceOperationOrdinal++;
        $options['idempotency_key'] ??= 'php-service-operation:'.hash('sha256', $this->codec->encode([
            $this->workflowId, $this->runId, $ordinal,
            $endpointName, $serviceName, $operationName, $request,
        ]));
        $result = $this->suspend(WorkflowCommand::serviceOperation(
            $endpointName, $serviceName, $operationName, $request,
            $options,
        ));
        if (!$result instanceof ServiceOperationResult) {
            $this->refuse(new WorkflowClaimAborted('service_operation_result_missing: the original call has no recorded outcome.'));
        }

        return $result;
    }

    private const MIN_VERSION = -2_147_483_648;

    private const MAX_VERSION = 2_147_483_647;

    /** @var Fiber<mixed, mixed, mixed, mixed>|null */
    private readonly ?Fiber $execution;

    private int $conditionWaitOccurrences = 0;

    private int $workflowStreamCommandOrdinal = 0;
    private int $serviceOperationOrdinal = 0;

    private int $cancellationShieldDepth = 0;

    /** @var array<string, int> Shields that were running when each active scope opened, outermost scope first. */
    private array $scopeShieldDepths = [];

    private string $cancellationScopeId = 'root';

    private ?string $deliveredCancellationRequestId = null;

    private ?CancellationContext $deliveredCancellationContext = null;

    /** @var array<string, ScopedCancellationContext> */
    private array $deliveredScopeCancellations = [];

    /**
     * A scope cancellation delivered at an await that returned an Abandon activity's earlier outcome
     * (durable-workflow/server#1808), raised once at the next call in any scope the delivery reached.
     *
     * @var array{cancelled: WorkflowCancelled, scopes: array<string, true>}|null
     */
    private ?array $pendingScopeCancellation = null;

    /** How many steps ended at once in a cancelled scope since the last recorded step. */
    private int $endedSteps = 0;

    private ?CancellationReplayClock $cancellationReplayClock = null;

    /** @var list<list<DeferredWorkflowOperation|ParallelWorkflowCommand>> */
    private array $captureFrames = [];
    /** @var array<int, array{DeferredWorkflowOperation, array{function?: string, file?: string, line?: int}}> */
    private array $unusedSteps = [];

    /** @var array<string, list<MessageStreamMessage>> */
    private array $messageStreamMessages = [];

    /** @var array<string, int> */
    private array $messageStreamCursors = [];

    /** @var array<string, int> */
    private array $messageStreamWaits = [];
    /** @var array<string, int|string>|null */
    private ?array $selectionChildAwait = null;

    /** @var (Closure(): bool)|null true while recorded steps remain to be replayed */
    private ?Closure $replaying = null;

    private bool $aheadOfTheTask = false;

    /** @var (Closure(mixed, string, array<array-key, mixed>): void)|null */
    private ?Closure $logSink = null;

    /** @var array<string, string|null> */
    private array $logIdentity = [];

    /**
     * @param list<array<string, mixed>> $history
     * @param Fiber<mixed, mixed, mixed, mixed>|null $execution
     * @param list<string> $localActivityCancellationPolicies
     */
    public function __construct(
        public readonly string $workflowId,
        public readonly string $runId,
        private readonly array $history,
        private readonly PayloadCodec $codec,
        private readonly bool $cancellationRequested = false,
        ?Fiber $execution = null,
        private readonly ?string $workflowCommandId = null,
        private readonly ?Closure $localActivityExecutor = null,
        private readonly bool $prepareLocalActivities = false,
        private readonly bool $prepareLocalActivityGroups = false,
        private readonly array $localActivityCancellationPolicies = [],
        private readonly bool $allowCancellationScopeAuthoring = false,
        private bool $hasAuthoredCancellationScopes = false,
        private readonly bool $allowScopedPreparedLocalActivities = false,
        private readonly ?BusinessReplayClock $businessReplayClock = null,
        private readonly ?AppliedSignals $appliedSignals = null,
        private readonly bool $allowContinueAsNewTargetBuild = false,
        private readonly ?PayloadProtection $payloadProtection = null,
        private readonly string $payloadNamespace = 'default',
        private readonly ?CancellationScopeCapability $cancellationScopeCapability = null,
        private readonly ?HistoryBudget $taskHistoryBudget = null,
    ) {
        $this->execution = $execution;
        $this->loadMessageStreamMessages();
    }

    /**
     * Run $body inside a new cancellation scope and return its result.
     *
     * Activities, timers and child workflows started while $body runs belong
     * to the scope, including deferred operations that are awaited after it
     * returns. $body receives the {@see CancellationScope}; its cancel()
     * requests the scope's cancellation without stopping the workflow. At the
     * next await inside the scope, the Server fences the scope's activities and
     * timers, asks its children to cancel under their cancellation_policy, and
     * the await throws {@see \DurableWorkflow\Exception\WorkflowCancelled}.
     * Catch it outside the scope to continue. Scopes nest. A scope opened with
     * $shieldParent stays out of its parent's and the run's cancellation. So
     * does a scope opened inside a {@see cancellationShield()} that began in the
     * same parent; its own cancel() still reaches it.
     *
     * Needs a Server that advertises `cancellation_scopes` version 1 and a
     * worker that enables cooperative cancellation. Otherwise the workflow
     * task fails with `cancellation_scope_execution_not_supported` and nothing
     * is recorded. A member kind or cancellation_policy the Server's
     * `cancellation_scopes` does not list cannot join a scope: condition waits
     * need Native 3.63.0 and activities with the Abandon policy Native 3.67.0.
     *
     * The scope's delivery leaves an Abandon activity running. Awaiting it returns
     * its outcome when history records that outcome before the delivery, and the
     * scope's next call raises the cancellation. Otherwise the await raises it.
     *
     * @template T
     * @param callable(CancellationScope): T $body
     * @return T
     */
    public function cancellationScope(callable $body, bool $shieldParent = false): mixed
    {
        $this->assertActiveFiber();
        $this->leaveToTheTask();
        if (!$this->allowCancellationScopeAuthoring) {
            $this->refuse(new WorkflowClaimAborted('cancellation_scope_execution_not_supported: cancellation scopes need a Server that '
                .'advertises cancellation_scopes version 1 and a worker that enables cooperative cancellation.'));
        }
        $this->raisePendingScopeCancellation();
        if ($this->isCapturing()) {
            $this->refuse(new WorkflowClaimAborted('cancellation_scope_opening_inside_group_not_supported: open the scope before capturing its operations.'));
        }
        $author = $this->cancellationScopeId;
        $parent = $this->stepScope();
        $scopeId = $this->suspend(new WorkflowCommand('open_cancellation_scope', 'cancellation_scope', [
            'parent_scope_id' => $parent, 'shield_parent' => $shieldParent || $this->isShieldedFrom($parent),
            // Only the call's own argument must match history: earlier workers recorded it without the shield around it.
            'authored_shield_parent' => $shieldParent,
        ]));
        if (!is_string($scopeId) || $scopeId === '' || $scopeId === 'root') {
            $this->refuse(new WorkflowClaimAborted('Scope body requires its original canonical opening identity.'));
        }
        $this->cancellationScopeId = $scopeId;
        $this->hasAuthoredCancellationScopes = true;
        $this->scopeShieldDepths[$scopeId] = $this->cancellationShieldDepth;
        try {
            return $body(new CancellationScope($this, $scopeId, $parent, $shieldParent));
        } finally {
            $this->cancellationScopeId = $author;
            unset($this->scopeShieldDepths[$scopeId]);
        }
    }

    /** @internal Called by CancellationScope::cancel(). */
    public function requestScopeCancellation(CancellationScope $scope, ?string $reason, ?int $cleanupTimeoutSeconds): void
    {
        $this->assertActiveFiber();
        if (!$scope->belongsTo($this)) {
            throw new LogicException('A cancellation scope can only be cancelled by the workflow execution that opened it.');
        }
        if ($this->cancellationScopeCapability === null) {
            $this->refuse(new WorkflowClaimAborted('cancellation_scope_execution_not_supported: cancelling a scope needs a Server that '
                .'advertises cancellation_scopes version 1.'));
        }
        if ($this->isCapturing()) {
            throw new LogicException('CancellationScope::cancel() cannot run inside an all(), parallel() or select() group.');
        }
        $this->suspend(WorkflowCommand::requestScopeCancellation($scope->id, $reason, $cleanupTimeoutSeconds));
    }

    public function messageStream(string $name): MessageStream
    {
        if (!preg_match('/^[A-Za-z0-9._:-]{1,128}$/', $name)) {
            throw new \InvalidArgumentException(
                'Message stream names must contain 1-128 letters, numbers, periods, underscores, colons, or hyphens.',
            );
        }

        return new MessageStream($this, $name);
    }

    public function hasPendingMessageStreamMessages(string $name): bool
    {
        return ($this->messageStreamMessages[$name] ?? []) !== [];
    }

    public function messageStreamCursor(string $name): int
    {
        return $this->messageStreamCursors[$name] ?? 0;
    }

    public function recordMessageStreamWait(string $name, int $afterPosition): void
    {
        $this->messageStreamWaits[$name] = $afterPosition;
    }

    /** @return list<MessageStreamMessage> */
    public function consumeMessageStreamMessages(string $name, int $maxItems): array
    {
        $queue = $this->messageStreamMessages[$name] ?? [];
        $batch = array_slice($queue, 0, $maxItems);
        $this->messageStreamMessages[$name] = array_slice($queue, count($batch));
        unset($this->messageStreamWaits[$name]);

        if ($batch !== []) {
            $last = $batch[array_key_last($batch)];
            $this->messageStreamCursors[$name] = $last->position;
        }

        return $batch;
    }

    /** @return list<array{stream_name: string, through_position: int}> */
    public function messageStreamCursorAcknowledgements(): array
    {
        ksort($this->messageStreamCursors);

        return array_map(
            static fn (string $name, int $position): array => [
                'stream_name' => $name,
                'through_position' => $position,
            ],
            array_keys($this->messageStreamCursors),
            array_values($this->messageStreamCursors),
        );
    }

    /** @return list<array{stream_name: string, after_position: int}> */
    public function messageStreamPendingWaits(): array
    {
        ksort($this->messageStreamWaits);

        return array_map(
            static fn (string $name, int $position): array => [
                'stream_name' => $name,
                'after_position' => $position,
            ],
            array_keys($this->messageStreamWaits),
            array_values($this->messageStreamWaits),
        );
    }

    /**
     * @internal
     * @param array<string, int|string> $handle
     */
    public function rememberSelectionChildAwait(array $handle): void
    {
        $this->selectionChildAwait = $handle;
    }

    /**
     * @internal
     * @return array<string, int|string>|null
     */
    public function selectionChildAwait(): ?array
    {
        return $this->selectionChildAwait;
    }

    /**
     * Append a replay-safe batch to a named run-scoped Workflow Stream.
     *
     * @param list<WorkflowStreamAppendItem> $items
     */
    public function appendWorkflowStream(
        string $streamName,
        array $items,
        ?int $maxPendingItems = null,
    ): void {
        $ordinal = $this->workflowStreamCommandOrdinal++;
        $identity = $this->workflowCommandId ?: $this->runId;
        $wireItems = [];
        foreach ($items as $index => $item) {
            $wireItems[] = $item->toWire(
                $this->codec,
                sprintf('dw-stream:%s:%d:%d', $identity, $ordinal, $index),
            );
        }

        $this->suspend(WorkflowCommand::workflowStream(array_filter([
            'operation' => 'append',
            'stream_name' => $streamName,
            'command_identity' => $identity,
            'command_ordinal' => $ordinal,
            'items' => $wireItems,
            'max_pending_items' => $maxPendingItems,
        ], static fn (mixed $value): bool => $value !== null)));
    }

    public function closeWorkflowStream(
        string $streamName,
        ?int $retentionSeconds = null,
    ): void {
        $this->finishWorkflowStream($streamName, null, $retentionSeconds);
    }

    public function errorWorkflowStream(
        string $streamName,
        string $errorReason,
        ?int $retentionSeconds = null,
    ): void {
        $this->finishWorkflowStream($streamName, $errorReason, $retentionSeconds);
    }

    /**
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     */
    public function activity(
        string $activityType,
        array $arguments = [],
        array $options = [],
        ?ActivityResultKind $resultKind = null,
    ): mixed {
        $operation = $this->used($this->deferActivity($activityType, $arguments, $options, $resultKind));
        if ($this->isCapturing()) {
            $this->capture($operation);

            return $operation;
        }

        return $this->suspend($operation->command);
    }

    /**
     * Execute a registered activity in this workflow worker and record its outcome durably.
     *
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     */
    public function localActivity(string $activityType, array $arguments = [], array $options = []): mixed
    {
        $this->assertActiveFiber();
        $this->leaveToTheTask();
        if (isset($this->deliveredScopeCancellations[$this->cancellationScopeId]) && !$this->isShieldedFrom($this->cancellationScopeId)) {
            $this->stepScope();
        }
        $deliveredScope = isset($this->deliveredScopeCancellations[$this->cancellationScopeId])
            || ($this->cancellationScopeId === 'root' && $this->deliveredCancellationContext !== null);
        if ($this->hasAuthoredCancellationScopes && (!$this->prepareLocalActivities
            || ($deliveredScope ? !$this->isShieldedFrom($this->cancellationScopeId)
                : (!$this->allowScopedPreparedLocalActivities || $this->isCapturing())))) {
            // A local activity from before the first scope is only replayed. It needs no supervision.
            WorkflowFiberSuspension::suspend(new RefusedStep(new WorkflowClaimAborted(
                'cancellation_scope_local_activity_not_supported: this PHP worker has not qualified selective callback supervision.',
            ), $activityType));
        }
        if ($this->prepareLocalActivities && $this->isCapturing() && !$this->prepareLocalActivityGroups) {
            $this->refuse(new WorkflowClaimAborted(
                'prepared_local_parallel_admission_unavailable: the installed prepared-local contract cannot atomically admit this group.',
            ));
        }
        if ($this->localActivityExecutor === null) {
            $this->refuse(new WorkflowClaimAborted('This worker explicitly refuses local activity execution.'));
        }
        foreach (['connection', 'queue', 'worker_session', 'schedule_to_start_timeout'] as $field) {
            if (array_key_exists($field, $options)) {
                throw new \InvalidArgumentException("Local activities do not accept {$field} routing options.");
            }
        }

        $command = WorkflowCommand::localActivity(
            $activityType,
            $arguments,
            $options,
            $this->localActivityExecutor,
            prepared: $this->prepareLocalActivities,
        );
        $command = $this->withCancellationScope($command);
        if (array_key_exists('cancellation_policy', $command->attributes)
            && !in_array($command->attributes['cancellation_policy'], $this->localActivityCancellationPolicies, true)) {
            $this->refuse(new WorkflowClaimAborted('prepared_local_activity_cancellation_policy_not_supported: requested '.$command->attributes['cancellation_policy']
                .', installed policies '.($this->localActivityCancellationPolicies === [] ? 'none' : implode(', ', $this->localActivityCancellationPolicies))
                .'. A negotiated original claim requires prepared_local_activity_cancellation_policies.'));
        }
        if ($this->prepareLocalActivities && $this->isCapturing()) {
            $operation = new DeferredWorkflowOperation($command->preparePayloads($this->codec));
            $this->capture($operation);

            return $operation;
        }

        return $this->suspend($command);
    }

    /** Create an isolated deterministic saga for activity compensation. */
    public function saga(): Saga
    {
        $this->assertActiveFiber();

        return new Saga($this);
    }

    /**
     * Start a durable timer and suspend until it fires.
     *
     * Accepts int or float seconds, a duration string such as "30 minutes" or "1h 30m", or a
     * DateInterval or CarbonInterval. Every form rounds up to whole seconds once, so equivalent
     * values record identical history.
     *
     * @throws \InvalidArgumentException when a string or interval is unparseable or negative
     */
    public function sleep(int|float|string|\DateInterval $seconds): void
    {
        $operation = $this->used($this->deferTimer($seconds));
        if ($this->isCapturing()) {
            $this->capture($operation);

            return;
        }

        $this->suspend($operation->command);
    }

    /**
     * Suspend until the deterministic predicate is satisfied or its durable timeout elapses.
     *
     * The result is true only when the condition was satisfied and false only when it timed out.
     * Give repeated or otherwise ambiguous waits a stable key so replay can identify them.
     * The timeout accepts int or float seconds, a duration string such as "30 minutes", or a
     * DateInterval or CarbonInterval, and rounds up to whole seconds.
     *
     * @param callable(): bool $predicate
     * @throws \InvalidArgumentException when a string or interval timeout is unparseable or negative
     */
    public function waitCondition(
        callable $predicate,
        ?string $key = null,
        int|float|string|\DateInterval|null $timeout = null,
    ): bool {
        $operation = $this->used($this->deferCondition($predicate, $key, $timeout));
        if ($this->isCapturing()) {
            $this->capture($operation);

            return false;
        }

        return (bool) $this->suspend($operation->command);
    }

    /**
     * Prepare a deterministic condition or signal-derived wait for a durable group.
     *
     * @throws \InvalidArgumentException when a string or interval timeout is unparseable or negative
     * @phpstan-pure Preparing a step starts nothing, so PHPStan reports a call whose result is unused.
     */
    public function deferCondition(
        callable $predicate,
        ?string $key = null,
        int|float|string|\DateInterval|null $timeout = null,
    ): DeferredWorkflowOperation {
        $this->assertActiveFiber();
        $condition = Closure::fromCallable($predicate);
        $timeoutSeconds = match (true) {
            $timeout === null => null,
            is_int($timeout), is_float($timeout) => max(0, (int) ceil($timeout)),
            default => WorkflowDuration::seconds($timeout, 'condition wait timeout'),
        };

        // One authored call is one logical wait. The ordinal follows deterministic
        // workflow code, so every replay and every physical reopen of this call
        // sends the same id, which lets the Server recognize a repeated open.
        $occurrenceId = 'php:condition-wait:'.$this->conditionWaitOccurrences++;

        return $this->prepared(new DeferredWorkflowOperation($this->withCancellationScope(WorkflowCommand::conditionWait(
            $condition,
            self::conditionKey($key),
            ConditionWaitDefinition::fingerprint($condition),
            $timeoutSeconds,
            $occurrenceId,
        ))));
    }

    /**
     * Use the workflow_id option to name the child instance when the runtime advertises
     * child_workflow_explicit_id. Omitting it leaves the ID to the runtime.
     *
     * $resultKind declares the child's result kind. A recorded result of
     * another kind faults the workflow task at its ChildRunCompleted sequence
     * with payload_type_mismatch, before workflow code sees it; the run stays
     * open until a worker with a compatible declaration replays it.
     *
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     */
    public function childWorkflow(
        string $workflowType,
        array $arguments = [],
        array $options = [],
        ?ActivityResultKind $resultKind = null,
    ): mixed {
        $operation = $this->used($this->deferChildWorkflow($workflowType, $arguments, $options, $resultKind));
        if ($this->isCapturing()) {
            $this->capture($operation);

            return $operation;
        }

        return $this->suspend($operation->command);
    }

    /**
     * Start a child workflow and return a handle once its start is committed.
     *
     * The current turn ends after the start command. The runtime commits
     * ChildWorkflowScheduled and ChildRunStarted and gives the parent a fresh
     * turn, so the handle's identity comes from canonical history while the
     * child keeps running. Call await() on the handle for the child's result.
     * Requires a runtime that advertises child_workflow_start_turn; the worker
     * refuses the start before submitting it otherwise. Not available inside
     * all()/parallel() groups.
     *
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options the same options as childWorkflow()
     */
    public function startChildWorkflow(string $workflowType, array $arguments = [], array $options = []): ChildWorkflowHandle
    {
        $this->assertActiveFiber();
        if ($this->isCapturing()) {
            throw new LogicException('startChildWorkflow() cannot run inside an all() or parallel() group. Use deferChildWorkflow() there.');
        }
        $command = $this->withCancellationScope(
            WorkflowCommand::childWorkflow($workflowType, $arguments, $options)->withAttributes(['await' => 'started']),
        );
        $handle = $this->suspend($command);
        if (!$handle instanceof ChildWorkflowHandle) {
            throw new LogicException('A started child workflow must resume with its committed handle.');
        }

        return $handle;
    }

    /**
     * Signal another workflow in this namespace and return the recorded outcome.
     *
     * The signal is a durable workflow command: the runtime records it in this
     * run's history, delivers it in the same transaction and records the
     * outcome beside it, then gives this workflow a new turn. Replay returns
     * the recorded result and never sends the signal again. Without $runId the
     * signal goes to the target instance's current run.
     *
     * A target that is missing, closed or refuses the signal is a returned
     * outcome (target_not_found, target_closed or rejected, with a reason), not
     * an exception, the same way the runtime records it. Check delivered().
     *
     * Requires a runtime that advertises signal_external_workflow; the worker
     * refuses the command before submitting it otherwise. Not available inside
     * all()/parallel()/select() groups, and not a cancellation scope member.
     *
     * @param list<mixed> $arguments
     * @throws \DurableWorkflow\Exception\InvalidSignalName before any command when the Server would refuse the name
     *         (blank, a control character, over 191 characters or over 255 bytes)
     */
    public function signalExternalWorkflow(
        string $workflowId,
        string $signalName,
        array $arguments = [],
        ?string $runId = null,
    ): ExternalSignalResult {
        $this->assertActiveFiber();
        if ($this->isCapturing()) {
            throw new LogicException('signalExternalWorkflow() cannot run inside an all(), parallel() or select() group.');
        }
        $result = $this->suspend(WorkflowCommand::signalExternalWorkflow($workflowId, $signalName, $arguments, $runId));
        if (!$result instanceof ExternalSignalResult) {
            throw new LogicException('A signal to another workflow must resume with its recorded outcome.');
        }

        return $result;
    }

    /** @internal Called by ChildWorkflowHandle::await(). */
    public function awaitChildWorkflow(ChildWorkflowHandle $handle, ?ActivityResultKind $resultKind = null): mixed
    {
        $this->assertActiveFiber();
        $handle->assertOwner($this);
        if ($this->isCapturing()) {
            throw new LogicException('A child workflow handle cannot be awaited inside an all() or parallel() group.');
        }

        return $this->suspend(WorkflowCommand::awaitChildWorkflow($handle->sequence, $resultKind));
    }

    /**
     * Prepare an activity without scheduling it until an all/parallel barrier is reached.
     *
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     * @phpstan-pure Preparing a step starts nothing, so PHPStan reports a call whose result is unused.
     */
    public function deferActivity(
        string $activityType,
        array $arguments = [],
        array $options = [],
        ?ActivityResultKind $resultKind = null,
    ): DeferredWorkflowOperation {
        $this->assertActiveFiber();

        $command = $this->withCancellationScope(WorkflowCommand::activity($activityType, $arguments, $options, $resultKind));

        return $this->prepared(new DeferredWorkflowOperation($command->preparePayloads($this->codec)));
    }

    /**
     * Prepare a durable timer for an all/parallel barrier.
     *
     * Accepts the same int, float, string and interval durations as sleep().
     *
     * @throws \InvalidArgumentException when a string or interval is unparseable or negative
     * @phpstan-pure Preparing a step starts nothing, so PHPStan reports a call whose result is unused.
     */
    public function deferTimer(int|float|string|\DateInterval $seconds): DeferredWorkflowOperation
    {
        $this->assertActiveFiber();
        $seconds = is_int($seconds) || is_float($seconds)
            ? (int) ceil($seconds)
            : WorkflowDuration::seconds($seconds, 'timer');

        return $this->prepared(new DeferredWorkflowOperation($this->withCancellationScope(WorkflowCommand::timer($seconds))));
    }

    /**
     * Prepare a child workflow without starting it until an all/parallel barrier is reached.
     *
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     * @phpstan-pure Preparing a step starts nothing, so PHPStan reports a call whose result is unused.
     */
    public function deferChildWorkflow(
        string $workflowType,
        array $arguments = [],
        array $options = [],
        ?ActivityResultKind $resultKind = null,
    ): DeferredWorkflowOperation {
        $this->assertActiveFiber();

        $command = $this->withCancellationScope(WorkflowCommand::childWorkflow($workflowType, $arguments, $options, $resultKind));

        return $this->prepared(new DeferredWorkflowOperation($command->preparePayloads($this->codec)));
    }

    /**
     * Schedule every deferred leaf, then return results in declaration order.
     *
     * Closures are captured without suspending, so ordinary activity(), childWorkflow(),
     * and sleep() calls remain straight-line. Nested all()/parallel() calls preserve their
     * result shape. The default raises the first durable failure and leaves siblings running.
     * Explicit policies require a Worker registered for that policy.
     *
     * @param iterable<int, callable(): mixed|DeferredWorkflowOperation> $operations
     * @return list<mixed>
     */
    public function all(iterable $operations, ?string $failurePolicy = null): array
    {
        $this->assertActiveFiber();
        $resolved = [];
        foreach ($operations as $operation) {
            $resolved[] = is_callable($operation)
                ? $this->captureOperation($operation)
                : $this->assertDeferredOperation($operation);
        }

        $group = new ParallelWorkflowCommand($resolved, failurePolicy: $failurePolicy);
        if ($group->leafCount() > self::MAX_PARALLEL_OPERATIONS) {
            throw new LogicException(sprintf(
                'WorkflowContext::all() fan-out of %d exceeds the deterministic limit of %d operations.',
                $group->leafCount(),
                self::MAX_PARALLEL_OPERATIONS,
            ));
        }

        if ($this->isCapturing()) {
            if ($group->leafCount() === 0) {
                throw new LogicException(
                    'WorkflowContext::all() does not allow an empty nested barrier because replay cannot identify it.',
                );
            }
            $this->capture($group);

            return [];
        }
        if ($group->leafCount() === 0) {
            return [];
        }

        /** @var list<mixed> */
        return $this->suspend($group);
    }

    /**
     * Alias for {@see self::all()}.
     *
     * @param iterable<int, callable(): mixed|DeferredWorkflowOperation> $operations
     * @return list<mixed>
     */
    public function parallel(iterable $operations, ?string $failurePolicy = null): array
    {
        return $this->all($operations, $failurePolicy);
    }

    /**
     * Schedule every durable member and resume with the first committed winner.
     * Non-winning operations continue and remain available through durable handles.
     *
     * A condition that is already true when select() begins wins at once, the first one in the list if there
     * are several, and select() starts no member. Awaiting the handle of such a member starts it.
     *
     * @param iterable<int|string, callable(): mixed|DeferredWorkflowOperation|ParallelWorkflowCommand> $operations
     */
    public function select(iterable $operations): SelectionResult
    {
        $this->assertActiveFiber();
        if ($this->isCapturing()) {
            throw new LogicException('WorkflowContext::select() cannot be nested inside another durable group.');
        }

        $resolved = (function () use ($operations): \Generator {
            foreach ($operations as $key => $operation) {
                yield $key => (is_callable($operation)
                    ? $this->captureOperation($operation)
                    : $this->assertDeferredOperation($operation));
            }
        })();

        $group = new ParallelWorkflowCommand($resolved, 'select');
        if ($group->leafCount() > self::MAX_PARALLEL_OPERATIONS) {
            throw new LogicException(sprintf(
                'WorkflowContext::select() fan-out of %d exceeds the deterministic limit of %d operations.',
                $group->leafCount(),
                self::MAX_PARALLEL_OPERATIONS,
            ));
        }

        /** @var SelectionResult */
        return $this->suspend($group);
    }

    /** @internal Start a select() member that was not started, because another one had already won. */
    public function startAfterSelection(DeferredWorkflowOperation|ParallelWorkflowCommand $operation): mixed
    {
        if ($operation instanceof ParallelWorkflowCommand) {
            return $this->suspend($operation);
        }
        $command = $operation->command;
        if ($command->type === 'open_condition_wait') {
            // The IDs of condition waits grow in the order in which they're opened.
            $command = $command->withAttributes(['condition_wait_occurrence_id' => 'php:condition-wait:'.$this->conditionWaitOccurrences++]);
        }

        return $this->suspend($command);
    }

    /** @param callable(): mixed $operation */
    public function sideEffect(callable $operation): mixed
    {
        return $this->suspend(WorkflowCommand::sideEffect($operation));
    }

    /**
     * The run's history budget, the same on every replay (sdk-php#754).
     *
     * The first execution reads the Server's figures for the workflow task it runs in: the event count,
     * serialized size and fan-out of the run's history when that task began, and the pressure they put
     * it under. The reading is recorded in history as a side effect, so a replay returns the recorded
     * value rather than the history's later size, and a loop that continues as new on
     * `continueAsNewRecommended` or `pressure` decides the same way every time. Each call records one
     * event and follows sideEffect()'s rules, including leaving replayNow() unavailable until the next
     * boundary. Native recommends continue-as-new at 10,000 events, 5 MiB or a fan-out of 200 by
     * default, and warns from 8,000 events, 4 MiB or 160.
     */
    public function historyBudget(): HistoryBudget
    {
        $budget = $this->taskHistoryBudget ?? HistoryBudget::fromTask([], $this->history);

        return HistoryBudget::fromRecord($this->sideEffect(static fn (): array => $budget->toRecord()));
    }

    /**
     * Select the newest supported version for a change, or replay its recorded decision.
     */
    public function getVersion(string $changeId, int $minSupported, int $maxSupported): int
    {
        $result = $this->version($changeId, $minSupported, $maxSupported, 'version');

        return (int) $result;
    }

    /** Record or replay the standard -1 (legacy) / 1 (patched) decision. */
    public function patched(string $changeId): bool
    {
        return $this->version($changeId, -1, 1, 'patched') === true;
    }

    /** Keep a patch marker alive after the legacy branch has been removed. */
    public function deprecatePatch(string $changeId): void
    {
        $this->version($changeId, -1, 1, 'deprecate_patch');
    }

    /** @param list<mixed> $arguments */
    public function continueAsNew(
        array $arguments = [],
        ?string $workflowType = null,
        ?string $taskQueue = null,
        ?ContinueAsNewTargetBuild $targetBuild = null,
    ): never {
        $this->assertActiveFiber();
        if ($targetBuild !== null && !$this->allowContinueAsNewTargetBuild) {
            $this->leaveToTheTask();
            $this->refuse(new WorkflowClaimDeferred('unsupported_target_build: the Server did not advertise continue-as-new build selection for this worker session.'));
        }

        $this->suspend(WorkflowCommand::continueAsNew($arguments, $workflowType, $taskQueue, $targetBuild));

        throw new LogicException('A continue-as-new command cannot resume the current workflow execution.');
    }

    /**
     * Explicit types bind replay to the complete type identity of non-deleted
     * attributes. Omit the map to retain the existing value-only API.
     *
     * @param array<string, mixed> $attributes
     * @param array<string, string>|null $attributeTypes
     */
    public function upsertSearchAttributes(array $attributes, ?array $attributeTypes = null): void
    {
        $this->suspend(WorkflowCommand::upsertSearchAttributes($attributes, $attributeTypes));
    }

    /**
     * Merge non-indexed workflow memo metadata. Null removes a key; all other
     * Avro values replace that key while unrelated memo entries are preserved.
     *
     * @param array<string, mixed> $entries
     */
    public function upsertMemo(array $entries): void
    {
        $this->suspend(WorkflowCommand::upsertMemo($entries));
    }

    public function isCancellationRequested(): bool
    {
        return $this->cancellationRequested || $this->deliveredCancellationRequestId !== null
            || isset($this->deliveredScopeCancellations[$this->cancellationScopeId]);
    }

    public function throwIfCancellationRequested(): void
    {
        if ($this->isCancellationRequested() && !$this->isCancellationShielded()) {
            $context = $this->cancellationContext();
            throw TimeoutCleanup::delivered(WorkflowCancelled::forContext($context->requestId ?? $this->deliveredCancellationRequestId, $context));
        }
        $scope = $this->deliveredScopeCancellations[$this->cancellationScopeId] ?? null;
        if ($scope !== null && !$this->isShieldedFrom($this->cancellationScopeId)) {
            throw WorkflowCancelled::forContext($scope->requestId, $scope);
        }
    }

    /** The original context becomes visible at its committed authored boundary. */
    public function cancellationContext(): CancellationContext|ScopedCancellationContext|null
    {
        $scope = $this->deliveredScopeCancellations[$this->cancellationScopeId] ?? null;
        if ($scope !== null && $this->scopeShieldDepths[$this->cancellationScopeId] > 0) {
            // A scope that the run's cleanup opened and cancelled.
            return $scope;
        }

        return $this->deliveredCancellationContext ?? $scope;
    }

    /** @internal Immediate authored address, retained while its body unwinds. */
    public function currentCancellationScopeId(): string
    {
        return $this->cancellationScopeId;
    }

    /** @internal Retained contexts share the clock of consumed blocking history. */
    public function hasDeliveredCancellation(): bool
    {
        return $this->deliveredCancellationRequestId !== null || $this->deliveredScopeCancellations !== [];
    }

    /**
     * Hold back every cancellation from outside $cleanup until it returns: the
     * run's, and that of a scope around the shield. A scope that $cleanup opens
     * can still be cancelled by its own cancel(). Cleanup after a delivery needs
     * a shield too.
     * Server still owns the original cleanup deadline and task lease.
     *
     * @template TResult
     * @param callable(): TResult $cleanup
     * @return TResult
     */
    public function cancellationShield(callable $cleanup): mixed
    {
        $this->assertActiveFiber();
        ++$this->cancellationShieldDepth;
        try {
            return $cleanup();
        } finally {
            --$this->cancellationShieldDepth;
        }
    }

    /** @internal Whether a shield holds back the run's cancellation here. */
    public function isCancellationShielded(): bool
    {
        return $this->cancellationShieldDepth > 0;
    }

    /** @internal Whether a shield that began inside this active scope holds back the cancellation requested for it. */
    public function isShieldedFrom(string $scopeId): bool
    {
        return $this->cancellationShieldDepth > ($this->scopeShieldDepths[$scopeId] ?? 0);
    }

    /** @internal The outermost active scope whose own cancellation reaches this call, or null inside its innermost scope's shield. */
    public function outermostReachableScopeId(): ?string
    {
        if ($this->cancellationShieldDepth === 0) {
            return 'root';
        }
        foreach ($this->scopeShieldDepths as $scopeId => $depth) {
            if ($depth === $this->cancellationShieldDepth) {
                return (string) $scopeId;
            }
        }

        return null;
    }

    /** @internal Only a verified committed subtree marker can supply these contexts.
     * @param array<string, ScopedCancellationContext> $contexts
     * @param array<string, array<string, string>> $cleanupSnapshots
     */
    public function deliveredScopeCascade(array $contexts, array $cleanupSnapshots): WorkflowCancelled
    {
        $active = $contexts[$this->cancellationScopeId] ?? null;
        if (!$active instanceof ScopedCancellationContext) {
            throw new LogicException('Committed subtree delivery must include the active authored scope.');
        }
        $clock = $this->cancellationClock();
        foreach ($contexts as $scopeId => $context) {
            if ($context->scopeId !== $scopeId || $context->workflowRunId !== $this->runId
                || $context->workflowInstanceId !== $this->workflowId
                || $context->rootContext->toArray() !== $active->rootContext->toArray()) {
                throw new LogicException('Committed subtree delivery changes its original run or root.');
            }
            $snapshot = $cleanupSnapshots[$scopeId] ?? null;
            $ancestor = $snapshot === null ? null : ($contexts[$snapshot['scope_id']] ?? null);
            if ($snapshot === null || $snapshot['operation_scope_id'] !== $scopeId
                || !$ancestor instanceof ScopedCancellationContext || $snapshot['request_id'] !== $ancestor->requestId) {
                throw new LogicException('Committed subtree delivery requires its original cleanup snapshot.');
            }
            $contexts[$scopeId] = $context->withReplayClock($clock, new DateTimeImmutable($snapshot['authority_deadline_at']));
        }
        $error = $this->deliveredCancellation($active->requestId, $contexts[$active->scopeId]);
        foreach ($contexts as $scopeId => $context) {
            if ($scopeId === $active->scopeId) { continue; }
            $this->deliveredScopeCancellations[$scopeId] = $context;
        }

        return $error;
    }

    /**
     * @internal A committed scope delivery landed at an await that returns an Abandon activity's
     * earlier outcome. The next call in any scope the delivery reached raises the cancellation instead.
     *
     * @param list<string> $scopeIds
     */
    public function raiseScopeCancellationAtNextCall(WorkflowCancelled $cancelled, array $scopeIds): void
    {
        if (!isset($this->deliveredScopeCancellations[$this->cancellationScopeId])
            || array_diff($scopeIds, array_keys($this->deliveredScopeCancellations)) !== []) {
            throw new LogicException('Only a committed scope delivery can defer its cancellation.');
        }
        $this->pendingScopeCancellation = ['cancelled' => $cancelled, 'scopes' => array_fill_keys($scopeIds, true)];
    }

    private function raisePendingScopeCancellation(): void
    {
        $pending = $this->pendingScopeCancellation;
        if ($pending !== null && isset($pending['scopes'][$this->cancellationScopeId])
            && !$this->isShieldedFrom($this->deliveredScopeCancellations[$this->cancellationScopeId]->rootScopeId)) {
            $this->pendingScopeCancellation = null;
            throw $pending['cancelled'];
        }
    }

    /** @internal Only a committed delivery marker authorizes this state change. */
    public function deliveredCancellation(string $requestId, CancellationContext|ScopedCancellationContext|null $context = null): WorkflowCancelled
    {
        if ($context instanceof ScopedCancellationContext && ($context->requestId !== $requestId
            || $context->workflowRunId !== $this->runId || $context->workflowInstanceId !== $this->workflowId
            || $context->scopeId !== $this->cancellationScopeId)) {
            throw new LogicException('Committed scope delivery must match its original request and active authored address.');
        }
        if ($context !== null) {
            $context = $context->withReplayClock($this->cancellationClock());
        }
        if ($context instanceof ScopedCancellationContext) {
            $this->deliveredScopeCancellations[$context->scopeId] = $context;
        } else {
            $this->deliveredCancellationRequestId = $requestId;
            $this->deliveredCancellationContext = $context;
        }

        return TimeoutCleanup::delivered(WorkflowCancelled::forContext($requestId, $context));
    }

    /**
     * @internal The deterministic clock a scope's cancellation measures its remaining budget by,
     * for a fenced wait that raises the cancellation after its delivery.
     *
     * @return Closure(): DateTimeImmutable
     */
    public function scopedCancellationClock(): Closure
    {
        return $this->cancellationClock();
    }

    /** @return Closure(): DateTimeImmutable */
    private function cancellationClock(): Closure
    {
        $reference = WeakReference::create($this);

        return static function () use ($reference): DateTimeImmutable {
            $workflow = $reference->get();
            if (!$workflow instanceof self) { throw new LogicException('Cancellation remaining() requires an active workflow.'); }
            $workflow->assertActiveFiber();

            return ($workflow->cancellationReplayClock ??= new CancellationReplayClock())->time();
        };
    }

    /**
     * @internal
     * @param array<string, mixed>|null $event
     */
    public function observeCancellationReplayTime(?array $event): void
    {
        ($this->cancellationReplayClock ??= new CancellationReplayClock())->observe($event);
    }

    /**
     * The arguments of each signal with this name applied to the run, in the
     * order the Server received them.
     *
     * A signal the Server has received but not yet applied is not included:
     * the Server applies signals in message order with updates, when the
     * workflow task that delivers the signal completes, and can still reject
     * one it has not applied (sdk-php#434). The signal the current workflow
     * task delivers is included. Runs recorded before this rule keep their
     * earlier view: the first live call that hides a received signal records
     * the version marker `durable-workflow.sdk-php.signals-applied-only`
     * (see {@see AppliedSignals}).
     *
     * Pass $kind to declare the first argument's value kind, or a map of field
     * name to kind for a first argument that is a record. A recorded signal
     * whose value does not match faults the workflow task at its
     * `SignalReceived` sequence with `payload_type_mismatch`; the run stays open
     * until a worker with a compatible declaration replays it. Workflow code
     * cannot catch that fault.
     *
     * @param ActivityResultKind|array<string, ActivityResultKind>|null $kind
     * @return list<list<mixed>>
     */
    public function signals(string $signalName, ActivityResultKind|array|null $kind = null): array
    {
        return $this->receivedSignals($signalName, $this->appliedSignals, self::argumentBinding($kind));
    }

    /**
     * @param ActivityResultKind|array<string, ActivityResultKind>|null $kind
     * @return list<list<mixed>>
     */
    private function receivedSignals(string $signalName, ?AppliedSignals $applied, ActivityResultKind|array|null $kind = null): array
    {
        $received = [];
        $sequences = [];
        foreach ($this->history as $order => $event) {
            $payload = isset($event['payload']) && is_array($event['payload']) ? $event['payload'] : [];
            if (($event['event_type'] ?? $event['type'] ?? null) === 'SignalReceived'
                && ($payload['signal_name'] ?? null) === $signalName
                && $this->includesConditionReceipt($event)) {
                $received[$order] = $payload;
                $sequences[$order] = is_int($event['sequence'] ?? null) ? $event['sequence'] : null;
            }
        }
        if ($applied !== null && $this->conditionInputReceipts === null) {
            $received = array_intersect_key($received, $applied->select(array_map(
                static fn (array $payload): array => ['event_type' => 'SignalReceived', 'payload' => $payload], $received)));
        }
        $signals = [];
        foreach ($received as $order => $payload) {
            $raw = $payload['value'] ?? $payload['input'] ?? $payload['arguments'] ?? null;
            $signals[] = $this->committedArguments($raw, 'signal_input', 'SignalReceived', $sequences[$order] ?? null, $kind);
        }

        return $signals;
    }

    /**
     * The arguments of each committed update with this name, in history order.
     *
     * $kind declares the expected value as in {@see self::signals()}. A
     * committed update whose value does not match faults the workflow task at
     * its `UpdateAccepted` sequence with `payload_type_mismatch`.
     *
     * @param ActivityResultKind|array<string, ActivityResultKind>|null $kind
     * @return list<list<mixed>>
     */
    public function updates(string $updateName, ActivityResultKind|array|null $kind = null): array
    {
        $kind = self::argumentBinding($kind);
        $updates = [];
        $seen = [];
        foreach ($this->history as $event) {
            if (!in_array($event['event_type'] ?? $event['type'] ?? null, ['UpdateAccepted', 'UpdateApplied'], true)
                || !$this->includesConditionReceipt($event)) {
                continue;
            }
            $payload = isset($event['payload']) && is_array($event['payload']) ? $event['payload'] : [];
            if (($payload['update_name'] ?? null) !== $updateName || !isset($payload['arguments'])) {
                continue;
            }
            $updateId = isset($payload['update_id']) ? (string) $payload['update_id'] : '';
            if ($updateId !== '' && isset($seen[$updateId])) {
                continue;
            }
            if ($updateId !== '') {
                $seen[$updateId] = true;
            }
            $updates[] = $this->committedArguments(
                $payload['arguments'],
                'update_input',
                (string) ($event['event_type'] ?? $event['type']),
                is_int($event['sequence'] ?? null) ? $event['sequence'] : null,
                $kind,
            );
        }

        return $updates;
    }

    /**
     * Decode committed signal or update arguments from history.
     *
     * A payload this worker cannot decode or open, an external object whose
     * bytes differ from its recorded SHA-256, or a value that does not match
     * the declared kind faults the workflow task with payload_type_mismatch at
     * that event's sequence. The fault survives a catch in workflow code, so a
     * compatible worker can resume the run.
     *
     * @param ActivityResultKind|array<string, ActivityResultKind>|null $kind
     * @return list<mixed>
     */
    private function committedArguments(
        mixed $raw,
        string $boundary,
        string $event,
        ?int $sequence,
        ActivityResultKind|array|null $kind = null,
    ): array {
        if (RuntimePayloads::isUnverifiedHistoryPayload($raw)) {
            throw $this->historyPayloadFault ??= new HistoryPayloadTypeMismatch($event, $sequence,
                HistoryPayloadTypeMismatch::EXTERNAL_PAYLOAD_SHA256_MISMATCH);
        }
        try {
            $decoded = $this->payloadProtection !== null
                ? $this->payloadProtection->openEnvelope($raw, new PayloadProtectionContext($this->payloadNamespace, $boundary))
                : ((is_array($raw) || is_string($raw)) ? $this->codec->decodeEnvelope($raw) : null);
        } catch (CodecException|PayloadProtectionException) {
            throw $this->historyPayloadFault ??= new HistoryPayloadTypeMismatch($event, $sequence);
        }

        $arguments = is_array($decoded) && array_is_list($decoded) ? $decoded : [$decoded];
        if ($kind !== null && !self::argumentMatches($arguments, $kind)) {
            throw $this->historyPayloadFault ??= new HistoryPayloadTypeMismatch($event, $sequence,
                HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH);
        }

        return $arguments;
    }

    /**
     * @param ActivityResultKind|array<mixed>|null $kind
     * @return ActivityResultKind|non-empty-array<string, ActivityResultKind>|null
     */
    private static function argumentBinding(ActivityResultKind|array|null $kind): ActivityResultKind|array|null
    {
        if (!is_array($kind)) {
            return $kind;
        }
        if ($kind === []) {
            throw new InvalidArgumentException('A record argument binding names at least one field.');
        }
        foreach ($kind as $field => $fieldKind) {
            if (!is_string($field) || !$fieldKind instanceof ActivityResultKind) {
                throw new InvalidArgumentException('A record argument binding maps field names to ActivityResultKind values.');
            }
        }

        /** @var non-empty-array<string, ActivityResultKind> $kind */
        return $kind;
    }

    /**
     * @param list<mixed> $arguments
     * @param ActivityResultKind|non-empty-array<string, ActivityResultKind> $kind
     */
    private static function argumentMatches(array $arguments, ActivityResultKind|array $kind): bool
    {
        if (!array_key_exists(0, $arguments)) {
            return false;
        }
        $argument = $arguments[0];
        if ($kind instanceof ActivityResultKind) {
            return ActivityResultKind::forValue($argument) === $kind;
        }
        if (ActivityResultKind::forValue($argument) !== ActivityResultKind::Map) {
            return false;
        }
        $record = $argument instanceof AvroMapValue ? $argument->toArray() : $argument;
        foreach ($kind as $field => $fieldKind) {
            if (!array_key_exists($field, $record) || ActivityResultKind::forValue($record[$field]) !== $fieldKind) {
                return false;
            }
        }

        return true;
    }

    /** @internal The committed-history decode fault this replay raised, if any. */
    public function historyPayloadFault(): ?HistoryPayloadTypeMismatch
    {
        return $this->historyPayloadFault;
    }

    /** @param array<string, mixed> $event */
    private function includesConditionReceipt(array $event): bool
    {
        $sequence = $event['sequence'] ?? null;

        return $this->conditionInputReceipts === null
            || (is_int($sequence) && isset($this->conditionInputReceipts[$sequence]));
    }

    private function loadMessageStreamMessages(): void
    {
        $seenPositions = [];
        $seenMessageIds = [];
        // Message streams keep their own cursor over every received message.
        foreach ($this->receivedSignals(self::MESSAGE_STREAM_SIGNAL, null) as $arguments) {
            if (count($arguments) !== 1 || !is_array($arguments[0])) {
                continue;
            }
            $envelope = $arguments[0];
            $streamName = $envelope['stream_name'] ?? null;
            $throughPosition = $envelope['through_position'] ?? null;
            if (($envelope['schema'] ?? null) === self::MESSAGE_STREAM_CURSOR_SCHEMA
                && is_string($streamName)
                && is_int($throughPosition)
                && $throughPosition >= 0) {
                $this->messageStreamCursors[$streamName] = max(
                    $throughPosition,
                    $this->messageStreamCursors[$streamName] ?? 0,
                );
                $this->messageStreamMessages[$streamName] = array_values(array_filter(
                    $this->messageStreamMessages[$streamName] ?? [],
                    static fn (MessageStreamMessage $message): bool => $message->position > $throughPosition,
                ));

                continue;
            }

            $messageId = $envelope['message_id'] ?? null;
            $position = $envelope['position'] ?? null;
            $payloadEnvelope = $envelope['payload_envelope'] ?? null;
            if (($envelope['schema'] ?? null) !== self::MESSAGE_STREAM_SCHEMA
                || !is_string($streamName)
                || !is_string($messageId)
                || !is_int($position)
                || $position < 1
                || !is_array($payloadEnvelope)) {
                continue;
            }
            try {
                $values = $this->codec->decodeEnvelope($payloadEnvelope);
            } catch (\Throwable) {
                continue;
            }
            if (!is_array($values) || !array_is_list($values)) {
                continue;
            }
            if ($position <= ($this->messageStreamCursors[$streamName] ?? 0)) {
                continue;
            }
            if (isset($seenPositions[$streamName][$position]) || isset($seenMessageIds[$streamName][$messageId])) {
                continue;
            }
            $seenPositions[$streamName][$position] = true;
            $seenMessageIds[$streamName][$messageId] = true;
            $this->messageStreamMessages[$streamName][] = new MessageStreamMessage(
                $streamName,
                $messageId,
                $position,
                $values,
            );
        }

        foreach ($this->messageStreamMessages as &$messages) {
            usort($messages, static fn (MessageStreamMessage $left, MessageStreamMessage $right): int => $left->position <=> $right->position);
        }
        unset($messages);
    }

    /** End the task at a step that this worker can't do, without showing the workflow an error. See RefusedStep. */
    private function refuse(WorkflowClaimAborted $refusal): never
    {
        $this->assertActiveFiber();
        WorkflowFiberSuspension::suspend(new RefusedStep($refusal));

        throw new LogicException('A refused step cannot return to the workflow.');
    }

    private function suspend(WorkflowCommand|ParallelWorkflowCommand $command): mixed
    {
        $this->assertActiveFiber();
        $this->raisePendingScopeCancellation();
        $author = $this->cancellationScopeId;
        if (isset($this->deliveredScopeCancellations[$author])
            && !($command instanceof WorkflowCommand && ($this->isScopeCleanup($command) || self::belongsToNoScope($command)))) {
            $scope = $this->stepScope();
        }

        if ($command instanceof WorkflowCommand) {
            $command->preparePayloads($this->codec);
        }

        $this->cancellationScopeId = $scope ?? $author;
        try {
            return WorkflowFiberSuspension::suspend($command);
        } finally {
            $this->cancellationScopeId = $author;
        }
    }

    /**
     * The scope that the next step belongs to. In a scope whose cancellation the workflow already received, a step
     * ends with that cancellation. A step in a shield that began inside the scope belongs to the nearest enclosing
     * scope that isn't cancelled, or to the run (durable-workflow/.github#916).
     */
    private function stepScope(): string
    {
        $scope = $this->cancellationScopeId;
        $delivered = $this->deliveredScopeCancellations[$scope] ?? null;
        if ($delivered === null) {
            return $scope;
        }
        if (!$this->isShieldedFrom($scope)) {
            if (++$this->endedSteps > 1000) {
                $this->refuse(new WorkflowClaimAborted("cancelled_scope_step_limit: the workflow started more than 1,000 steps in cancellation scope {$scope} "
                    .'after its cancellation. Let the scope end, or start the cleanup in cancellationShield().'));
            }
            throw WorkflowCancelled::forContext($delivered->requestId, $delivered);
        }
        foreach (array_reverse(array_keys($this->scopeShieldDepths)) as $enclosing) {
            if (!isset($this->deliveredScopeCancellations[$enclosing])) {
                return (string) $enclosing;
            }
        }

        return 'root';
    }

    /** @internal The workflow got past a recorded step, so it isn't caught in a loop of steps that end at once. */
    public function passedRecordedStep(): void
    {
        $this->endedSteps = 0;
    }

    private function withCancellationScope(WorkflowCommand $command): WorkflowCommand
    {
        $this->raisePendingScopeCancellation();
        if (array_key_exists('cancellation_scope_id', $command->attributes)) {
            throw new \InvalidArgumentException('Operation scope membership is assigned by the workflow authoring boundary.');
        }
        $scope = $this->cancellationScopeId;
        if (!$this->isScopeCleanup($command)) {
            $scope = $this->stepScope();
        }
        if ($scope !== 'root' && !$this->isScopeCleanup($command)) {
            $this->assertScopeMemberSupported($command);
        }

        return $scope === 'root' ? $command : $command->withAttributes(['cancellation_scope_id' => $scope]);
    }

    /** Refuse, before any command is sent, an operation the Server cannot run inside a scope. */
    private function assertScopeMemberSupported(WorkflowCommand $command): void
    {
        $capability = $this->cancellationScopeCapability;
        if ($capability === null) {
            // The earlier source opt-in keeps its unchecked profile; the Worker refuses a new
            // scoped child before submitting it to a Server without the capability.
            return;
        }
        [$kind, $policy, $policies] = match ($command->type) {
            'schedule_activity' => ['activity', $command->attributes['cancellation_policy'] ?? CancellationPolicy::TryCancel->value,
                $capability->activityCancellationPolicies],
            'start_timer' => ['timer', null, []],
            'start_child_workflow' => ['child_workflow', $command->attributes['cancellation_policy'] ?? CancellationPolicy::Abandon->value,
                $capability->childCancellationPolicies],
            'open_condition_wait' => ['condition_wait', null, []],
            'open_signal_wait' => ['signal_wait', null, []],
            'record_local_activity' => ['local_activity', null, []],
            default => [$command->type, null, []],
        };
        if (!$capability->admitsMember($kind)) {
            $this->refuse(new WorkflowClaimAborted("cancellation_scope_{$kind}_not_supported: a {$kind} cannot join a cancellation scope. "
                .'Start it outside the scope, before cancellationScope().'));
        }
        if ($policy !== null && !in_array($policy, $policies, true)) {
            $this->refuse(new WorkflowClaimAborted($kind === 'activity' && $policy === CancellationPolicy::Abandon->value
                ? 'cancellation_scope_activity_abandon_not_supported: an activity with the Abandon cancellation_policy cannot join a cancellation scope.'
                : "cancellation_scope_{$kind}_policy_not_supported: the Server does not run a scoped {$kind} with the {$policy} cancellation_policy."));
        }
    }

    /** Whether the suspended code writes such a record in a scope whose cancellation it already received. */
    public function recordsInDeliveredScope(WorkflowCommand $command): bool
    {
        return isset($this->deliveredScopeCancellations[$this->cancellationScopeId]) && self::belongsToNoScope($command);
    }

    public static function refusedInDeliveredScope(): WorkflowClaimAborted
    {
        return new WorkflowClaimAborted('cancellation_scope_cleanup_authority_missing: a delivered scope cannot admit a new command.');
    }

    /** A record that the Server keeps for the run, never for a scope, so a cancelled scope doesn't refuse it (sdk-php#819). */
    private static function belongsToNoScope(WorkflowCommand $command): bool
    {
        return in_array($command->type, ['record_side_effect', 'record_version_marker', 'upsert_memo', 'upsert_search_attributes'], true);
    }

    /** A prepared local activity in a shield runs in the cancelled scope, as the Server checks it against the scope's cleanup time. */
    private function isScopeCleanup(WorkflowCommand $command): bool
    {
        if (!$this->prepareLocalActivities || $command->type !== 'record_local_activity') {
            return false;
        }

        return isset($this->deliveredScopeCancellations[$this->cancellationScopeId])
            ? $this->isShieldedFrom($this->cancellationScopeId) : $this->isCancellationShielded();
    }

    private function assertActiveFiber(): void
    {
        if ($this->execution === null || Fiber::getCurrent() !== $this->execution) {
            throw new LogicException('WorkflowContext operations may only be called by their active workflow Fiber.');
        }
    }

    /** Remember a prepared step and its line until all() or select() starts it (#864). */
    private function prepared(DeferredWorkflowOperation $operation): DeferredWorkflowOperation
    {
        $this->unusedSteps[spl_object_id($operation)] = [$operation, debug_backtrace(DEBUG_BACKTRACE_IGNORE_ARGS, 2)[1] ?? []];

        return $operation;
    }

    /**
     * @template T of DeferredWorkflowOperation|ParallelWorkflowCommand
     * @param T $operation
     * @return T
     */
    private function used(DeferredWorkflowOperation|ParallelWorkflowCommand $operation): DeferredWorkflowOperation|ParallelWorkflowCommand
    {
        if ($operation instanceof DeferredWorkflowOperation && $operation->isCancelled()) {
            throw new LogicException('This prepared step was cancelled, so all() and select() can\'t start it.');
        }
        unset($this->unusedSteps[spl_object_id($operation)]);

        return $operation;
    }

    /**
     * @internal The workflow ended: a step that it prepared and never started would be lost without a word.
     * A cancellation can end a workflow between the two, so a cancelled run or scope forgets nothing.
     */
    public function forgottenSteps(?Throwable $thrown = null): ?StepNeverStarted
    {
        if ($this->cancellationRequested || $this->deliveredCancellationRequestId !== null) {
            return null;
        }
        $forgotten = array_filter($this->unusedSteps, fn (array $step): bool => !$step[0]->isCancelled()
            && !isset($this->deliveredScopeCancellations[$step[0]->command->attributes['cancellation_scope_id'] ?? 'root']));

        return $forgotten === [] ? null : new StepNeverStarted(array_map(self::describeStep(...), array_values($forgotten)), $thrown);
    }

    /** @param array{DeferredWorkflowOperation, array{function?: string, file?: string, line?: int}} $step */
    private static function describeStep(array $step): string
    {
        [$operation, $call] = $step;
        $type = $operation->command->attributes['activity_type'] ?? $operation->command->attributes['workflow_type'] ?? null;

        return sprintf('%s(%s) at %s:%d', $call['function'] ?? 'a step', is_string($type) ? "'{$type}'" : '',
            $call['file'] ?? 'unknown', $call['line'] ?? 0);
    }

    private function isCapturing(): bool
    {
        return $this->captureFrames !== [];
    }

    private function capture(DeferredWorkflowOperation|ParallelWorkflowCommand $operation): void
    {
        $frame = array_key_last($this->captureFrames);
        if ($frame === null) {
            throw new LogicException('Deferred workflow operation capture is not active.');
        }
        $this->captureFrames[$frame][] = $operation;
    }

    /** @param callable(): mixed $callback */
    private function captureOperation(callable $callback): DeferredWorkflowOperation|ParallelWorkflowCommand
    {
        $this->captureFrames[] = [];
        $frame = array_key_last($this->captureFrames);
        try {
            $returned = $callback();
            $captured = $this->captureFrames[$frame];
        } finally {
            array_pop($this->captureFrames);
        }

        if (count($captured) === 1
            && ($returned === null
                || $returned === $captured[0]
                || ($captured[0] instanceof ParallelWorkflowCommand && $returned === [])
                || ($captured[0] instanceof DeferredWorkflowOperation
                    && $captured[0]->command->type === 'open_condition_wait'
                    && $returned === false))) {
            return $captured[0];
        }
        if ($captured === []
            && ($returned instanceof DeferredWorkflowOperation || $returned instanceof ParallelWorkflowCommand)) {
            return $this->used($returned);
        }

        throw new LogicException(sprintf(
            'Each durable group closure must declare exactly one deferred operation or nested barrier; captured %d.',
            count($captured),
        ));
    }

    private function assertDeferredOperation(mixed $operation): DeferredWorkflowOperation|ParallelWorkflowCommand
    {
        if ($operation instanceof DeferredWorkflowOperation || $operation instanceof ParallelWorkflowCommand) {
            return $this->used($operation);
        }

        throw new LogicException(sprintf(
            'WorkflowContext::all() accepts deferred operations or closures; received %s.',
            get_debug_type($operation),
        ));
    }

    private function finishWorkflowStream(
        string $streamName,
        ?string $errorReason,
        ?int $retentionSeconds,
    ): void {
        $ordinal = $this->workflowStreamCommandOrdinal++;
        $identity = $this->workflowCommandId ?: $this->runId;
        $this->suspend(WorkflowCommand::workflowStream(array_filter([
            'operation' => $errorReason === null ? 'close' : 'error',
            'stream_name' => $streamName,
            'command_identity' => $identity,
            'command_ordinal' => $ordinal,
            'error_reason' => $errorReason,
            'retention_seconds' => $retentionSeconds,
        ], static fn (mixed $value): bool => $value !== null)));
    }

    private function version(
        string $changeId,
        int $minSupported,
        int $maxSupported,
        string $resultKind,
    ): int|bool|null {
        if (trim($changeId) === '') {
            throw new NonDeterministicWorkflow(
                'Version markers require a stable non-empty change ID.',
                expected: 'non-empty change ID',
                actual: $changeId,
                reason: 'version_change_id_invalid',
            );
        }
        if ($minSupported > $maxSupported
            || $minSupported < self::MIN_VERSION
            || $maxSupported > self::MAX_VERSION) {
            throw new NonDeterministicWorkflow(
                "Version marker {$changeId} has an invalid supported range {$minSupported}..{$maxSupported}.",
                expected: '32-bit minSupported <= maxSupported',
                actual: "{$minSupported}..{$maxSupported}",
                reason: 'version_range_invalid',
            );
        }

        return $this->suspend(WorkflowCommand::versionMarker(
            $changeId,
            $minSupported,
            $maxSupported,
            $resultKind,
        ));
    }

    private static function conditionKey(?string $key): ?string
    {
        if ($key === null) {
            return null;
        }

        $key = trim($key);
        if ($key === '' || strlen($key) > 128 || preg_match('/\A[A-Za-z0-9._:-]+\z/', $key) !== 1) {
            throw new LogicException(
                'Condition wait keys must be non-empty URL-safe strings up to 128 characters using only letters, numbers, ".", "_", "-", and ":".',
            );
        }

        return $key;
    }
}
