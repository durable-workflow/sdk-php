<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\InvalidSignalArguments;
use DurableWorkflow\Exception\WorkflowEntryArgumentsMismatch;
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
use DurableWorkflow\Codec\AvroBinaryValue;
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
     * The time in the workflow: the start of the run at first, then when the last wait ended. It comes from history, so
     * every replay reads the same. What waits for nothing, such as sideEffect(), leaves it as it is, and so does a local
     * activity. It never goes back.
     *
     * Conditions, queries and updates have no time. Order emitted events by stream offset, outbox sequence or a
     * workflow-local counter, not by this timestamp.
     *
     * @throws ReplayClockUnavailable in a condition
     */
    public function replayNow(): DateTimeImmutable
    {
        if (!$this->isInItsFiber()) {
            throw new ReplayClockUnavailable('replayNow() works only in the code of the workflow itself, and not in a condition.');
        }
        $time = $this->businessReplayClock?->time();
        if ($time === null) {
            $this->leaveToTheTask();
            throw new ReplayClockUnavailable('The history and the workflow task say no time for this place.');
        }

        return $time;
    }

    /**
     * Where this code runs relative to the run's committed history.
     *
     * Use it for logging and diagnostics only; never choose durable commands
     * from it.
     */
    public function replayState(): WorkflowReplayState
    {
        if ($this->replaying === null || !$this->isInItsFiber()) {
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

    /**
     * @internal Refuse a signal that the worker doesn't declare.
     *
     * @param array<array-key, mixed> $declared by the signal's name
     */
    public function refuseUndeclaredSignals(string $workflowType, array $declared): void
    {
        $this->declaredSignals = $declared;
        $this->workflowType = $workflowType;
    }

    /**
     * @internal Open the signals that are new to the workflow and compare them with their declared signatures, before
     * one of them ends a wait, decides a race or runs other code.
     */
    public function checkNewSignals(): void
    {
        foreach ($this->messages->newSignals() as $event) {
            $raw = self::signalArguments($event['payload'] ?? []);
            $name = (string) ($event['payload']['signal_name'] ?? '');
            $signature = $this->declaredSignals[$name] ?? null;
            if (RuntimePayloads::unreadableReason($raw) !== null) {
                continue; // The stored object can be restored. Until then, reading the signal fails.
            }
            try {
                $arguments = $this->openArguments($raw, 'signal_input');
                if (is_callable($signature)) {
                    WorkflowEntryArguments::validateSignal($signature, $arguments, $name);
                }
            } catch (WorkflowEntryArgumentsMismatch $mismatch) {
                throw $this->historyPayloadFault = self::unfitSignal($event, $mismatch->bindingReason, $mismatch->parameter);
            } catch (CodecException|PayloadProtectionException $failure) {
                if (!$this->lacksKey($raw, $failure)) {
                    throw $this->historyPayloadFault = self::unfitSignal($event,
                        $failure instanceof PayloadProtectionException ? $failure->getMessage() : HistoryPayloadTypeMismatch::PAYLOAD_DECODE_FAILED);
                }
            }
        }
    }

    /** Whether this worker can't say if a signal fits. The run waits for one that has the key. */
    private function lacksKey(mixed $raw, CodecException|PayloadProtectionException $failure): bool
    {
        return $this->payloadProtection === null
            ? is_array($raw) && is_string($raw['blob'] ?? null) && PayloadProtection::hasFrame($raw['blob'])
            : $failure->getMessage() === 'payload_key_unavailable';
    }

    /** @param array<string, mixed> $payload */
    private static function signalArguments(array $payload): mixed
    {
        return $payload['value'] ?? $payload['input'] ?? $payload['arguments'] ?? null;
    }

    /** @param array<string, mixed> $event */
    private static function unfitSignal(array $event, string $detail, ?string $parameter = null): InvalidSignalArguments
    {
        return new InvalidSignalArguments((string) ($event['payload']['signal_name'] ?? ''), $event['payload']['signal_id'] ?? null,
            is_int($event['sequence'] ?? null) ? $event['sequence'] : null, $detail, $parameter);
    }

    /**
     * @internal The first signal without a declaration that the workflow read in new code or reads in one of these new waits.
     *
     * The workflow itself never gets an error for it, because it could catch that and go on.
     */
    public function undeclaredSignal(WorkflowCommand ...$newWaits): ?UndeclaredSignal
    {
        if ($this->declaredSignals === null) {
            return null;
        }
        $this->openingWait = true;
        try {
            foreach ($newWaits as $wait) {
                $this->messages->live($wait->conditionSatisfied(...));
            }
        } finally {
            $this->openingWait = false;
        }

        return $this->undeclaredSignal === null ? null : new UndeclaredSignal($this->workflowType, $this->undeclaredSignal);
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

    private ?HistoryPayloadTypeMismatch $historyPayloadFault = null;

    private ?UnencodableStep $unencodableStep = null;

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
            $this->refuse(new WorkflowClaimAborted('service_operation_authoring_not_supported: call sequentially outside cancellation scopes and operation groups.'), 'start_service_operation');
        }
        $options = $options instanceof ServiceOperationOptions ? $options->toArray() : $options;
        $ordinal = $this->serviceOperationOrdinal++;
        $options['idempotency_key'] ??= 'php-service-operation:'.hash('sha256', $this->encodable('The service operation', fn (): string => $this->codec->encode([
            $this->workflowId, $this->runId, $ordinal,
            $endpointName, $serviceName, $operationName, $request,
        ])));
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

    /** @var WeakReference<Fiber<mixed, mixed, mixed, mixed>>|null weak, see {@see ReplayFiber} */
    private readonly ?WeakReference $execution;

    private int $workflowStreamCommandOrdinal = 0;
    private int $serviceOperationOrdinal = 0;

    private int $cancellationShieldDepth = 0;

    /** @var array<string, int> Shields that were running when each active scope opened, outermost scope first. */
    private array $scopeShieldDepths = [];

    /** @var array<string, true> The active scopes that the cancellation of a scope around them doesn't reach. */
    private array $shieldedScopes = [];

    private string $cancellationScopeId = 'root';

    private ?string $deliveredCancellationRequestId = null;

    private ?CancellationContext $deliveredCancellationContext = null;

    /** @var array<string, ScopedCancellationContext> */
    private array $deliveredScopeCancellations = [];

    /** @var array<int, string> the scopes of the steps that the workflow has a handle for, by their sequence */
    private array $scopesOfHandles = [];

    /** @var array<int, ScopedCancellationContext> the cancellations of their scopes that the workflow got when it awaited such a step */
    private array $cancelledAwaits = [];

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

    private readonly AppliedMessages $messages;

    /** @var array<string, array<string, array{events: list<array<string, mixed>>, positions: list<int>, arguments: list<list<mixed>>, anew: array<int, true>, kind: ActivityResultKind|non-empty-array<string, ActivityResultKind>|null, checked: int}>> what the workflow has read of its signals and updates, by name */
    private array $readMessages = [];

    /**
     * Each stream's unread messages in their order, with the history position from which on the workflow can read them.
     *
     * @var array<string, list<array{message: MessageStreamMessage, from: ?int}>>|null null until the first read
     */
    private ?array $messageStreamMessages = null;

    /** @var array<string, int> */
    private array $messageStreamCursors = [];

    /** @var array<string, int> */
    private array $messageStreamWaits = [];
    /** @var array<string, int|string>|null */
    private ?array $selectionChildAwait = null;

    /** @var (Closure(): bool)|null true while recorded steps remain to be replayed */
    private ?Closure $replaying = null;

    /** @var array<array-key, mixed>|null by the signal's name; null in a replay without a worker, which refuses none */
    private ?array $declaredSignals = null;

    private string $workflowType = '';

    private ?string $undeclaredSignal = null;

    private bool $openingWait = false;

    private bool $aheadOfTheTask = false;

    /** @var (Closure(mixed, string, array<array-key, mixed>): void)|null */
    private ?Closure $logSink = null;

    /** @var array<string, string|null> */
    private array $logIdentity = [];

    /**
     * @param list<array<string, mixed>> $history
     * @param Fiber<mixed, mixed, mixed, mixed>|null $execution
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
        private readonly ?BusinessReplayClock $businessReplayClock = null,
        ?AppliedMessages $messages = null,
        private readonly ?PayloadProtection $payloadProtection = null,
        private readonly string $payloadNamespace = 'default',
        private readonly ?HistoryBudget $taskHistoryBudget = null,
    ) {
        $this->execution = $execution === null ? null : WeakReference::create($execution);
        $this->messages = $messages ?? AppliedMessages::fromHistory($history);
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
     * Catch it outside the scope to continue. If the run was cancelled, the
     * run's cancellation arrives together with it where it leaves the outermost
     * scope: {@see isCancellationRequested()} is true there, and the next steps
     * are cleanup steps. Scopes nest. A scope opened with
     * $shieldParent stays out of its parent's and the run's cancellation, so it
     * can also clean up in a scope that is cancelled already. So
     * does a scope opened inside a {@see cancellationShield()} that began in the
     * same parent; its own cancel() still reaches it.
     *
     * After that, the scope starts no other step, and each call that would have to
     * wait throws the cancellation again. A condition that is already true returns.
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
        if ($shieldParent && isset($this->deliveredScopeCancellations[$this->cancellationScopeId]) && !$this->isShieldedFrom($this->cancellationScopeId)) {
            return $this->cancellationShield(fn (): mixed => $this->cancellationScope($body, true)); // The cleanup of a cancelled scope.
        }
        $this->leaveToTheTask();
        $this->raisePendingScopeCancellation();
        if ($this->isCapturing()) {
            $this->refuse(new WorkflowClaimAborted('cancellation_scope_opening_inside_group_not_supported: open the scope before capturing its operations.'));
        }
        $author = $this->cancellationScopeId;
        $parent = $this->stepScope();
        $shielded = $shieldParent || $this->isShieldedFrom($parent);
        $scopeId = $this->suspend(new WorkflowCommand('open_cancellation_scope', 'cancellation_scope', ['parent_scope_id' => $parent, 'shield_parent' => $shielded]));
        if (!is_string($scopeId) || $scopeId === '' || $scopeId === 'root') {
            $this->refuse(new WorkflowClaimAborted('Scope body requires its original canonical opening identity.'));
        }
        $this->cancellationScopeId = $scopeId;
        $this->scopeShieldDepths[$scopeId] = $this->cancellationShieldDepth;
        if ($shielded) {
            $this->shieldedScopes[$scopeId] = true;
        }
        try {
            return $body(new CancellationScope($this, $scopeId, $parent, $shieldParent));
        } catch (Throwable $error) {
            $left = $error;
            throw $error;
        } finally {
            $this->cancellationScopeId = $author;
            unset($this->scopeShieldDepths[$scopeId], $this->shieldedScopes[$scopeId]);
            if (isset($left)) {
                $this->receiveRunCancellationWith($left);
            }
        }
    }

    /**
     * A cancellation of the run reaches a scope first. Its own arrives when that error comes out of the outermost scope,
     * so the code there gets one error for both, and its next step is a cleanup step (durable-workflow/.github#904).
     */
    private function receiveRunCancellationWith(Throwable $error): void
    {
        if ($this->cancellationScopeId !== 'root' || $this->isCancellationShielded() || $this->deliveredCancellationRequestId !== null) {
            return;
        }
        $requests = TimeoutCleanup::runRequestsBehind($error);
        if ($requests !== []) {
            WorkflowFiberSuspension::suspend(new WorkflowCommand('receive_run_cancellation', 'cancellation_scope', ['request_ids' => $requests]));
        }
    }

    /** @internal The number of shields around the current call. */
    public function cancellationShieldDepth(): int
    {
        return $this->cancellationShieldDepth;
    }

    /** @internal Whether the scope's body is still running. */
    public function isInScope(string $scopeId): bool
    {
        return isset($this->scopeShieldDepths[$scopeId]);
    }

    /** @internal Called by CancellationScope::cancel(). */
    public function requestScopeCancellation(CancellationScope $scope, ?string $reason, ?int $cleanupTimeoutSeconds): void
    {
        $this->assertActiveFiber();
        if (!$scope->belongsTo($this)) {
            throw new LogicException('A cancellation scope can only be cancelled by the workflow execution that opened it.');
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
        return $this->availableMessages($name, 1) !== [];
    }

    public function messageStreamCursor(string $name): int
    {
        $this->readMessageStreams();

        return $this->messageStreamCursors[$name] ?? 0;
    }

    public function recordMessageStreamWait(string $name, int $afterPosition): void
    {
        $this->messageStreamWaits[$name] = $afterPosition;
    }

    /** @return list<MessageStreamMessage> */
    public function consumeMessageStreamMessages(string $name, int $maxItems): array
    {
        $batch = $this->availableMessages($name, $maxItems);
        unset($this->messageStreamWaits[$name]);

        if ($batch !== []) {
            $last = $batch[array_key_last($batch)];
            $this->messageStreamCursors[$name] = $last->position;
            $this->messageStreamMessages[$name] = array_slice($this->messageStreamMessages[$name], count($batch));
        }

        return $batch;
    }

    /** @return list<array{stream_name: string, through_position: int}> */
    public function messageStreamCursorAcknowledgements(): array
    {
        $this->readMessageStreams();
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
            $wireItems[] = $this->encodable('The stream item', fn (): array => $item->toWire(
                $this->codec,
                sprintf('dw-stream:%s:%d:%d', $identity, $ordinal, $index),
            ));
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
        // The Server records these before they start. It gets any other local activity with the task's completion.
        $prepared = $this->isCapturing() || array_key_exists('cancellation_policy', $options) || $this->openScopeId() !== 'root';
        if ($prepared && !$this->isCapturing() && $this->shieldIsUnrecorded()) {
            return $this->cancellationScope(fn (): mixed => $this->localActivity($activityType, $arguments, $options));
        }
        $this->leaveToTheTask();
        if ($this->localActivityExecutor === null) {
            $this->refuse(new WorkflowClaimAborted('This worker explicitly refuses local activity execution.'), 'record_local_activity');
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
            fn (string $type, array $input, array $settings): array => ($this->localActivityExecutor)($type, $input, $settings, $this->isCancellationShielded()),
        );
        $command = $this->withCancellationScope($command, $prepared);
        if ($this->isCapturing()) {
            $operation = new DeferredWorkflowOperation($this->encoded($command));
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
        $this->assertActiveFiber();
        $this->raisePendingScopeCancellation();
        if (!$this->isCapturing() && $this->isInACancelledScope() && $predicate() === true) {
            return true; // The Server takes no step there any more, but this one has nothing to wait for.
        }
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

        return $this->prepared(new DeferredWorkflowOperation($this->withCancellationScope(WorkflowCommand::conditionWait(
            $condition,
            self::conditionKey($key),
            ConditionWaitDefinition::fingerprint($condition),
            $timeoutSeconds,
        ))));
    }

    /**
     * Use the workflow_id option to name the child instance. Omitting it leaves the ID to the Server.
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
     * Not available inside all()/parallel() groups.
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
        $this->scopesOfHandles[$handle->sequence] = $this->openScopeId();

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
     * Not available inside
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

        return $this->outcomeOfAStep(WorkflowCommand::awaitChildWorkflow($handle->sequence, $resultKind), $handle->sequence);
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

        return $this->prepared(new DeferredWorkflowOperation($this->encoded($command)));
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

        return $this->prepared(new DeferredWorkflowOperation($this->encoded($command)));
    }

    /**
     * Schedule every deferred leaf, then return results in declaration order.
     *
     * Closures are captured without suspending, so ordinary activity(), childWorkflow(),
     * and sleep() calls remain straight-line. Nested all()/parallel() calls preserve their
     * result shape. The default raises the first durable failure and leaves siblings running.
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

        if ($group->has('record_local_activity')) {
            if ($this->shieldIsUnrecorded()) {
                return $this->cancellationScope(fn (CancellationScope $scope): array => $this->suspend($group->withLocalActivitiesIn($scope->id)));
            }
        }

        /** @var list<mixed> */
        return $this->suspend($group);
    }

    /**
     * Whether prepared local activities need a scope of their own here. The Server knows a shield only from a scope that
     * was opened in it, and stops the other local activities at once when the run or a scope is cancelled.
     */
    private function shieldIsUnrecorded(): bool
    {
        return $this->deliveredCancellationContext === null
            && $this->isShieldedFrom($this->cancellationScopeId) && !isset($this->deliveredScopeCancellations[$this->cancellationScopeId]);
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
     * If a condition is already true, it wins at once, and no other member starts until you await its handle. If
     * several conditions are true at the same time, the first one in the list wins. A condition that loses is over.
     * Awaiting its handle waits for it anew, with its whole time limit.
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

        $result = $this->suspend($group);
        if (is_int($result)) {
            $member = $group->operations[$result];
            $result = $group->decidedResult($result,
                $this->suspend($member instanceof DeferredWorkflowOperation ? $member->command : $member), $this);
        }

        assert($result instanceof SelectionResult);
        foreach ($result->handles as $handle) {
            $handle->in($this);
            $this->scopesOfHandles[$handle->baseSequence] = $this->openScopeId();
        }

        return $result;
    }

    /** @internal Called by DurableOperationHandle::await(). */
    public function awaitHandle(DurableOperationHandle $handle): mixed
    {
        return $this->outcomeOfAStep($handle, $handle->baseSequence);
    }

    /**
     * If the cancellation of the step's scope arrives at its await, the step counts as open, even if it had just ended. So each
     * later await gives that cancellation too, and never the step's own result. The cancellation of an inner scope, in which the
     * workflow awaits the step, leaves the step alone.
     */
    private function outcomeOfAStep(WorkflowCommand|DurableOperationHandle $awaited, int $sequence): mixed
    {
        $cancelled = $this->cancelledAwaits[$sequence] ?? null;
        if ($cancelled !== null) {
            throw TimeoutCleanup::delivered(WorkflowCancelled::forContext($cancelled->requestId, $cancelled));
        }
        try {
            return $this->outcome($awaited);
        } catch (WorkflowCancelled $error) {
            $cancelled = $this->deliveredScopeCancellations[$this->scopesOfHandles[$sequence]] ?? null;
            if ($cancelled !== null && $cancelled->rootScopeId === ($error->context->rootScopeId ?? null)) {
                $this->cancelledAwaits[$sequence] = $cancelled;
            }
            throw $error;
        }
    }

    /**
     * @internal Start a select() member that didn't start with the others, because one of them had already won. It belongs to the
     * scope of the race: if that was cancelled, nothing starts, also not in a cleanup, and the scope's cancellation arrives.
     * A shield around the race itself holds the cancellation back here too.
     */
    public function startAfterSelection(DeferredWorkflowOperation|ParallelWorkflowCommand $operation, string $scopeOfTheRace, int $shieldsAroundTheRace): mixed
    {
        $this->endWithACancelledScope($scopeOfTheRace, $shieldsAroundTheRace);
        // It starts here, so it belongs to the scope that is current here.
        $this->stepScope();

        return $this->suspend(($operation instanceof ParallelWorkflowCommand ? $operation : $operation->command)->inScope($this->openScopeId()));
    }

    /** The Server delivers a scope's cancellation only at a wait in it, so the workflow goes back into the scope for one. */
    private function endWithACancelledScope(string $scopeId, int $shieldsAroundTheRace): void
    {
        $delivered = $this->deliveredScopeCancellations[$scopeId] ?? null;
        if ($delivered !== null) {
            throw TimeoutCleanup::delivered(WorkflowCancelled::forContext($delivered->requestId, $delivered));
        }
        if ($scopeId === $this->cancellationScopeId && !$this->isCancellationShielded()) {
            return; // The step itself is a wait in the scope.
        }
        /** @var list<string> $cancelled the scope and those around it, up to the one with the request */
        $cancelled = WorkflowFiberSuspension::suspend(new WorkflowCommand('find_scope_request', 'cancellation_scope', ['scope_id' => $scopeId]));
        if ($cancelled === [] || $shieldsAroundTheRace > ($this->scopeShieldDepths[end($cancelled)] ?? PHP_INT_MAX)) {
            return;
        }
        $author = $this->cancellationScopeId;
        $depths = $this->scopeShieldDepths;
        $this->cancellationScopeId = $scopeId;
        $this->scopeShieldDepths = [...$depths, ...array_fill_keys($cancelled, $this->cancellationShieldDepth)];
        try {
            $this->waitCondition(static fn (): bool => false, 'cancelled-scope');
        } catch (Throwable $error) {
            $this->cancellationScopeId = $author;
            $this->receiveRunCancellationWith($error);
            throw $error;
        } finally {
            $this->cancellationScopeId = $author;
            $this->scopeShieldDepths = $depths;
        }
    }

    /** @internal The current scope, or in the cleanup of a cancelled one the nearest around it that isn't cancelled. */
    public function openScopeId(): string
    {
        $scope = $this->cancellationScopeId;
        if (!isset($this->deliveredScopeCancellations[$scope])) {
            return $scope;
        }
        foreach (array_reverse(array_keys($this->scopeShieldDepths)) as $enclosing) {
            if (!isset($this->deliveredScopeCancellations[$enclosing])) {
                return (string) $enclosing;
            }
        }

        return 'root';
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
     * boundary. Native recommends continue-as-new at 5,000 events, 5 MiB or a fan-out of 200 by
     * default, and warns from 4,000 events, 4 MiB or 160.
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
        $this->suspend(WorkflowCommand::continueAsNew($arguments, $workflowType, $taskQueue, $targetBuild));

        throw new LogicException('A continue-as-new command cannot resume the current workflow execution.');
    }

    /**
     * The Server takes texts of up to 2,048 bytes, keywords and list items of up to 255, and names of up to 64
     * letters, digits and underscores that begin with a letter. If it refuses an attribute, the run waits, names the
     * reason under `task_attention`, and goes on with corrected code.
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
        $this->suspend($this->encodable('The memo', static fn (): WorkflowCommand => WorkflowCommand::upsertMemo($entries)));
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
            throw TimeoutCleanup::delivered(WorkflowCancelled::forContext($scope->requestId, $scope));
        }
    }

    /** The original context becomes visible at its committed authored boundary. */
    public function cancellationContext(): CancellationContext|ScopedCancellationContext|null
    {
        return $this->cancellationContextIn($this->cancellationScopeId);
    }

    /** @internal The cancellation that a step of this active scope runs under: the scope's own one, otherwise the run's. */
    public function cancellationContextIn(string $scopeId): CancellationContext|ScopedCancellationContext|null
    {
        return $this->deliveredScopeCancellations[$scopeId] ?? $this->deliveredCancellationContext;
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
     * or that the workflow has left can still be cancelled by its own cancel().
     * Afterwards, a cancellation that waited arrives at the next wait and stops
     * every open step that it covers, also one that was started in $cleanup.
     * Cleanup inside a cancelled scope needs a shield too.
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
     * @param string $waitScopeId the scope in which the workflow waits
     * @param string|null $cleanupEndsAt for all of these scopes
     */
    public function deliveredScopeCascade(array $contexts, array $cleanupSnapshots, string $waitScopeId, ?string $cleanupEndsAt = null): WorkflowCancelled
    {
        $active = $contexts[$waitScopeId] ?? null;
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
            $contexts[$scopeId] = $context->withReplayClock($clock, new DateTimeImmutable($snapshot['authority_deadline_at']),
                $cleanupEndsAt === null ? null : new DateTimeImmutable($cleanupEndsAt));
        }
        $error = $this->deliveredCancellation($active->requestId, $contexts[$active->scopeId], $waitScopeId);
        foreach ($contexts as $scopeId => $context) {
            if ($scopeId === $active->scopeId) { continue; }
            $this->deliveredScopeCancellations[$scopeId] = $context;
        }
        $this->cancelScopesInside();

        return $error;
    }

    /**
     * The workflow can wait in an inner scope for a step of an outer one. If both are cancelled, each by its own request, only the
     * outer one's cancellation arrives there. The inner scope then ends with it, because the Server takes no step in it any more.
     */
    private function cancelScopesInside(): void
    {
        $around = null;
        foreach (array_keys($this->scopeShieldDepths) as $scopeId) {
            $around = $this->deliveredScopeCancellations[$scopeId] ?? (isset($this->shieldedScopes[$scopeId]) ? null : $around);
            if ($around !== null) {
                $this->deliveredScopeCancellations[$scopeId] = $around;
            }
        }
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
    public function deliveredCancellation(string $requestId, CancellationContext|ScopedCancellationContext|null $context = null,
        ?string $waitScopeId = null): WorkflowCancelled
    {
        if ($context instanceof ScopedCancellationContext && ($context->requestId !== $requestId
            || $context->workflowRunId !== $this->runId || $context->workflowInstanceId !== $this->workflowId
            || $context->scopeId !== ($waitScopeId ?? $this->cancellationScopeId))) {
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

            $time = $workflow->cancellationReplayClock?->time();
            if ($time === null) {
                $workflow->leaveToTheTask();
                throw new LogicException('The history has no time for remaining() at this place.');
            }

            return $time;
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
     * The arguments of each applied signal with this name, in the order in
     * which the Server applied them.
     *
     * The Server applies a signal when it hands out a workflow task. A read
     * shows the signals applied before the workflow's next recorded step, so
     * it returns the same ones each time the workflow is replayed. A signal
     * that arrives while a worker runs a task is applied for the next one.
     *
     * The workflow has to declare the signal, with a #[Signal] method or with
     * {@see \DurableWorkflow\Worker::declareSignal()}. The Server refuses any other,
     * except for a run that started before a worker was there. The workflow task
     * fails with `undeclared_signal`, and the run goes on once a worker declares it.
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
        // A signal can have arrived before any worker was there. The workflow may read it, but not wait for the next one.
        if ($this->declaredSignals !== null && !isset($this->declaredSignals[$signalName]) && ($this->openingWait
            || ($this->replayState() === WorkflowReplayState::Executing && $this->messages->signals($signalName) === []))) {
            $this->undeclaredSignal ??= $signalName;
        }

        return $this->messageArguments('signal_input', $signalName, self::argumentBinding($kind));
    }

    /**
     * The arguments of each applied update with this name, in the order in
     * which the Server applied them. It shows the same ones on each replay,
     * like {@see self::signals()}.
     *
     * $kind declares the expected value as in {@see self::signals()}. An
     * update whose value does not match faults the workflow task at its
     * `UpdateAccepted` sequence with `payload_type_mismatch`.
     *
     * @param ActivityResultKind|array<string, ActivityResultKind>|null $kind
     * @return list<list<mixed>>
     */
    public function updates(string $updateName, ActivityResultKind|array|null $kind = null): array
    {
        return $this->messageArguments('update_input', $updateName, self::argumentBinding($kind));
    }

    /**
     * The arguments of the messages that the workflow sees now. Each message is decoded once per replay. The workflow may
     * change what it gets: an array is a copy, and a message with an object that can change is decoded anew each time.
     *
     * @param 'signal_input'|'update_input' $boundary
     * @param ActivityResultKind|non-empty-array<string, ActivityResultKind>|null $kind
     * @return list<list<mixed>>
     */
    private function messageArguments(string $boundary, string $name, ActivityResultKind|array|null $kind): array
    {
        if (!isset($this->readMessages[$boundary][$name])) {
            $messages = $boundary === 'signal_input' ? $this->messages->signals($name) : $this->messages->updates($name);
            $this->readMessages[$boundary][$name] = ['events' => array_values($messages), 'positions' => array_keys($messages),
                'arguments' => [], 'anew' => [], 'kind' => null, 'checked' => 0];
        }
        $read = &$this->readMessages[$boundary][$name];
        if ($kind !== null && $kind !== $read['kind']) {
            [$read['kind'], $read['checked']] = [$kind, 0];
        }
        $count = $this->messages->visible($read['positions']);
        for ($index = $kind === null ? count($read['arguments']) : min($read['checked'], count($read['arguments'])); $index < $count; ++$index) {
            if (!isset($read['arguments'][$index])) {
                $read['arguments'][$index] = $this->decodeMessage($boundary, $read['events'][$index]);
                if (self::canChange($read['arguments'][$index])) {
                    $read['anew'][$index] = true;
                }
            }
            if ($kind !== null) {
                if (!self::argumentMatches($read['arguments'][$index], $kind)) {
                    // What the declaration leaves open, the first type that the workflow reads the signal with decides.
                    $unfit = $boundary === 'signal_input' && $index >= ($read['fitted'] ?? 0) && is_callable($this->declaredSignals[$name] ?? null)
                        && WorkflowEntryArguments::leavesOpen($this->declaredSignals[$name], $read['arguments'][$index], $kind)
                        && $this->messages->isNew($read['positions'][$index]);
                    $event = $read['events'][$index];
                    throw $this->historyPayloadFault ??= $unfit ? self::unfitSignal($event, HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH)
                        : new HistoryPayloadTypeMismatch((string) ($event['event_type'] ?? $event['type']),
                            is_int($event['sequence'] ?? null) ? $event['sequence'] : null, HistoryPayloadTypeMismatch::VALUE_KIND_MISMATCH);
                }
                $read['checked'] = $index + 1;
                $read['fitted'] = max($read['fitted'] ?? 0, $index + 1);
            }
        }
        $arguments = $count === count($read['arguments']) ? $read['arguments'] : array_slice($read['arguments'], 0, $count);
        foreach ($read['anew'] as $index => $_) {
            if ($index < $count) {
                $arguments[$index] = $this->decodeMessage($boundary, $read['events'][$index]);
            }
        }

        return $arguments;
    }

    /**
     * @param array<string, mixed> $event
     * @return list<mixed>
     */
    private function decodeMessage(string $boundary, array $event): array
    {
        $payload = $event['payload'] ?? [];

        return $this->committedArguments($boundary === 'signal_input' ? self::signalArguments($payload) : $payload['arguments'] ?? null, $boundary, (string) ($event['event_type'] ?? $event['type']), is_int($event['sequence'] ?? null) ? $event['sequence'] : null);
    }

    /** Whether a decoded value holds an object that workflow code can change. The Avro values can't be changed. */
    private static function canChange(mixed $value): bool
    {
        if ($value instanceof AvroMapValue) {
            $value = $value->toArray();
        }
        if (is_array($value)) {
            foreach ($value as $entry) {
                if ((is_array($entry) || is_object($entry)) && self::canChange($entry)) {
                    return true;
                }
            }

            return false;
        }

        return is_object($value) && !$value instanceof AvroBinaryValue;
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
     * @return list<mixed>
     */
    private function committedArguments(
        mixed $raw,
        string $boundary,
        string $event,
        ?int $sequence,
    ): array {
        if (($unreadable = RuntimePayloads::unreadableReason($raw)) !== null) {
            throw $this->historyPayloadFault ??= HistoryPayloadTypeMismatch::external($unreadable, $event, $sequence);
        }
        try {
            return $this->openArguments($raw, $boundary);
        } catch (CodecException|PayloadProtectionException) {
            throw $this->historyPayloadFault ??= new HistoryPayloadTypeMismatch($event, $sequence);
        }
    }

    /** @return list<mixed> */
    private function openArguments(mixed $raw, string $boundary): array
    {
        $decoded = $this->payloadProtection !== null
            ? $this->payloadProtection->openEnvelope($raw, new PayloadProtectionContext($this->payloadNamespace, $boundary))
            : ((is_array($raw) || is_string($raw)) ? $this->codec->decodeEnvelope($raw) : null);

        return is_array($decoded) && array_is_list($decoded) ? $decoded : [$decoded];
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

    /** @internal What the task fails with, even if the workflow caught it. */
    public function taskFault(): HistoryPayloadTypeMismatch|UnencodableStep|null
    {
        return $this->historyPayloadFault ?? $this->unencodableStep;
    }

    /** @return list<MessageStreamMessage> the next messages of a stream that the workflow can read now */
    private function availableMessages(string $name, int $maxItems): array
    {
        $this->readMessageStreams();
        $available = [];
        foreach ($this->messageStreamMessages[$name] ?? [] as ['message' => $message, 'from' => $from]) {
            if (count($available) === $maxItems || $from === null || !$this->messages->shows($from)) {
                break;
            }
            $available[] = $message;
        }

        return $available;
    }

    /**
     * Read the run's message streams from history. A run that continues another one begins with the position of each
     * stream, which counts from its arrival. No step stands before it.
     */
    private function readMessageStreams(): void
    {
        if ($this->messageStreamMessages !== null) {
            return;
        }
        $this->messageStreamMessages = $streams = [];
        foreach ($this->messages->arrived(self::MESSAGE_STREAM_SIGNAL) as ['event' => $event, 'applied' => $applied]) {
            $envelope = $this->decodeMessage('signal_input', $event)[0] ?? null;
            $stream = $envelope['stream_name'] ?? null;
            $through = $envelope['through_position'] ?? null;
            if (is_string($stream) && is_int($through) && ($envelope['schema'] ?? null) === self::MESSAGE_STREAM_CURSOR_SCHEMA) {
                $this->messageStreamCursors[$stream] = max($through, $this->messageStreamCursors[$stream] ?? 0);
                continue;
            }
            $message = $this->streamMessage($envelope);
            if ($message !== null) {
                $streams[$message->streamName][$message->position] ??= ['message' => $message, 'from' => $applied];
            }
        }
        foreach ($streams as $stream => $messages) {
            ksort($messages);
            $this->messageStreamMessages[$stream] = array_values(array_filter($messages,
                fn (int $position): bool => $position > ($this->messageStreamCursors[$stream] ?? 0), ARRAY_FILTER_USE_KEY));
        }
    }

    private function streamMessage(mixed $envelope): ?MessageStreamMessage
    {
        $payload = $envelope['payload_envelope'] ?? null;
        if (($envelope['schema'] ?? null) !== self::MESSAGE_STREAM_SCHEMA || !is_string($envelope['stream_name'] ?? null)
            || !is_string($envelope['message_id'] ?? null) || !is_int($envelope['position'] ?? null) || !is_array($payload)) {
            return null;
        }
        try {
            $arguments = $this->codec->decodeEnvelope($payload);
        } catch (\Throwable) {
            return null;
        }

        return is_array($arguments) && array_is_list($arguments)
            ? new MessageStreamMessage($envelope['stream_name'], $envelope['message_id'], $envelope['position'], $arguments) : null;
    }

    /** End the task at a step that this worker can't do, without showing the workflow an error. See RefusedStep. */
    private function refuse(WorkflowClaimAborted $refusal, string $step = ''): never
    {
        $this->assertActiveFiber();
        WorkflowFiberSuspension::suspend(new RefusedStep($refusal, step: $step));

        throw new LogicException('A refused step cannot return to the workflow.');
    }

    /**
     * @template T
     *
     * @param Closure(): T $encode
     * @return T
     */
    private function encodable(string $step, Closure $encode): mixed
    {
        try {
            return $encode();
        } catch (CodecException $failure) {
            throw $this->unencodableStep ??= new UnencodableStep($step, $failure);
        }
    }

    /** Encode what a step takes as it is at the call. The workflow may change it later. */
    private function encoded(WorkflowCommand $command): WorkflowCommand
    {
        try {
            return $command->preparePayloads($this->codec);
        } catch (Throwable $failure) {
            throw $this->unencodableStep ??= UnencodableStep::of($command, $failure);
        }
    }

    private function suspend(WorkflowCommand|ParallelWorkflowCommand $command): mixed
    {
        $this->assertActiveFiber();
        $this->raisePendingScopeCancellation();
        $author = $this->cancellationScopeId;
        $delivered = $this->deliveredScopeCancellations[$author] ?? null;
        if ($delivered !== null
            && !($command instanceof WorkflowCommand && (($command->isPreparedLocalActivity() && ($command->attributes['cancellation_scope_id'] ?? null) === $delivered->scopeId) || self::belongsToNoScope($command)))) {
            $scope = $this->stepScope();
        }

        if ($command instanceof WorkflowCommand) {
            $this->encoded($command);
        }

        $this->cancellationScopeId = $scope ?? $author;
        try {
            return $this->outcome($command, $author);
        } finally {
            $this->cancellationScopeId = $author;
        }
    }

    /** @param string|null $author the scope in which the workflow waits, if that isn't the one of the step */
    private function outcome(mixed $command, ?string $author = null): mixed
    {
        try {
            return WorkflowFiberSuspension::suspend($command);
        } catch (WorkflowCancelled $error) {
            // A wait outside for a step of a scope that has ended: that scope's error comes out here.
            $this->cancellationScopeId = $author ?? $this->cancellationScopeId;
            $this->receiveRunCancellationWith($error);
            throw $error;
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
            throw TimeoutCleanup::delivered(WorkflowCancelled::forContext($delivered->requestId, $delivered));
        }

        return $this->openScopeId();
    }

    /** Whether the workflow has already received the cancellation of its current scope, and no shield holds it back. */
    private function isInACancelledScope(): bool
    {
        return isset($this->deliveredScopeCancellations[$this->cancellationScopeId]) && !$this->isShieldedFrom($this->cancellationScopeId);
    }

    /** @internal The workflow got past a recorded step, so it isn't caught in a loop of steps that end at once. */
    public function passedRecordedStep(): void
    {
        $this->endedSteps = 0;
    }

    private function withCancellationScope(WorkflowCommand $command, bool $preparedLocal = false): WorkflowCommand
    {
        $this->raisePendingScopeCancellation();
        if (array_key_exists('cancellation_scope_id', $command->attributes)) {
            throw new \InvalidArgumentException('Operation scope membership is assigned by the workflow authoring boundary.');
        }
        // A prepared local activity in the cleanup of a cancelled scope stays in that scope, because the Server checks it
        // against the scope's cleanup time.
        $delivered = $preparedLocal && $this->isShieldedFrom($this->cancellationScopeId) ? $this->deliveredScopeCancellations[$this->cancellationScopeId] ?? null : null;
        $scope = $delivered === null ? $this->stepScope() : $delivered->scopeId;

        return $scope === 'root' ? $command : $command->withAttributes(['cancellation_scope_id' => $scope]);
    }

    /** A record that the Server keeps for the run, never for a scope, so a cancelled scope doesn't refuse it (sdk-php#819). */
    private static function belongsToNoScope(WorkflowCommand $command): bool
    {
        return in_array($command->type, ['record_side_effect', 'record_version_marker', 'upsert_memo', 'upsert_search_attributes'], true);
    }

    private function isInItsFiber(): bool
    {
        $current = Fiber::getCurrent();

        return $current !== null && $current === $this->execution?->get();
    }

    private function assertActiveFiber(): void
    {
        if (!$this->isInItsFiber()) {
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
