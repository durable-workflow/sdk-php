<?php

declare(strict_types=1);

namespace DurableWorkflow\Worker;

use Closure;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Exception\ActivityCodecError;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\ActivityResultTooLarge;
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\InvalidLocalActivityReport;
use DurableWorkflow\Exception\InvalidSignalName;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\FailureReportRefused;
use DurableWorkflow\Failure\LocalFailureReports;
use DurableWorkflow\Failure\ReportedMessage;
use DurableWorkflow\Transport\PayloadLimits;
use InvalidArgumentException;
use LogicException;
use Throwable;

/** A replayable command emitted when straight-line workflow code suspends. */
final class WorkflowCommand
{
    private const MAX_MEMO_ENTRIES = 100;
    private const MAX_MEMO_VALUE_SIZE_BYTES = 10_240;
    private const MAX_MEMO_TOTAL_SIZE_BYTES = 65_536;
    private const MEMO_KEY_PATTERN = '/^(?!-?[0-9]+$)[A-Za-z0-9_.:-]{1,64}$/D';
    /**
     * The start-to-close timeout of a local activity that sets no start-to-close,
     * schedule-to-close or heartbeat timeout. It matches Native's default for a
     * remote activity, so every new activity has a finite deadline
     * (durable-workflow/.github#528). Any explicit timeout replaces it.
     */
    public const DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT = 3600;
    private const MAX_LOCAL_ACTIVITY_ATTEMPTS = 100;
    private const MAX_LOCAL_ACTIVITY_EXCEPTION_TYPE_BYTES = 255;
    private const LOCAL_ACTIVITY_IDENTITY_FIELDS = ['activity_type', 'arguments_value', 'execution_mode'];
    private const REMOTE_ACTIVITY_OPTION_FIELDS = [
        'connection',
        'queue',
        'retry_policy',
        'start_to_close_timeout',
        'schedule_to_start_timeout',
        'schedule_to_close_timeout',
        'heartbeat_timeout',
        'worker_session',
        'cancellation_policy',
    ];
    private const LOCAL_ACTIVITY_OPTION_FIELDS = [
        'cancellation_policy',
        'retry_policy',
        'start_to_close_timeout',
        'schedule_to_close_timeout',
        'heartbeat_timeout',
    ];
    private const REMOTE_ACTIVITY_TIMEOUT_FIELDS = [
        'start_to_close_timeout',
        'schedule_to_start_timeout',
        'schedule_to_close_timeout',
        'heartbeat_timeout',
    ];
    private const MAX_TIMEOUT_CLEANUP_SECONDS = 86_400;
    private const CHILD_WORKFLOW_TIMEOUT_FIELDS = [
        'execution_timeout_seconds',
        'run_timeout_seconds',
    ];
    private const ACTIVITY_RETRY_POLICY_FIELDS = [
        'max_attempts',
        'backoff_seconds',
        'non_retryable_error_types',
    ];

    private ?PayloadCodec $preparedPayloadCodec = null;

    /** @var array<string, array{codec: string, blob: string}> */
    private array $preparedPayloads = [];

    /**
     * @param array<string, mixed> $attributes
     * @param (Closure(): mixed)|null $sideEffect
     * @param array{codec: string, blob: string}|null $localActivityArgumentsEnvelope
     * @param array{codec: string, blob: string}|null $localActivityResultEnvelope
     */
    public function __construct(
        public readonly string $type,
        public readonly string $historyShape,
        public readonly array $attributes = [],
        public readonly mixed $localResult = null,
        private readonly ?Closure $sideEffect = null,
        private readonly ?Closure $conditionPredicate = null,
        private readonly ?Closure $localActivity = null,
        public readonly ?string $versionResultKind = null,
        private readonly ?array $localActivityArgumentsEnvelope = null,
        private readonly ?array $localActivityResultEnvelope = null,
        public readonly ?ActivityResultKind $activityResultKind = null,
    ) {
    }

    /**
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     */
    public static function activity(
        string $activityType,
        array $arguments,
        array $options = [],
        ?ActivityResultKind $resultKind = null,
    ): self {
        return new self('schedule_activity', 'activity', array_merge(self::canonicalRemoteActivityOptions($options), [
            'activity_type' => $activityType,
            'arguments_value' => $arguments,
        ]), activityResultKind: $resultKind);
    }

    /**
     * @param array<string, mixed> $options
     * @return array<string, mixed>
     */
    public static function canonicalRemoteActivityOptions(array $options): array
    {
        self::assertRemoteActivityFields($options, self::REMOTE_ACTIVITY_OPTION_FIELDS, 'options');
        foreach (self::REMOTE_ACTIVITY_TIMEOUT_FIELDS as $field) {
            if (array_key_exists($field, $options)) {
                $options[$field] = WorkflowDuration::normalize($options[$field], "remote activity {$field}", 1);
            }
        }
        if (is_string($options['retry_policy'] ?? null) && trim($options['retry_policy']) === '') {
            unset($options['retry_policy']);
        }
        if (is_array($options['retry_policy'] ?? null)) {
            self::assertRemoteActivityFields($options['retry_policy'], self::ACTIVITY_RETRY_POLICY_FIELDS, 'retry_policy');
            $options['retry_policy'] = self::retryPolicyToSend($options['retry_policy']);
        }
        if (!array_key_exists('cancellation_policy', $options)) {
            return $options;
        }
        $policy = $options['cancellation_policy'];
        if ($policy instanceof CancellationPolicy) {
            $policy = $policy->value;
        }
        if (!is_string($policy) || CancellationPolicy::tryFrom($policy) === null) {
            throw new InvalidArgumentException('Remote activity cancellation_policy must be a supported policy.');
        }
        if ($policy === CancellationPolicy::Abandon->value
            && (!is_int($options['schedule_to_close_timeout'] ?? null) || $options['schedule_to_close_timeout'] < 1)) {
            throw new InvalidArgumentException('Remote activity Abandon requires a finite positive schedule_to_close_timeout.');
        }
        $options['cancellation_policy'] = $policy;

        return $options;
    }

    /**
     * The Server takes integers only, and settings from the environment are texts. An empty one isn't set.
     *
     * @param array<string, mixed> $policy
     * @return array<string, mixed>
     */
    private static function retryPolicyToSend(array $policy): array
    {
        $policy = array_filter($policy, static fn (mixed $value): bool => !is_string($value) || trim($value) !== '');
        if (isset($policy['max_attempts'])) {
            $policy['max_attempts'] = self::wholeNumber($policy['max_attempts'], 'max_attempts');
        }
        if (is_array($policy['backoff_seconds'] ?? null)) {
            $policy['backoff_seconds'] = array_map(static fn (mixed $seconds): mixed => self::wholeNumber($seconds, 'backoff_seconds'), $policy['backoff_seconds']);
        }

        return $policy;
    }

    private static function wholeNumber(mixed $value, string $field): mixed
    {
        if (!is_string($value) && !is_float($value)) {
            return $value;
        }

        return WorkflowDuration::wholeNumber($value) ?? throw new InvalidArgumentException(
            "Remote activity retry_policy.{$field} must be a whole number, such as 3. It is ".json_encode($value, JSON_PARTIAL_OUTPUT_ON_ERROR).'.');
    }

    /**
     * @param array<string, mixed> $values
     * @param list<string> $allowed
     */
    private static function assertRemoteActivityFields(array $values, array $allowed, string $subject): void
    {
        foreach (array_keys($values) as $field) {
            if (!in_array($field, $allowed, true)) {
                $verb = $subject === 'options' ? 'do' : 'does';
                throw new InvalidArgumentException("Remote activity {$subject} {$verb} not accept the {$field} field.");
            }
        }
    }

    public static function timer(int $seconds): self
    {
        return new self('start_timer', 'timer', ['delay_seconds' => max(0, $seconds)]);
    }

    /** @param array<string, mixed> $options */
    public static function serviceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        mixed $request,
        array $options = [],
    ): self {
        foreach ([$endpointName, $serviceName, $operationName] as $name) {
            if (trim($name) === '') {
                throw new InvalidArgumentException('Service endpoint, service and operation names must be non-empty.');
            }
        }
        $allowed = ['namespace', 'mode_override', 'wait_for', 'wait_timeout_seconds', 'idempotency_key',
            'target_workflow_instance_id', 'target_workflow_run_id', 'connection', 'queue', 'business_key',
            'labels', 'memo', 'search_attributes', 'duplicate_start_policy'];
        foreach (array_keys($options) as $key) {
            if (!in_array($key, $allowed, true)) {
                throw new InvalidArgumentException("Unsupported workflow service option {$key}. Caller authority is assigned by Server.");
            }
        }
        $options = array_filter($options, static fn (mixed $value): bool => $value !== null);
        $options += ['mode_override' => 'sync', 'wait_for' => 'completed'];
        if (isset($options['wait_timeout_seconds'])) {
            $options['wait_timeout_seconds'] = WorkflowDuration::normalize(
                $options['wait_timeout_seconds'],
                'service wait_timeout_seconds',
            );
        }
        if (!in_array($options['mode_override'], ['sync', 'async'], true)
            || !in_array($options['wait_for'], ['completed', 'accepted'], true)) {
            throw new InvalidArgumentException('Service mode_override must be sync or async, and wait_for must be completed or accepted.');
        }
        if (isset($options['wait_timeout_seconds'])
            && (!is_int($options['wait_timeout_seconds']) || $options['wait_timeout_seconds'] < 0)) {
            throw new InvalidArgumentException('Service wait_timeout_seconds must be a non-negative integer.');
        }

        return new self('start_service_operation', 'service_operation', [
            ...$options,
            'endpoint_name' => $endpointName, 'service_name' => $serviceName, 'operation_name' => $operationName,
            'request_payload_value' => $request,
            'metadata' => ['caller_sdk_language' => 'sdk-php'],
        ]);
    }

    /** @param Closure(): bool $predicate */
    public static function conditionWait(
        Closure $predicate,
        ?string $key,
        ?string $definitionFingerprint,
        ?int $timeoutSeconds,
    ): self {
        return new self('open_condition_wait', 'condition_wait', array_filter([
            'condition_key' => $key,
            'condition_definition_fingerprint' => $definitionFingerprint,
            'timeout_seconds' => $timeoutSeconds,
        ], static fn (mixed $value): bool => $value !== null), conditionPredicate: $predicate);
    }

    /** @internal The replayer evaluates predicates only when no recorded outcome decides the wait. */
    public function conditionSatisfied(): bool
    {
        if ($this->type !== 'open_condition_wait' || $this->conditionPredicate === null) {
            throw new LogicException('Only a condition-wait command has a predicate.');
        }

        return ($this->conditionPredicate)() === true;
    }

    /** @internal V1 remains strict even when a new command would write v2. */
    public function conditionDefinitionMatches(string $recorded): bool
    {
        return $recorded === ($this->attributes['condition_definition_fingerprint'] ?? null)
            || ($this->conditionPredicate !== null
                && preg_match('/\Asha256:[a-f0-9]{64}\z/', $recorded) === 1
                && ConditionWaitDefinition::legacyFingerprint($this->conditionPredicate) === $recorded);
    }

    /**
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     */
    public static function childWorkflow(
        string $workflowType,
        array $arguments,
        array $options = [],
        ?ActivityResultKind $resultKind = null,
    ): self {
        if (array_key_exists('await', $options)) {
            throw new InvalidArgumentException('Child workflow await is chosen by the API: use startChildWorkflow() for a committed start handle.');
        }
        if (array_key_exists('workflow_id', $options)) {
            $id = $options['workflow_id'];
            if (!is_string($id) || strlen($id) > 128 || preg_match('/\A[A-Za-z0-9._:-]+\z/', $id) !== 1) {
                throw new InvalidArgumentException('Child workflow_id must be a non-empty URL-safe string of at most 128 characters.');
            }
        }
        if (is_array($options['retry_policy'] ?? null)) {
            $options['retry_policy'] = self::childRetryPolicyToSend($options['retry_policy']);
        }
        // The Server's own default is abandon, for SDKs that send no policy (durable-workflow/.github#1002).
        $policies = self::canonicalChildWorkflowPolicies($options) + ['cancellation_policy' => CancellationPolicy::TryCancel->value];
        unset($options['parent_close_policy'], $options['cancellation_policy']);
        foreach (self::CHILD_WORKFLOW_TIMEOUT_FIELDS as $field) {
            if (array_key_exists($field, $options)) {
                $options[$field] = WorkflowDuration::normalize($options[$field], "child workflow {$field}", 1);
            }
        }
        if (array_key_exists('timeout_cleanup_seconds', $options)) {
            $options['timeout_cleanup_seconds'] = self::childTimeoutCleanup($options);
        }

        return new self('start_child_workflow', 'child_workflow', array_merge($options, $policies, [
            'workflow_type' => $workflowType,
            'arguments_value' => $arguments,
        ]), activityResultKind: $resultKind);
    }

    /**
     * Numbers as text or as 2.0 become integers, as for an activity. What isn't a number stays as it is: the Server
     * refuses it, and the run waits for corrected code.
     *
     * @param array<string, mixed> $policy
     * @return array<string, mixed>
     */
    private static function childRetryPolicyToSend(array $policy): array
    {
        $number = static fn (mixed $value): mixed => is_string($value) || is_float($value) ? WorkflowDuration::wholeNumber($value) ?? $value : $value;
        $policy = array_filter($policy, static fn (mixed $value): bool => !is_string($value) || trim($value) !== '');
        foreach (array_intersect_key($policy, ['max_attempts' => true, 'backoff_seconds' => true]) as $field => $value) {
            $policy[$field] = is_array($value) ? array_map($number, $value) : $number($value);
        }

        return $policy;
    }

    /**
     * The child's own timeout cleanup allowance (sdk-php#754): 1 to 86,400 seconds in any duration
     * form, shorter than each child timeout the options set. The parent's allowance never carries over.
     *
     * @param array<string, mixed> $options timeouts already normalized
     */
    private static function childTimeoutCleanup(array $options): int
    {
        $allowance = WorkflowDuration::normalize($options['timeout_cleanup_seconds'], 'child workflow timeout_cleanup_seconds', 1);
        if (!is_int($allowance) || $allowance < 1 || $allowance > self::MAX_TIMEOUT_CLEANUP_SECONDS) {
            throw new InvalidArgumentException('Child workflow timeout_cleanup_seconds must be a whole number of seconds from 1 to 86400.');
        }
        foreach (['execution' => 'execution_timeout_seconds', 'run' => 'run_timeout_seconds'] as $kind => $field) {
            $timeout = $options[$field] ?? null;
            if (is_int($timeout) && $allowance >= $timeout) {
                throw new InvalidArgumentException(
                    "Child workflow timeout_cleanup_seconds ({$allowance} s) must be shorter than its {$kind} timeout ({$timeout} s).");
            }
        }

        return $allowance;
    }

    /**
     * @internal Waits on a started child's recorded resolution. The replayer
     * resolves it from history; it is never sent to the runtime.
     */
    public static function awaitChildWorkflow(int $sequence, ?ActivityResultKind $resultKind = null): self
    {
        return new self('await_child_workflow', 'child_workflow', ['sequence' => $sequence], activityResultKind: $resultKind);
    }

    /**
     * Accept typed policies and their portable string values without changing omitted defaults.
     *
     * @param array<string, mixed> $options
     * @return array<string, string>
     */
    public static function canonicalChildWorkflowPolicies(array $options): array
    {
        $policies = [];
        foreach (['parent_close_policy' => ParentClosePolicy::class, 'cancellation_policy' => CancellationPolicy::class] as $field => $enum) {
            $value = $options[$field] ?? null;
            if ($value === null) {
                continue;
            }
            if ($value instanceof $enum) {
                $value = $value->value;
            }
            if (!is_string($value) || $enum::tryFrom($value) === null) {
                throw new InvalidArgumentException("Child workflow {$field} must be a supported policy.");
            }
            $policies[$field] = $value;
        }

        return $policies;
    }

    /**
     * Signal another workflow in this namespace (Server signal-external-workflow
     * contract). The arguments travel as the Avro payload envelope, as for a
     * child start; no arguments is an encoded empty array.
     *
     * @param array<array-key, mixed> $arguments positional values; a map is refused
     */
    public static function signalExternalWorkflow(
        string $workflowId,
        string $signalName,
        array $arguments = [],
        ?string $runId = null,
    ): self {
        $length = preg_match_all('/./su', $workflowId);
        if ($length === false || $length < 1 || $length > 191 || trim($workflowId) === '') {
            throw new InvalidArgumentException('The target workflow ID must be a non-blank string of 1 to 191 characters.');
        }
        InvalidSignalName::assertValid($signalName);
        if ($runId !== null && trim($runId) === '') {
            throw new InvalidArgumentException('The target run ID must be null or a non-blank string.');
        }
        if (!array_is_list($arguments)) {
            throw new InvalidArgumentException('Signal arguments must be a list of positional values.');
        }

        return new self('signal_external_workflow', 'external_signal', [
            'workflow_id' => $workflowId,
            'run_id' => $runId,
            'signal_name' => $signalName,
            'arguments_value' => $arguments,
        ]);
    }

    /**
     * Request a cancellation scope's cancellation (Server cancellation_scopes v1).
     * The command takes the next authored sequence and replays against
     * ScopeCancellationRequested at that sequence.
     */
    public static function requestScopeCancellation(string $scopeId, ?string $reason = null, ?int $cleanupTimeoutSeconds = null, ?string $updateId = null): self
    {
        if ($scopeId === '' || $scopeId === 'root') {
            throw new InvalidArgumentException('Scope cancellation names an opened scope, never root.');
        }
        $characters = $reason === null ? 0 : preg_match_all('/./su', $reason);
        if ($characters === false || $characters > 1000) {
            throw new InvalidArgumentException('Scope cancellation reason must be valid UTF-8 of at most 1000 characters.');
        }
        if ($cleanupTimeoutSeconds !== null && ($cleanupTimeoutSeconds < 1 || $cleanupTimeoutSeconds > 3600)) {
            throw new InvalidArgumentException('Scope cancellation cleanup_timeout_seconds must be from 1 to 3600.');
        }

        return new self('request_scope_cancellation', 'scope_cancellation', array_filter([
            'scope_id' => $scopeId,
            'reason' => $reason,
            'cleanup_timeout_seconds' => $cleanupTimeoutSeconds,
            'update_id' => $updateId,
        ], static fn (mixed $value): bool => $value !== null));
    }

    /** @param callable(): mixed $operation */
    public static function sideEffect(callable $operation): self
    {
        return new self(
            'record_side_effect',
            'side_effect',
            sideEffect: Closure::fromCallable($operation),
        );
    }

    /**
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     * @param callable(string, list<mixed>, array<string, mixed>): array<string, mixed> $executor
     */
    public static function localActivity(
        string $activityType,
        array $arguments,
        array $options,
        callable $executor,
    ): self {
        $activityType = trim($activityType);
        if ($activityType === '') {
            throw new InvalidArgumentException('Local activity type must be a non-empty string.');
        }

        return new self(
            'record_local_activity',
            'activity',
            [
                'activity_type' => $activityType,
                'arguments_value' => $arguments,
                'execution_mode' => 'local',
                ...self::canonicalLocalActivityOptions($options),
            ],
            localActivity: Closure::fromCallable($executor),
        );
    }

    /**
     * Whether the Server records this local activity before it starts. In a group, it records every one of them so.
     */
    public function isPreparedLocalActivity(): bool
    {
        return $this->type === 'record_local_activity'
            && (isset($this->attributes['cancellation_scope_id']) || isset($this->attributes['cancellation_policy']));
    }

    /**
     * Validate and canonicalize the bounded record_local_activity authoring options.
     *
     * @param array<string, mixed> $options
     * @return array<string, mixed>
     */
    public static function canonicalLocalActivityOptions(array $options): array
    {
        foreach ($options as $field => $_value) {
            if (in_array($field, self::LOCAL_ACTIVITY_IDENTITY_FIELDS, true)) {
                throw new InvalidArgumentException("Local activity option {$field} is fixed by the SDK and cannot be overridden.");
            }
            if (!in_array($field, self::LOCAL_ACTIVITY_OPTION_FIELDS, true)) {
                throw new InvalidArgumentException("Local activities do not accept the {$field} option.");
            }
        }

        $canonical = [];
        if (array_key_exists('cancellation_policy', $options)) {
            $policy = $options['cancellation_policy'];
            $policy = $policy instanceof CancellationPolicy ? $policy->value : $policy;
            if (!in_array($policy, [CancellationPolicy::TryCancel->value, CancellationPolicy::WaitCancellationCompleted->value], true)) {
                throw new InvalidArgumentException('The cancellation_policy of a local activity must be TryCancel or WaitCancellationCompleted.');
            }
            $canonical['cancellation_policy'] = $policy;
        }
        if (array_key_exists('retry_policy', $options) && $options['retry_policy'] !== null) {
            $canonicalRetryPolicy = self::canonicalLocalActivityRetryPolicy($options['retry_policy']);
            if ($canonicalRetryPolicy !== []) {
                $canonical['retry_policy'] = $canonicalRetryPolicy;
            }
        }

        foreach (['start_to_close_timeout', 'schedule_to_close_timeout', 'heartbeat_timeout'] as $field) {
            if (!array_key_exists($field, $options) || $options[$field] === null) {
                continue;
            }
            $value = WorkflowDuration::normalize($options[$field], "local activity {$field}", 1);
            if (!is_int($value) || $value < 1) {
                throw new InvalidArgumentException("Local activity {$field} must be a positive integer when provided.");
            }
            $canonical[$field] = $value;
        }

        if (!isset($canonical['start_to_close_timeout'])
            && !isset($canonical['schedule_to_close_timeout'])
            && !isset($canonical['heartbeat_timeout'])) {
            $canonical['start_to_close_timeout'] = self::DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT;
        }

        $startToClose = $canonical['start_to_close_timeout'] ?? null;
        $scheduleToClose = $canonical['schedule_to_close_timeout'] ?? null;
        $heartbeat = $canonical['heartbeat_timeout'] ?? null;
        if ($startToClose !== null && $scheduleToClose !== null && $scheduleToClose < $startToClose) {
            throw new InvalidArgumentException(
                'Local activity schedule_to_close_timeout must be greater than or equal to start_to_close_timeout.',
            );
        }
        if ($startToClose !== null && $heartbeat !== null && $heartbeat > $startToClose) {
            throw new InvalidArgumentException(
                'Local activity heartbeat_timeout must be less than or equal to start_to_close_timeout.',
            );
        }

        return $canonical;
    }

    /** @return array<string, mixed> */
    private static function canonicalLocalActivityRetryPolicy(mixed $retryPolicy): array
    {
        if (!is_array($retryPolicy) || ($retryPolicy !== [] && array_is_list($retryPolicy))) {
            throw new InvalidArgumentException('Local activity retry_policy must be an object when provided.');
        }
        foreach ($retryPolicy as $field => $_value) {
            if (!is_string($field) || !in_array($field, self::ACTIVITY_RETRY_POLICY_FIELDS, true)) {
                $name = is_string($field) ? $field : get_debug_type($field);

                throw new InvalidArgumentException("Local activity retry_policy does not accept the {$name} field.");
            }
        }

        $canonical = [];
        $maxAttempts = 1;
        if (array_key_exists('max_attempts', $retryPolicy)) {
            $maxAttempts = $retryPolicy['max_attempts'];
            if (!is_int($maxAttempts) || $maxAttempts < 1 || $maxAttempts > self::MAX_LOCAL_ACTIVITY_ATTEMPTS) {
                throw new InvalidArgumentException(sprintf(
                    'Local activity retry_policy.max_attempts must be an integer between 1 and %d.',
                    self::MAX_LOCAL_ACTIVITY_ATTEMPTS,
                ));
            }
            $canonical['max_attempts'] = $maxAttempts;
        }

        if (array_key_exists('backoff_seconds', $retryPolicy)) {
            $backoff = $retryPolicy['backoff_seconds'];
            if (!is_array($backoff) || !array_is_list($backoff)) {
                throw new InvalidArgumentException(
                    'Local activity retry_policy.backoff_seconds must be an ordered list of non-negative integers.',
                );
            }
            foreach ($backoff as $seconds) {
                if (!is_int($seconds) || $seconds < 0) {
                    throw new InvalidArgumentException(
                        'Local activity retry_policy.backoff_seconds entries must be non-negative integers.',
                    );
                }
            }
            if (count($backoff) > $maxAttempts - 1) {
                throw new InvalidArgumentException(
                    'Local activity retry_policy.backoff_seconds cannot exceed the number of possible retries.',
                );
            }
            $canonical['backoff_seconds'] = $backoff;
        }

        if (array_key_exists('non_retryable_error_types', $retryPolicy)) {
            $types = $retryPolicy['non_retryable_error_types'];
            if (!is_array($types) || !array_is_list($types)) {
                throw new InvalidArgumentException(
                    'Local activity retry_policy.non_retryable_error_types must be an ordered list of strings.',
                );
            }
            $canonicalTypes = [];
            foreach ($types as $type) {
                if (!is_string($type) || trim($type) === '') {
                    throw new InvalidArgumentException(
                        'Local activity retry_policy.non_retryable_error_types entries must be non-empty strings.',
                    );
                }
                $canonicalTypes[] = trim($type);
            }
            $canonical['non_retryable_error_types'] = array_values(array_unique($canonicalTypes));
        }

        return $canonical;
    }

    /**
     * @internal Execute a local activity only after replay found no recorded terminal event.
     *
     * @param (Closure(array<string, mixed>): array<string, mixed>)|null $storeFirst stores arguments that don't fit inline
     */
    public function resolveLocalActivity(PayloadCodec $codec, ?PayloadLimits $limits = null, ?Closure $storeFirst = null): self
    {
        if ($this->type !== 'record_local_activity' || $this->localActivity === null) {
            throw new LogicException('Only a local-activity command has an in-process executor.');
        }

        $activityType = (string) ($this->attributes['activity_type'] ?? '');
        $arguments = is_array($this->attributes['arguments_value'] ?? null)
            ? array_values($this->attributes['arguments_value'])
            : [];
        $options = $this->attributes;
        unset($options['activity_type'], $options['arguments_value'], $options['execution_mode']);

        // Materialize the durable input before invoking application code. If
        // the value is unsupported, no local side effect has run and task
        // redelivery remains safe.
        $argumentsEnvelope = $this->payloadEnvelope($codec, 'arguments_value', $arguments);
        $preExecutionWire = $this->attributes;
        unset($preExecutionWire['arguments_value']);
        $preExecutionWire = array_merge(
            ['type' => $this->type],
            $preExecutionWire,
            ['arguments' => $argumentsEnvelope],
        );
        json_encode($preExecutionWire, JSON_THROW_ON_ERROR);
        $tooLarge = $limits?->refusal(strlen($argumentsEnvelope['blob']));
        if ($tooLarge !== null) {
            throw new CodecException(UnencodableStep::PREFIX.$tooLarge);
        }
        if ($limits !== null && $storeFirst !== null && strlen($argumentsEnvelope['blob']) > $limits->inline) {
            $argumentsEnvelope = $storeFirst($argumentsEnvelope);
            $preExecutionWire['arguments'] = $argumentsEnvelope;
        }

        try {
            $outcome = ($this->localActivity)($activityType, $arguments, $options);
        } catch (Throwable $exception) {
            if ($exception instanceof WorkflowClaimAborted || $exception instanceof FailureReportRefused) {
                throw $exception;
            }
            if ($exception instanceof ServerException && $exception->isStorageAdmissionFailure()) {
                throw $exception;
            }
            $message = trim(ReportedMessage::of($exception->getMessage(), $exception::class));
            $outcome = [
                'outcome' => 'failed',
                'message' => $message,
                'exception_type' => $exception::class,
                'non_retryable' => true,
                'attempts' => [[
                    'attempt_number' => 1,
                    'outcome' => 'failed',
                    'duration_ms' => 0,
                    'message' => $message,
                    'exception_type' => $exception::class,
                    'non_retryable' => true,
                    'heartbeats' => [],
                ]],
            ];
        }
        $status = is_string($outcome['outcome'] ?? null) ? $outcome['outcome'] : 'failed';
        $resultEnvelope = null;
        if ($status === 'completed') {
            try {
                $resultEnvelope = $codec->envelope($outcome['result'] ?? null);
            } catch (Throwable $exception) {
                $outcome = self::failedByItsResult($outcome, new ActivityCodecError(UnencodableStep::ofResult($exception)));
                $status = 'failed';
            }
            $tooLarge = $resultEnvelope === null ? null : $limits?->refusal(strlen($resultEnvelope['blob']));
            if ($tooLarge !== null) {
                $outcome = self::failedByItsResult($outcome, new ActivityResultTooLarge($tooLarge));
                $status = 'failed';
                $resultEnvelope = null;
            }
        }
        if ($status !== 'completed' && self::hasOverlongLocalActivityExceptionType($outcome)) {
            $outcome = self::invalidLocalActivityOutcome(
                'Local activity failure metadata exceeded the published exception type limit.',
            );
            $status = 'failed';
            $resultEnvelope = null;
        }

        $postExecutionWire = array_merge($outcome, $preExecutionWire);
        unset($postExecutionWire['result']);
        if ($status === 'completed' && $resultEnvelope !== null) {
            $postExecutionWire['result'] = $resultEnvelope;
        }
        try {
            json_encode($postExecutionWire, JSON_THROW_ON_ERROR);
        } catch (Throwable) {
            $outcome = self::jsonUnsafeLocalActivityOutcome();
            $status = 'failed';
            $resultEnvelope = null;
        }

        $outcome = LocalFailureReports::bound($outcome);
        $failureClass = $status === 'timed_out' ? ActivityTimedOut::class : ActivityFailed::class;
        $failure = $outcome;
        if (isset($outcome['failure_details'])) {
            unset($failure['failure_details']);
            $failure['exception'] = [
                'details' => $outcome['failure_details'],
                'details_payload_codec' => 'avro',
            ];
        }
        $result = $status === 'completed'
            ? ($outcome['result'] ?? null)
            : new $failureClass(
                is_string($outcome['message'] ?? null) ? $outcome['message'] : 'Local activity failed.',
                $activityType,
                is_string($outcome['exception_type'] ?? null) ? $outcome['exception_type'] : null,
                (bool) ($outcome['non_retryable'] ?? false),
                $failure,
            );

        $attributes = array_merge($outcome, $this->attributes);
        unset($attributes['result']);
        if ($status === 'completed') {
            $attributes['result_value'] = $outcome['result'] ?? null;
        } else {
            unset($attributes['result_value']);
        }

        return new self(
            $this->type,
            $this->historyShape,
            $attributes,
            $result,
            localActivityArgumentsEnvelope: $argumentsEnvelope,
            localActivityResultEnvelope: $resultEnvelope,
        );
    }

    /**
     * Replace a completed attempt whose result cannot cross the durable codec
     * boundary with an authoritative terminal failure. The activity must not
     * be retried because its side effect has already happened.
     *
     * @param array<string, mixed> $outcome
     * @return array<string, mixed>
     */
    private static function failedByItsResult(array $outcome, ActivityFailure $failure): array
    {
        $attempts = is_array($outcome['attempts'] ?? null) && array_is_list($outcome['attempts'])
            ? $outcome['attempts']
            : [];
        $lastPosition = max(0, count($attempts) - 1);
        $attempt = isset($attempts[$lastPosition]) && is_array($attempts[$lastPosition])
            ? $attempts[$lastPosition]
            : [];
        unset($attempt['retry_reason'], $attempt['backoff_seconds'], $attempt['timeout_kind']);
        $attempt['attempt_number'] = is_int($attempt['attempt_number'] ?? null)
            ? $attempt['attempt_number']
            : $lastPosition + 1;
        $attempt['outcome'] = 'failed';
        $attempt['message'] = $failure->getMessage();
        $attempt['exception_type'] = $failure->failureType;
        $attempt['non_retryable'] = true;
        $attempt['heartbeats'] = is_array($attempt['heartbeats'] ?? null)
            && array_is_list($attempt['heartbeats'])
            ? $attempt['heartbeats']
            : [];
        $attempts[$lastPosition] = $attempt;

        unset($outcome['result'], $outcome['timeout_kind']);

        return array_merge($outcome, [
            'outcome' => 'failed',
            'message' => $failure->getMessage(),
            'exception_type' => $failure->failureType,
            'non_retryable' => true,
            'attempts' => array_values($attempts),
        ]);
    }

    /**
     * Record a terminal, non-retryable failure after application code produced
     * outcome metadata that cannot cross the HTTP JSON document boundary.
     *
     * @return array<string, mixed>
     */
    private static function jsonUnsafeLocalActivityOutcome(): array
    {
        return self::invalidLocalActivityOutcome(
            'Local activity failure metadata could not be encoded for the HTTP JSON wire boundary.',
        );
    }

    /** @param array<string, mixed> $outcome */
    private static function hasOverlongLocalActivityExceptionType(array $outcome): bool
    {
        if (is_string($outcome['exception_type'] ?? null)
            && strlen($outcome['exception_type']) > self::MAX_LOCAL_ACTIVITY_EXCEPTION_TYPE_BYTES
        ) {
            return true;
        }

        $attempts = $outcome['attempts'] ?? null;
        if (!is_array($attempts)) {
            return false;
        }

        foreach ($attempts as $attempt) {
            if (is_array($attempt)
                && is_string($attempt['exception_type'] ?? null)
                && strlen($attempt['exception_type']) > self::MAX_LOCAL_ACTIVITY_EXCEPTION_TYPE_BYTES
            ) {
                return true;
            }
        }

        return false;
    }

    /** @return array<string, mixed> */
    private static function invalidLocalActivityOutcome(string $message): array
    {

        return [
            'outcome' => 'failed',
            'message' => $message,
            'exception_type' => InvalidLocalActivityReport::class,
            'non_retryable' => true,
            'attempts' => [[
                'attempt_number' => 1,
                'outcome' => 'failed',
                'duration_ms' => 0,
                'message' => $message,
                'exception_type' => InvalidLocalActivityReport::class,
                'non_retryable' => true,
                'heartbeats' => [],
            ]],
        ];
    }

    /** @internal Side effects are evaluated by the replayer only after history matching. */
    public function resolveSideEffect(): self
    {
        if ($this->type !== 'record_side_effect' || $this->sideEffect === null) {
            throw new LogicException('Only a deferred side-effect command can be resolved.');
        }

        $value = ($this->sideEffect)();

        return new self(
            $this->type,
            $this->historyShape,
            array_merge($this->attributes, ['result_value' => $value]),
            $value,
        );
    }

    /** @param array<string, mixed> $directive */
    public static function workflowStream(array $directive): self
    {
        return new self(
            'record_side_effect',
            'side_effect',
            ['workflow_stream' => $directive],
            sideEffect: static fn (): mixed => null,
        );
    }

    /** @internal Copy this command without one attribute. */
    public function withoutAttribute(string $name): self
    {
        $attributes = $this->attributes;
        unset($attributes[$name]);

        return $this->copyWithAttributes($attributes);
    }

    /** @param array<string, mixed> $attributes */
    public function withAttributes(array $attributes): self
    {
        return $this->copyWithAttributes(array_merge($this->attributes, $attributes));
    }

    /** @internal The same step in this cancellation scope. */
    public function inScope(string $scopeId): self
    {
        $attributes = array_diff_key($this->attributes, ['cancellation_scope_id' => true]);

        return $this->copyWithAttributes($scopeId === 'root' ? $attributes : $attributes + ['cancellation_scope_id' => $scopeId]);
    }

    /** @param array<string, mixed> $attributes */
    private function copyWithAttributes(array $attributes): self
    {
        $copy = new self(
            $this->type,
            $this->historyShape,
            $attributes,
            $this->localResult,
            $this->sideEffect,
            $this->conditionPredicate,
            $this->localActivity,
            $this->versionResultKind,
            $this->localActivityArgumentsEnvelope,
            $this->localActivityResultEnvelope,
            $this->activityResultKind,
        );
        $copy->preparedPayloadCodec = $this->preparedPayloadCodec;
        foreach ($this->preparedPayloads as $field => $envelope) {
            if (array_key_exists($field, $attributes) && $attributes[$field] === $this->attributes[$field]) {
                $copy->preparedPayloads[$field] = $envelope;
            }
        }

        return $copy;
    }

    public static function versionMarker(
        string $changeId,
        int $minSupported,
        int $maxSupported,
        string $resultKind,
    ): self {
        return new self(
            'record_version_marker',
            'version_marker',
            [
                'change_id' => $changeId,
                'version' => $maxSupported,
                'min_supported' => $minSupported,
                'max_supported' => $maxSupported,
            ],
            $maxSupported,
            versionResultKind: $resultKind,
        );
    }

    /** @internal Resolve the public helper's return type from one durable version decision. */
    public function versionResult(int $version): int|bool|null
    {
        if ($this->type !== 'record_version_marker' || $this->versionResultKind === null) {
            throw new LogicException('Only a version-marker command has a version result.');
        }

        return match ($this->versionResultKind) {
            'patched' => $version === 1,
            'deprecate_patch' => null,
            default => $version,
        };
    }

    /** @param list<mixed> $arguments */
    public static function continueAsNew(
        array $arguments,
        ?string $workflowType = null,
        ?string $taskQueue = null,
        ?ContinueAsNewTargetBuild $targetBuild = null,
    ): self {
        return new self('continue_as_new', 'terminal', [
            'arguments_value' => $arguments,
            'workflow_type' => $workflowType,
            'queue' => $taskQueue,
            ...($targetBuild === null ? [] : ['target_build' => $targetBuild->value]),
        ]);
    }

    /**
     * @param array<string, mixed> $attributes
     * @param array<string, string>|null $attributeTypes
     */
    public static function upsertSearchAttributes(array $attributes, ?array $attributeTypes = null): self
    {
        $attributes = SearchAttributeTypes::toSend($attributes, $attributeTypes);
        $identity = ['attributes' => $attributes];
        if ($attributeTypes !== null) {
            $identity['attribute_types'] = SearchAttributeTypes::canonical($attributes, $attributeTypes);
        }

        return new self('upsert_search_attributes', 'search_attributes', $identity);
    }

    /** @param array<string, mixed> $entries */
    public static function upsertMemo(array $entries): self
    {
        return new self('upsert_memo', 'memo', ['entries' => self::canonicalMemoEntries($entries)]);
    }

    /**
     * Validate and canonicalize the language-neutral memo patch. The wire
     * serializer wraps the whole map in the public Avro payload envelope.
     *
     * @param array<array-key, mixed> $entries
     * @return array<string, mixed>
     */
    public static function canonicalMemoEntries(array $entries): array
    {
        if ($entries === []) {
            throw new LogicException('Workflow memo updates require at least one entry.');
        }
        if (count($entries) > self::MAX_MEMO_ENTRIES) {
            throw new LogicException(sprintf(
                'Workflow memo updates may contain at most %d entries.',
                self::MAX_MEMO_ENTRIES,
            ));
        }

        $canonical = [];
        foreach ($entries as $key => $value) {
            if (!is_string($key) || preg_match(self::MEMO_KEY_PATTERN, $key) !== 1) {
                throw new LogicException(
                    'Workflow memo keys must match ^(?!-?[0-9]+$)[A-Za-z0-9_.:-]{1,64}$.',
                );
            }
            $value = self::canonicalMemoValue($value);
            if (self::avroEncodedSize($value) > self::MAX_MEMO_VALUE_SIZE_BYTES) {
                throw new LogicException(sprintf(
                    'Workflow memo value %s exceeds the %d-byte limit.',
                    $key,
                    self::MAX_MEMO_VALUE_SIZE_BYTES,
                ));
            }
            $canonical[$key] = $value;
        }
        ksort($canonical, SORT_STRING);

        if (self::avroEncodedSize($canonical) > self::MAX_MEMO_TOTAL_SIZE_BYTES) {
            throw new LogicException(sprintf(
                'Workflow memo update exceeds the %d-byte total limit.',
                self::MAX_MEMO_TOTAL_SIZE_BYTES,
            ));
        }

        return $canonical;
    }

    private static function canonicalMemoValue(mixed $value): mixed
    {
        if ($value instanceof AvroBinaryValue) {
            return $value;
        }
        if ($value instanceof AvroMapValue) {
            $pairs = array_map(
                static fn (array $pair): array => [$pair[0], self::canonicalMemoValue($pair[1])],
                $value->pairs,
            );
            usort($pairs, static fn (array $left, array $right): int => strcmp($left[0], $right[0]));

            return AvroMapValue::fromPairs($pairs);
        }
        if (!is_array($value)) {
            return $value;
        }

        $canonical = [];
        foreach ($value as $key => $nested) {
            $canonical[$key] = self::canonicalMemoValue($nested);
        }
        if (!array_is_list($canonical)) {
            ksort($canonical, SORT_STRING);
        }

        return $canonical;
    }

    private static function avroEncodedSize(mixed $value): int
    {
        $bytes = base64_decode((new AvroPayloadCodec())->encode($value), true);
        if ($bytes === false) {
            throw new LogicException('Workflow memo Avro encoding did not return strict base64.');
        }

        return strlen($bytes);
    }

    /** @internal Encode what the step takes, as it is at the call. */
    public function preparePayloads(PayloadCodec $codec): self
    {
        if ($this->preparedPayloadCodec !== $codec) {
            $this->preparedPayloads = [];
            $this->preparedPayloadCodec = $codec;
        }
        $fields = $this->type === 'upsert_memo' ? ['entries'] : ['arguments_value', 'request_payload_value'];
        foreach ($fields as $field) {
            if (array_key_exists($field, $this->attributes)) {
                $this->preparedPayloads[$field] ??= $codec->envelope($this->attributes[$field]);
            }
        }

        return $this;
    }

    /** @return array{codec: string, blob: string} */
    private function payloadEnvelope(PayloadCodec $codec, string $field, mixed $value): array
    {
        if ($this->preparedPayloadCodec === $codec && isset($this->preparedPayloads[$field])) {
            return $this->preparedPayloads[$field];
        }

        return $codec->envelope($value);
    }

    /** @return array<string, mixed> */
    public function toWire(PayloadCodec $codec, string $defaultTaskQueue): array
    {
        $wire = ['type' => $this->type];
        foreach ($this->attributes as $key => $value) {
            if ($key === 'attribute_types' && $value === []) {
                // An all-deletion update has no wire type declarations, but its
                // empty authored identity still constrains recorded type maps.
                continue;
            }
            if ($key === 'request_payload_value') {
                $wire['request_payload'] = $this->payloadEnvelope($codec, $key, $value);
                continue;
            }
            if ($key === 'arguments_value') {
                $wire['arguments'] = $this->type === 'record_local_activity'
                    && $this->localActivityArgumentsEnvelope !== null
                    ? $this->localActivityArgumentsEnvelope
                    : $this->payloadEnvelope($codec, $key, $value);
                continue;
            }
            if ($key === 'result_value') {
                $wire['result'] = match (true) {
                    $this->type === 'record_side_effect' => $codec->encode($value),
                    $this->type === 'record_local_activity' && $this->localActivityResultEnvelope !== null
                        => $this->localActivityResultEnvelope,
                    default => $codec->envelope($value),
                };
                continue;
            }
            if ($this->type === 'upsert_memo' && $key === 'entries') {
                $wire['entries'] = $this->payloadEnvelope($codec, $key, $value);
                continue;
            }
            if ($value === null) {
                continue;
            }
            $wire[$key] = $value;
        }
        if (in_array($this->type, ['schedule_activity', 'start_child_workflow', 'continue_as_new'], true)
            && !isset($wire['queue'])) {
            $wire['queue'] = $defaultTaskQueue;
        }

        return $wire;
    }
}
