<?php

declare(strict_types=1);

namespace DurableWorkflow;

use DurableWorkflow\Exception\ActivityCancelled;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\ActivityResultNotSent;
use DurableWorkflow\Exception\ActivityResultTooLarge;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Exception\ExternalPayloadException;
use DurableWorkflow\Exception\FailureReportRefused;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\InvalidLocalActivityReport;
use DurableWorkflow\Exception\InvalidWorkerDefinition;
use DurableWorkflow\Exception\LocalActivityTimedOut;
use DurableWorkflow\Exception\NonDeterministicWorkflow;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowEntryArgumentsMismatch;
use DurableWorkflow\Exception\SagaCompensationFailed;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\StepNeverStarted;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\UpdateArgumentDecodeFailed;
use DurableWorkflow\Exception\UnsupportedSdkBehaviorFlag;
use DurableWorkflow\Exception\UpdateValidatorCommandRefused;
use DurableWorkflow\Exception\WorkflowTaskCompletionTooLarge;
use DurableWorkflow\Exception\WorkflowTaskHistoryLimitExceeded;
use DurableWorkflow\Failure\ActivityFailureClassification;
use DurableWorkflow\Failure\LocalActivityFailureDetails;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityDelivery;
use DurableWorkflow\Worker\ActivityHeartbeatResume;
use DurableWorkflow\Worker\ActivityLeaseProcess;
use DurableWorkflow\Worker\ActivityLeaseMaintainer;
use DurableWorkflow\Worker\ActivityLeaseAuthority;
use DurableWorkflow\Worker\ActivityLeaseMaintenanceException;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\TaskFaults;
use DurableWorkflow\Worker\RefusedTokens;
use DurableWorkflow\Worker\TransientFailure;
use DurableWorkflow\Worker\ActivityExecutionFailure;
use DurableWorkflow\Failure\ActivityFailureCauses;
use DurableWorkflow\Worker\ArgumentCheck;
use DurableWorkflow\Worker\ArgumentComparison;
use DurableWorkflow\Worker\CapabilityManifest;
use DurableWorkflow\Worker\ParallelGroupPolicies;
use DurableWorkflow\Worker\CancellationHistory;
use DurableWorkflow\Worker\CancellationDelivery;
use DurableWorkflow\Worker\CancellationRequest;
use DurableWorkflow\Worker\CancellationScopeCapability;
use DurableWorkflow\Worker\CancellationScopeChildCompletionPending;
use DurableWorkflow\Worker\CancellationScopeDeliveryClaim;
use DurableWorkflow\Worker\TimeoutCleanup;
use DurableWorkflow\Worker\CarriedPoll;
use DurableWorkflow\Worker\ChangedArguments;
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;
use DurableWorkflow\Worker\CompletionPipeline;
use DurableWorkflow\Worker\WorkflowPrefetch;
use DurableWorkflow\Worker\WorkflowPollRetry;
use DurableWorkflow\Worker\CooperativeCancellationObserved;
use DurableWorkflow\Worker\DeferredWorkflowOperation;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use DurableWorkflow\Worker\DiscoveredHandlers;
use DurableWorkflow\Worker\HandlerDiscovery;
use DurableWorkflow\Worker\HandlerDefinition;
use DurableWorkflow\Worker\WorkflowDefinitionFingerprint;
use DurableWorkflow\Worker\HandlerResolver;
use DurableWorkflow\Worker\PollResponse;
use DurableWorkflow\Worker\Interceptor\ActivityInterceptorContext;
use DurableWorkflow\Worker\Interceptor\QueryTaskInterceptorContext;
use DurableWorkflow\Worker\Interceptor\UpdateValidationInterceptorContext;
use DurableWorkflow\Worker\Interceptor\UpdateValidationOutcome;
use DurableWorkflow\Worker\Interceptor\WorkerInterceptor;
use DurableWorkflow\Worker\Interceptor\WorkerInterceptorChain;
use DurableWorkflow\Worker\Interceptor\WorkflowTaskInterceptorContext;
use DurableWorkflow\Worker\PreparedLocalActivityAttempt;
use DurableWorkflow\Worker\PreparedLocalActivityCall;
use DurableWorkflow\Worker\PreparedLocalActivityRunner;
use DurableWorkflow\Worker\PromotedBuildUnavailable;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\QueryTaskAuthority;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\ReplayResult;
use DurableWorkflow\Worker\ConditionInputOrder;
use DurableWorkflow\Worker\ConditionClockCompletionRequired;
use DurableWorkflow\Worker\ConditionWaitResolutionClock;
use DurableWorkflow\Worker\ScopeRefusal;
use DurableWorkflow\Worker\ScopedActivityCancellationObserved;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowClaimDeferred;
use DurableWorkflow\Worker\WorkflowClaimRevoked;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\Worker\WorkflowFiberSuspension;
use DurableWorkflow\Worker\WorkflowPollGrant;
use DurableWorkflow\Worker\WorkflowEntryArguments;
use DurableWorkflow\Worker\StickyWorkflowCache;
use DurableWorkflow\Worker\TrackedWorkflowTaskHistory;
use DurableWorkflow\Worker\SdkBehaviorFlags;
use DurableWorkflow\Worker\WorkflowTaskTurnProjection;
use DurableWorkflow\Worker\WorkflowPatchReplay;
use DurableWorkflow\Worker\WorkerSession;
use DurableWorkflow\Worker\WorkerSessionOptions;
use DurableWorkflow\Worker\PreparedLocalCheckpointId;
use DurableWorkflow\Worker\WorkflowCommand;
use DurableWorkflow\Transport\RequestBudget;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Metrics\MetricsObserver;
use DurableWorkflow\Metrics\MetricsRecorder;
use DurableWorkflow\Metrics\WorkerTaskObservation;
use Psr\Container\ContainerInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Throwable;

/** Managed synchronous remote worker for workflow, activity, query, and update tasks. */
final class Worker
{
    private const ACTIVITY_POLL_PATH = '/worker/activity-tasks/poll';

    private const PROTECTED_ACTIVITY_FAILURE = 'Protected activity task failed.';

    private const DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 30;
    /** Native's max_concurrent_worker_sessions when a registration leaves it out. */
    private const DEFAULT_MAX_CONCURRENT_WORKER_SESSIONS = 10;
    /**
     * Protocol capability names a worker declares itself, which a session capability can't reuse
     * (sdk-php#755). Prefixes are the same ones the Go SDK reserves.
     */
    private const RESERVED_SESSION_CAPABILITIES = [
        'query_tasks', 'workflow_updates', 'protected_query_tasks_v1', 'protected_update_tasks_v1',
        'protected_signal_validation_v1', 'durable_history_replay', 'condition_wait_input_order',
        'condition_wait_resolution_clock', 'lease_registration_token', 'grouped_condition_wait_replay',
        'graceful_shutdown', 'message_streams', 'memo_upserts', 'typed_search_attributes', 'durable_selection',
        'local_activities', 'sticky_execution', 'cross_kind_poll_wake', 'sticky_history_suffix',
        'parallel_group_policies', 'task_delivery_offers', 'cooperative_cancellation',
        'nexus_cooperative_cancellation', 'timeout_cleanup', 'update_validation_tasks',
        'continue_as_new_target_build', 'staged_workflow_patches', 'condition_wait_occurrence_deadline',
    ];
    private const RESERVED_SESSION_CAPABILITY_PREFIXES = [
        'prepared_local_', 'cancellation_scope', 'avro_json_', 'worker_session', 'activity_', 'sdk_', 'workflow_',
    ];
    /** Untyped-outage retries of one outcome without a maintained lease: up to about 15 s of jittered waits. */
    private const UNTYPED_OUTAGE_MAX_ATTEMPTS = 8;
    /** A lasting outage is reported as an error after this long, then at this interval. */
    private const OUTAGE_ERROR_AFTER_SECONDS = 60.0;
    private const OUTAGE_ERROR_EVERY_SECONDS = 300.0;
    /** A release must land this long before the claim's grant ends. */
    private const RELEASE_MARGIN_SECONDS = 0.5;
    /** The longest pause before asking again whether a running activity may continue. */
    private const ACTIVITY_OBSERVATION_RETRY_SECONDS = 5.0;
    private const WORKFLOW_HISTORY_PAGE_SIZE = 500;
    private const UPDATE_VALIDATION_TASKS_CAPABILITY = 'update_validation_tasks';
    private const PROTECTED_QUERY_TASKS_CAPABILITY = 'protected_query_tasks_v1';
    private const PROTECTED_UPDATE_TASKS_CAPABILITY = 'protected_update_tasks_v1';
    private const PROTECTED_SIGNAL_VALIDATION_CAPABILITY = 'protected_signal_validation_v1';
    /** Typed Server fences: the validation already finished or the claim moved elsewhere. */
    private const UPDATE_VALIDATION_FENCES = [
        'update_validation_task_not_found',
        'duplicate_update_validation_completion',
        'update_validation_task_not_leased',
        'update_validation_lease_owner_mismatch',
        'stale_update_validation_completion',
        'update_validation_lease_expired',
        'update_validator_worker_lost',
    ];
    private const INITIAL_TRANSIENT_RETRY_DELAY_SECONDS = 0.1;
    private const MAX_HEARTBEAT_INTERVAL_SECONDS = 3600;
    private const MAX_LOCAL_ACTIVITY_EXCEPTION_TYPE_BYTES = 255;
    private const MAX_LOCAL_ACTIVITY_HEARTBEATS = 1000;
    private const MAX_LOCAL_ACTIVITY_HEARTBEATS_PER_ATTEMPT = 1000;
    private const MAX_TRANSIENT_RETRY_DELAY_SECONDS = 5.0;
    private const TRANSIENT_RETRY_SLEEP_SLICE_SECONDS = 0.1;
    /** How often a request about a claimed task is sent before the worker leaves the task to its lease. */
    private const TASK_REQUEST_TRIES = 5;
    /** How long a history read is repeated: well within a workflow task's lease. */
    private const HISTORY_RETRY_SECONDS = 15.0;
    /** The Server's cleanup time after a cancellation, unless the caller set another one. */
    private const DEFAULT_CLEANUP_SECONDS = 600;
    /** How long a stopping worker without a time limit repeats the report of finished work, and the least time with one. */
    private const STOP_REPORT_SECONDS = 30.0;
    private const MIN_STOP_REPORT_SECONDS = 5.0;
    private const STOP_REQUEST_SECONDS = 10;
    private const MAX_STALE_REGISTRATION_BACKOFF_SECONDS = 60.0;
    private const REREGISTRATION_METRIC = 'durable_workflow_worker_reregistrations';
    /** Server #1181: the registration capabilities a v2 continuation may require; this Worker always registers both. */
    private const CONTINUATION_V2_WORKER_CAPABILITIES = ['sticky_execution', 'sticky_history_suffix'];
    /** The v2 refusals that report corrupt stored state: complete the activity the ordinary way and report it. */
    private const CONTINUATION_V2_CORRUPT_STATE = ['invalid_continuation_receipt', 'history_invariant_violated'];
    /** v2 declines after which the cache no longer names this run's history (contract "Declines and fallback"). */
    private const CONTINUATION_V2_EVICTING_DECLINES = ['cache_identity_mismatch', 'run_not_open'];
    /**
     * Activities an accepted v2 answer may hand straight to the next one within a tick. Past it the
     * request carries no activity poll, so the tick ends and query and workflow polls get a turn.
     */
    private const CONTINUATION_V2_MAX_CHAINED_ACTIVITIES = 16;

    /** @var array<array-key, HandlerDefinition> */
    private array $workflows = [];
    /** @var array<array-key, HandlerDefinition> */
    private array $activities = [];
    /** @var array<array-key, array<array-key, HandlerDefinition>> */
    private array $queries = [];
    /** @var array<array-key, array<array-key, callable(mixed ...$arguments): mixed>> */
    private array $signals = [];
    /** @var array<array-key, array<array-key, HandlerDefinition>> */
    private array $updates = [];
    /** @var array<array-key, array<array-key, HandlerDefinition>> */
    private array $updateValidators = [];
    /** True once registration confirmed the Server routes update validation tasks to this worker. */
    private bool $updateValidationTasksEnabled = false;
    /** @var list<array{level: mixed, message: string, context: array<array-key, mixed>}> */
    private array $speculativeWorkflowLogs = [];
    private readonly RefusedTokens $refusedTokens;
    /** @var array<string, true> the steps with changed arguments that this worker logged */
    private array $loggedChangedArguments = [];
    private bool $shutdownRequested = false;

    /** @var array{tasks: int|null, seconds: int|null, memory_megabytes: int|null} What ends run(); see there. */
    private array $runLimits = ['tasks' => null, 'seconds' => null, 'memory_megabytes' => null];
    private float $runStartedAt = 0;
    private int $finishedTasks = 0;
    /** Set only by requestShutdown() and process signals, so stale-registration recovery never overrides them. */
    private bool $shutdownByRequest = false;
    /** When run() was asked to stop, on the monotonic clock. A running activity may finish after that. */
    private ?float $shutdownRequestedAt = null;
    /** A second signal ends the running activity too. */
    private bool $shutdownForced = false;
    private ?ActivityResultNotSent $unsentAtStop = null;
    private bool $registered = false;
    private bool $staleRegistrationObserved = false;
    private int $staleRegistrationRecoveries = 0;
    private float $lastStaleRegistrationRecoveryAt = 0.0;
    /** Declared so a server that verifies lease tokens requires this worker's token on its lease requests. */
    private const LEASE_REGISTRATION_TOKEN_CAPABILITY = 'lease_registration_token';
    private ?string $registrationToken = null;
    private bool $pollSweepRequested = false;
    /** run() skipped the activity and query polls after the last empty wait. */
    private bool $otherKindsSkipped = false;
    private float $lastHeartbeatAt = 0.0;
    private float $heartbeatRetryAt = 0.0;
    private int $heartbeatRetryAttempt = 0;
    private int $heartbeatIntervalSeconds;
    /** @var \Closure(): float */
    private readonly \Closure $clock;
    /** @var \Closure(int): void */
    private readonly \Closure $sleeper;
    private readonly string $workerId;
    private readonly Client $client;
    private readonly Replayer $replayer;
    private readonly HandlerDiscovery $handlerDiscovery;
    private readonly LoggerInterface $logger;
    private readonly StickyWorkflowCache $stickyCache;
    private readonly MetricsObserver $metricsObserver;
    private readonly WorkerInterceptorChain $interceptors;
    /** @var list<string> */
    private readonly array $requestedParallelGroupPolicies;
    /** @var list<string> */
    private readonly array $sessionCapabilities;
    private ?WorkerTaskObservation $taskObservation = null;
    /** True while run() polls: a fault of one claimed task then never ends the Worker (.github#881). */
    private bool $managedRun = false;
    private readonly TaskFaults $taskFaults;
    /** @var (\Closure(): void)|null runs in each activity process before the handler */
    private ?\Closure $activityProcessStarted = null;
    /** @var array<string, mixed> the claimed task that errors and log lines belong to */
    private array $currentTask = [];
    /** @var array<string, mixed>|null the task whose payloads the last poll read */
    private ?array $claimBeingRead = null;
    /** @var array<string, WorkerSessionOptions> */
    private array $activeWorkerSessions = [];
    /** @var array<string, mixed>|null */
    private ?array $workflowMemoCapability = null;
    private bool $serviceOperationsSupported = false;
    private bool $childStartTurnSupported = false;

    private bool $childWorkflowIdSupported = false;
    private bool $signalExternalWorkflowSupported = false;
    /** @var (\Closure(string, string, int, list<array<string, mixed>>): void)|null */
    private ?\Closure $deliveredWorkflowHistoryObserver = null;
    private bool $queryTaskAuthoritySupported = false;
    private ?QueryTaskAuthority $queryTaskAuthority = null;
    private bool $activityLeaseRenewalSupported = false;
    private bool $stickyHistorySuffixSupported = false;
    /** Lazily discovered: false = not native, string = native Server description (sdk-php#278). */
    private string|false|null $nativeServerVersion = null;
    private bool $groupedConditionWaitsAdvertised = false;
    private bool $selectionChildAwaitAdvertised = false;
    private ?int $localActivityFailureDetailsMaxBytes = null;
    private ?ActivityLeaseProcess $activityLeaseProcess = null;
    private ?ActivityLeaseProcess $activityLeaseHelper = null;
    /** @var array<string, mixed>|null The activity claim whose lease maintenance is starting. */
    private ?array $claimingActivityTask = null;
    /** @var array<string, float> When each tracked outage began, by tracker. */
    private array $outageStartedAt = [];
    /** @var array<string, float> */
    private array $outageErrorLoggedAt = [];
    /** Monotonic end of that claim's conservative poll grant. */
    private float $claimingActivityDeadline = 0;
    /** @var array{0: array<string, mixed>, 1: string, 2: float}|null A stopped claim to release once its lease binding is gone. */
    private ?array $abandonedActivityClaim = null;

    /** @var array{string, string, string}|null The task, attempt and owner of an activity whose code has ended without a recorded outcome. */
    private ?array $endedActivity = null;

    /** Whether the Server closed the ended activity's attempt, so it may wait to hear that the code has stopped. */
    private bool $endedActivityRefused = false;

    /** Whether the Server refused that attempt's own result or failure, which tells it as well that the code has stopped. */
    private bool $endedActivityReported = false;
    private ?WorkflowPollGrant $workflowPollGrant = null;
    private ?float $workflowPollStartedAt = null;
    private ?float $activityPollStartedAt = null;
    private bool $workflowCompletionActivityPollSupported = false;
    private bool $activityCompletionWorkflowPollSupported = false;
    private bool $workflowCompletionWorkflowPollSupported = false;
    private ?CarriedPoll $carriedWorkflowPoll = null;
    private bool $queryPollDeferredForCarriedWorkflow = false;
    /** @var array<string, mixed>|null The server's advertised activity_workflow_continuation v1 contract. */
    private ?array $activityContinuation = null;
    /** @var array{supported_commands: list<string>, max_commands: int}|null The advertised v2 member (Server #1181). */
    private ?array $activityContinuationV2 = null;
    /** A Server answered 422 unsupported_continuation_version; v2 stays off until the Worker registers again. */
    private bool $activityContinuationV2Refused = false;
    /** The activity poll an accepted v2 continuation carried, observed after its activity task ends. */
    private ?CarriedPoll $continuationActivityPoll = null;
    /** The current activity's v2 continuation met an unknown outcome: it is resent, never replaced. */
    private bool $continuationV2OutcomeUnknown = false;
    /** Activities this tick ran from leases accepted v2 continuations carried. */
    private int $continuationChainLength = 0;
    private int $workflowTasksInFlight = 0;
    private ?CarriedPoll $carriedActivityPoll = null;
    private int $activityTasksInFlight = 0;
    /** Heartbeat-resume state captured from the poll response of the activity task about to run. */
    private ?ActivityHeartbeatResume $polledActivityHeartbeatResume = null;
    private bool $drainingCarriedLease = false;
    private ?CompletionPipeline $completionPipeline = null;
    private bool $pipelineManagedTick = false;
    private bool $workflowExecutedLocalActivity = false;
    /** The type that got the latest attempt ID, for the error about a result that couldn't be sent. */
    private ?string $lastLocalActivity = null;
    /** @var (\Closure(): void)|null */
    private ?\Closure $unbindActivityLease = null;
    private ?CancellationRequest $claimCancellation = null;
    private ?string $claimDeliveredCancellationId = null;
    private ?TrackedWorkflowTaskHistory $trackedWorkflowHistory = null;
    private bool $preparedLocalActivityGroupsSupported = false;
    /** @var list<string> */
    private array $preparedLocalActivityCancellationPolicies = [];
    /** Server cancellation_scopes v1, for a cooperative registration on protocol 1.20 (sdk-php#702). */
    private ?CancellationScopeCapability $cancellationScopeCapability = null;
    /** @var (\Closure(string, array<string, mixed>): void)|null */
    private readonly ?\Closure $diagnosticListener;
    /** @var (\Closure(string, array<string, mixed>, string): void)|null */
    private ?\Closure $console = null;

    /**
     * @param iterable<WorkerInterceptor|class-string<WorkerInterceptor>> $interceptors
     * @param list<string> $parallelGroupPolicies Explicit all/parallel policies to negotiate with the Server.
     * @param list<string>|null $supportedPatchIds Patch IDs this worker can replay. An empty list opts in before any patch is deployed.
     *     A declared patch keeps the legacy branch, with no marker, in a run without staged patch decisions.
     * @param list<string> $sessionCapabilities Requirement names a worker session may need, such as `gpu:nvidia-l4`.
     */
    public function __construct(
        Client $client,
        public readonly string $taskQueue,
        ?string $workerId = null,
        int $heartbeatIntervalSeconds = self::DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
        private readonly ?string $buildId = null,
        ?\Closure $clock = null,
        ?\Closure $sleeper = null,
        /** @var (\Closure(string, int, float, ServerException): void)|null */
        private readonly ?\Closure $transientPollRetryObserver = null,
        ?ContainerInterface $container = null,
        ?LoggerInterface $logger = null,
        /** @var (callable(string, array<string, mixed>): void)|null $diagnosticListener */
        ?callable $diagnosticListener = null,
        int $stickyCacheCapacity = 100,
        int $stickyCacheTtlSeconds = 300,
        /**
         * Source opt-in. Activity callbacks run in a Unix child process. Open handler-owned
         * connections there. Captured memory changes do not update the owning worker.
         */
        private readonly bool $enableCooperativeCancellation = false,
        /** Source opt-in for durably admitted sequential local callbacks. */
        private readonly bool $enablePreparedLocalActivities = false,
        /**
         * Cancellation scopes turn on by themselves for a cooperative worker when the Server
         * advertises cancellation_scopes version 1. This earlier source opt-in still enables scope
         * replay and run-cancellation delivery into scopes on a Server without it.
         */
        private readonly bool $enableCancellationScopes = false,
        private readonly bool $requireQueryTaskAuthority = false,
        private readonly ?ExecutionTelemetry $telemetry = null,
        ?MetricsRecorder $metrics = null,
        /** Opt-in. Changes when completion failures become visible; never applies to public tick(). */
        private readonly bool $enableCompletionPipelining = false,
        /**
         * Server #1078, #1181. After an activity succeeds, replay its run with the result and send the
         * next workflow commands with the completion.
         * - null (the default): use v2 only when the Server negotiates it. Otherwise, including after the
         *   Server refuses version 2, complete activities the ordinary way. v1 is never used.
         * - true: v2 when negotiated, with v1 as the fallback when the Server advertises only v1.
         * - false: always complete activities the ordinary way.
         * Anything unsupported falls back to the ordinary path.
         */
        private readonly ?bool $enableActivityContinuation = null,
        /**
         * When the Server answers 409 stale_worker_registration, run() drops the fenced claims and
         * re-registers as a new incarnation. Set true to keep the pre-3.13 behavior and stop instead.
         */
        private readonly bool $stopOnStaleRegistration = false,
        /**
         * Ordered worker interceptors; the first is the outermost wrapper. Class names
         * resolve through $container when one is given.
         */
        iterable $interceptors = [],
        array $parallelGroupPolicies = [],
        private readonly ?array $supportedPatchIds = null,
        /**
         * What this worker offers worker sessions, such as `gpu:nvidia-l4` or `fs:documents`. The Server
         * gives a session's activities only to a worker whose capabilities cover every one of the session's
         * requirements. Each is 1 to 255 bytes of UTF-8 without surrounding whitespace, and can't be a
         * protocol capability name. Repeats are dropped.
         *
         * @var list<string>
         */
        array $sessionCapabilities = [],
        /** The most worker sessions this worker holds at once. Null sends Native's default, 10. */
        private readonly ?int $maxConcurrentWorkerSessions = null,
        /**
         * How long a worker with cooperative cancellation lets its running activity go on after it was asked
         * to stop. Then it ends the activity, and the retry policy applies. Null waits until the activity ends.
         */
        private readonly ?float $shutdownTimeoutSeconds = null,
        /**
         * How many seconds run() goes on while the Server refuses one kind of request with 401 or 403.
         * Then it stops with an error. Zero stops at the first refusal. The first request of a starting
         * worker always stops it.
         */
        private readonly float $refusedTokenTimeout = 300.0,
        /**
         * What to do when a replayed activity gets other arguments than the recorded ones, for example
         * because a renamed input field is now read as empty. A replay test always reports it.
         */
        private readonly ChangedArguments $changedArguments = ChangedArguments::Off,
    ) {
        if (!($refusedTokenTimeout >= 0)) {
            throw new \InvalidArgumentException('refusedTokenTimeout must be zero or more seconds.');
        }
        $this->refusedTokens = new RefusedTokens($refusedTokenTimeout);
        $this->sessionCapabilities = self::sessionCapabilities($sessionCapabilities);
        if ($shutdownTimeoutSeconds !== null && !($shutdownTimeoutSeconds >= 0)) {
            throw new \InvalidArgumentException('shutdownTimeoutSeconds must be zero or more seconds, or null.');
        }
        if ($maxConcurrentWorkerSessions !== null && $maxConcurrentWorkerSessions < 1) {
            throw new \InvalidArgumentException('The worker session limit must be at least 1.');
        }
        $this->requestedParallelGroupPolicies = ParallelGroupPolicies::canonical($parallelGroupPolicies);
        if ($enableCancellationScopes && !$enableCooperativeCancellation) {
            throw new \InvalidArgumentException('Cancellation scopes require the cooperative worker opt-in.');
        }
        if ($enablePreparedLocalActivities && !$enableCooperativeCancellation) {
            throw new \InvalidArgumentException('Prepared local activities require the cooperative worker opt-in.');
        }
        if ($enableCooperativeCancellation && !Version::supportsCooperativeCancellation($client->workerProtocolVersion)) {
            throw new \InvalidArgumentException('Cooperative cancellation requires explicit worker protocol 1.20.');
        }
        if ($enableCooperativeCancellation && !CooperativeActivityExecutor::available()) {
            throw new \InvalidArgumentException('Cooperative workers require Unix CLI with pcntl and posix.');
        }
        $this->logger = $logger ?? ($diagnosticListener === null ? ConsoleLogger::fallback() : new NullLogger());
        $this->diagnosticListener = $diagnosticListener === null
            ? null
            : \Closure::fromCallable($diagnosticListener);
        $workerClient = $telemetry === null ? $client : $client->withTelemetry($telemetry);
        $workerClient = $enableCooperativeCancellation ? $workerClient->withBoundedWorkerRequests() : $workerClient;
        $this->client = $workerClient->withWorkerPayloadObserver($this->observeWorkerPayload(...))
            ->withWorkerPollCutoffObserver(fn (array $context) => $this->diagnostic('worker.poll_ended_early', $context, 'warning'))
            ->withActivityFailureCauseObserver(fn (ServerException $refusal) => $this->diagnostic(
                'worker.activity_failure_causes_refused', [
                    'reason' => $refusal->reason,
                    'rule' => $refusal->details['rule'] ?? null,
                    'path' => $refusal->details['path'] ?? null,
                    'resent_without_causes' => true,
                ], $refusal->status === 422 ? 'error' : 'warning'));
        $this->workerId = $workerId ?? 'php-worker-'.bin2hex(random_bytes(8));
        $this->heartbeatIntervalSeconds = $this->validHeartbeatInterval($heartbeatIntervalSeconds)
            ?? self::DEFAULT_HEARTBEAT_INTERVAL_SECONDS;
        $this->clock = $clock ?? static fn (): float => microtime(true);
        $this->sleeper = $sleeper ?? static function (int $microseconds): void {
            usleep($microseconds);
        };
        $this->replayer = new Replayer($client->payloadCodec(), $client->payloadProtection(), $client->namespace);
        $this->handlerDiscovery = new HandlerDiscovery(new HandlerResolver($container));
        $this->interceptors = WorkerInterceptorChain::resolve($interceptors, new HandlerResolver($container));
        $this->replayer->useWorkflowLogger($this->logger, $client->namespace);
        $this->taskFaults = new TaskFaults();
        $this->stickyCache = new StickyWorkflowCache($stickyCacheCapacity, $stickyCacheTtlSeconds, $this->clock);
        $this->metricsObserver = new MetricsObserver($metrics ?? $client->metricsRecorder());
    }

    /**
     * @param array<array-key, mixed> $capabilities
     * @return list<string>
     */
    private static function sessionCapabilities(array $capabilities): array
    {
        $accepted = [];
        foreach ($capabilities as $capability) {
            if (!is_string($capability) || $capability === '' || strlen($capability) > 255
                || preg_match('//u', $capability) !== 1 || trim($capability) !== $capability) {
                throw new \InvalidArgumentException(
                    'A worker session capability must be 1 to 255 bytes of UTF-8 without surrounding whitespace.');
            }
            $reserved = in_array($capability, self::RESERVED_SESSION_CAPABILITIES, true);
            foreach (self::RESERVED_SESSION_CAPABILITY_PREFIXES as $prefix) {
                $reserved = $reserved || str_starts_with($capability, $prefix);
            }
            if ($reserved) {
                throw new \InvalidArgumentException(
                    "Worker session capability [{$capability}] is a protocol capability name the worker declares itself.");
            }
            if (!in_array($capability, $accepted, true)) {
                $accepted[] = $capability;
            }
        }

        return $accepted;
    }

    /**
     * Construct the preferred class-oriented worker surface.
     *
     * @param (callable(string, array<string, mixed>): void)|null $diagnosticListener
     * @param iterable<WorkerInterceptor|class-string<WorkerInterceptor>> $interceptors
     * @param list<string> $parallelGroupPolicies Explicit all/parallel policies to negotiate with the Server.
     * @param list<string>|null $supportedPatchIds Patch IDs this worker can replay. An empty list opts in before any patch is deployed.
     *     A declared patch keeps the legacy branch, with no marker, in a run without staged patch decisions.
     * @param bool|null $enableActivityContinuation See the constructor: null uses v2 only when the Server
     *     negotiates it, true also falls back to v1, false keeps the ordinary activity completion.
     * @param list<string> $sessionCapabilities What this worker offers worker sessions; see the constructor.
     * @param int|null $maxConcurrentWorkerSessions The most worker sessions held at once; null sends Native's default, 10.
     * @param bool $enableCooperativeCancellation Lets a cancelled workflow clean up; see the constructor.
     * @param float|null $shutdownTimeoutSeconds How long a stopping worker waits for its running activity; see the constructor.
     * @param float $refusedTokenTimeout How many seconds the worker goes on while its token is refused; see the constructor.
     * @param ChangedArguments $changedArguments What to do when a replayed activity gets other arguments; see the constructor.
     */
    public static function create(
        Client $client,
        string $taskQueue,
        ?ContainerInterface $container = null,
        ?LoggerInterface $logger = null,
        ?callable $diagnosticListener = null,
        int $stickyCacheCapacity = 100,
        int $stickyCacheTtlSeconds = 300,
        bool $requireQueryTaskAuthority = false,
        ?ExecutionTelemetry $telemetry = null,
        ?MetricsRecorder $metrics = null,
        bool $enableCompletionPipelining = false,
        iterable $interceptors = [],
        array $parallelGroupPolicies = [],
        ?bool $enableActivityContinuation = null,
        ?array $supportedPatchIds = null,
        array $sessionCapabilities = [],
        ?int $maxConcurrentWorkerSessions = null,
        bool $enableCooperativeCancellation = false,
        ?float $shutdownTimeoutSeconds = null,
        float $refusedTokenTimeout = 300.0,
        ChangedArguments $changedArguments = ChangedArguments::Off,
    ): self {
        return new self(
            $client,
            $taskQueue,
            container: $container,
            logger: $logger,
            diagnosticListener: $diagnosticListener,
            stickyCacheCapacity: $stickyCacheCapacity,
            stickyCacheTtlSeconds: $stickyCacheTtlSeconds,
            requireQueryTaskAuthority: $requireQueryTaskAuthority,
            telemetry: $telemetry,
            metrics: $metrics,
            enableCompletionPipelining: $enableCompletionPipelining,
            interceptors: $interceptors,
            parallelGroupPolicies: $parallelGroupPolicies,
            enableActivityContinuation: $enableActivityContinuation,
            supportedPatchIds: $supportedPatchIds,
            sessionCapabilities: $sessionCapabilities,
            maxConcurrentWorkerSessions: $maxConcurrentWorkerSessions,
            enableCooperativeCancellation: $enableCooperativeCancellation,
            shutdownTimeoutSeconds: $shutdownTimeoutSeconds,
            refusedTokenTimeout: $refusedTokenTimeout,
            changedArguments: $changedArguments,
        );
    }

    /**
     * Discover and register one or more attribute-based handler services.
     *
     * @param class-string|object ...$services
     */
    public function register(string|object ...$services): self
    {
        $discovered = array_map($this->handlerDiscovery->discover(...), $services);
        $this->assertDiscoveriesCanRegister($discovered);

        foreach ($discovered as $handlers) {
            foreach ($handlers->workflows as $name => $handler) {
                $this->registerWorkflowDefinition((string) $name, $handler);
            }
            foreach ($handlers->activities as $name => $handler) {
                $this->registerActivityDefinition((string) $name, $handler);
            }
            foreach ($handlers->queries as $workflowType => $queries) {
                foreach ($queries as $name => $handler) {
                    $this->registerQueryDefinition((string) $workflowType, (string) $name, $handler);
                }
            }
            foreach ($handlers->signals as $workflowType => $signals) {
                foreach ($signals as $name => $handler) {
                    $this->declareSignal((string) $workflowType, (string) $name, $handler);
                }
            }
            foreach ($handlers->updates as $workflowType => $updates) {
                foreach ($updates as $name => $handler) {
                    $this->registerUpdateDefinition((string) $workflowType, (string) $name, $handler);
                }
            }
            foreach ($handlers->updateValidators as $workflowType => $validators) {
                foreach ($validators as $name => $handler) {
                    $this->registerUpdateValidatorDefinition((string) $workflowType, (string) $name, $handler);
                }
            }
        }

        return $this;
    }

    /**
     * @internal Qualification evidence only (#269). Observe, for each workflow
     * task attempt:
     * - kind "history": the exact history handed to the Replayer, once per
     *   replay pass (after every history page, the sticky cache and any
     *   in-claim refresh), so an attempt that replays more than once reports
     *   every pass;
     * - kind "completion": the commands the attempt completes with, just
     *   before the completion request;
     * - kind "accepted": the same commands, only after the completion request
     *   returned (the Server accepted that attempt's completion).
     * The observer receives copies; it is inert when unset, and its failures
     * are ignored, so the Worker's behavior never depends on it.
     *
     * @param (\Closure(string, string, int, list<array<string, mixed>>): void)|null $observer
     *     called as (kind, task ID, workflow task attempt, items)
     */
    public function observeDeliveredWorkflowHistory(?\Closure $observer): void
    {
        $this->deliveredWorkflowHistoryObserver = $observer;
    }

    /** @param callable(WorkflowContext, mixed ...$arguments): mixed $handler */
    public function registerWorkflow(string $workflowType, callable $handler): self
    {
        return $this->registerWorkflowDefinition($workflowType, HandlerDefinition::shared($handler));
    }

    private function registerWorkflowDefinition(string $workflowType, HandlerDefinition $handler): self
    {
        $this->assertValidDeclarationName($workflowType, 'workflow');
        $this->assertHandlerContext($handler->contract(), WorkflowContext::class, "workflow {$workflowType}");
        $this->assertUnique($this->workflows, $workflowType, 'workflow');
        $this->workflows[$workflowType] = $handler;

        return $this;
    }

    /** @param callable(ActivityContext, mixed ...$arguments): mixed $handler */
    public function registerActivity(string $activityType, callable $handler): self
    {
        return $this->registerActivityDefinition($activityType, HandlerDefinition::shared($handler));
    }

    private function registerActivityDefinition(string $activityType, HandlerDefinition $handler): self
    {
        $this->assertValidDeclarationName($activityType, 'activity');
        $this->assertHandlerContext($handler->contract(), ActivityContext::class, "activity {$activityType}");
        $this->assertUnique($this->activities, $activityType, 'activity');
        $this->activities[$activityType] = $handler;

        return $this;
    }

    /** @param callable(QueryContext, mixed ...$arguments): mixed $handler */
    public function registerQuery(string $workflowType, string $queryName, callable $handler): self
    {
        return $this->registerQueryDefinition($workflowType, $queryName, HandlerDefinition::shared($handler));
    }

    private function registerQueryDefinition(
        string $workflowType,
        string $queryName,
        HandlerDefinition $handler,
    ): self {
        $this->assertValidDeclarationName($workflowType, 'workflow');
        $this->assertValidDeclarationName($queryName, 'query');
        $this->assertHandlerContext($handler->contract(), QueryContext::class, "query {$workflowType}.{$queryName}");
        $this->queries[$workflowType] ??= [];
        $this->assertUnique($this->queries[$workflowType], $queryName, 'query');
        $this->queries[$workflowType][$queryName] = $handler;

        return $this;
    }

    /**
     * @internal With cooperative cancellation, each activity runs in a child process that inherits every
     * open socket of this one. The framework bridges give the child its own connections here.
     *
     * @param \Closure(): void $callback
     */
    public function onActivityProcess(\Closure $callback): void
    {
        $this->activityProcessStarted = $callback;
    }

    /**
     * Declare a replay-consumed signal and its argument signature.
     *
     * The optional signature is reflected for registration metadata only and
     * is never invoked. Workflows continue to consume signals deterministically
     * through WorkflowContext::signals().
     *
     * @param callable(mixed ...$arguments): mixed|null $signature
     */
    public function declareSignal(string $workflowType, string $signalName, ?callable $signature = null): self
    {
        $this->assertValidDeclarationName($workflowType, 'workflow type', true);
        $this->assertValidDeclarationName($signalName, 'signal', true);
        $this->assertSignalNameIsNotRuntimeReserved($signalName);
        $this->signals[$workflowType] ??= [];
        $this->assertUnique($this->signals[$workflowType], $signalName, 'signal');
        $this->signals[$workflowType][$signalName] = $signature ?? static fn (): mixed => null;

        return $this;
    }

    /** @param callable(QueryContext, mixed ...$arguments): mixed $handler */
    public function registerUpdate(string $workflowType, string $updateName, callable $handler): self
    {
        return $this->registerUpdateDefinition($workflowType, $updateName, HandlerDefinition::shared($handler));
    }

    private function registerUpdateDefinition(
        string $workflowType,
        string $updateName,
        HandlerDefinition $handler,
    ): self {
        $this->assertValidDeclarationName($workflowType, 'workflow');
        $this->assertValidDeclarationName($updateName, 'update');
        $this->assertHandlerContext($handler->contract(), QueryContext::class, "update {$workflowType}.{$updateName}");
        $this->updates[$workflowType] ??= [];
        $this->assertUnique($this->updates[$workflowType], $updateName, 'update');
        $this->updates[$workflowType][$updateName] = $handler;

        return $this;
    }

    /**
     * Register the pre-acceptance validator for an update registered on this worker.
     *
     * The validator receives a QueryContext with the run's committed history,
     * followed by the update's arguments. Throwing, or returning false, rejects
     * the update with `update_validator_rejected` before it is accepted.
     *
     * @param callable(QueryContext, mixed ...$arguments): mixed $handler
     */
    public function registerUpdateValidator(string $workflowType, string $updateName, callable $handler): self
    {
        return $this->registerUpdateValidatorDefinition($workflowType, $updateName, HandlerDefinition::shared($handler));
    }

    private function registerUpdateValidatorDefinition(
        string $workflowType,
        string $updateName,
        HandlerDefinition $handler,
    ): self {
        $this->assertValidDeclarationName($workflowType, 'workflow');
        $this->assertValidDeclarationName($updateName, 'update');
        $this->assertHandlerContext(
            $handler->contract(),
            QueryContext::class,
            "update validator {$workflowType}.{$updateName}",
        );
        if (!isset($this->updates[$workflowType][$updateName])) {
            throw new \InvalidArgumentException(
                "Register update {$workflowType}.{$updateName} before its validator.",
            );
        }
        $this->updateValidators[$workflowType] ??= [];
        $this->assertUnique($this->updateValidators[$workflowType], $updateName, 'update validator');
        $this->updateValidators[$workflowType][$updateName] = $handler;

        return $this;
    }

    /**
     * @internal A framework command shows the worker's messages next to the application's log.
     *
     * @param \Closure(string, array<string, mixed>, string): void $console
     */
    public function showMessagesOn(\Closure $console): void
    {
        $this->console = $console;
    }

    /** Request that run() stop polling and perform its managed cleanup on exit. */
    public function requestShutdown(): void
    {
        $this->shutdownByRequest = true;
        $this->shutdownRequestedAt ??= hrtime(true) / 1e9;
        $this->haltPolling();
    }

    private function haltPolling(): void
    {
        if ($this->shutdownRequested) {
            return;
        }
        $this->shutdownRequested = true;
        $this->completionPipeline?->requestStop();
        if ($this->activityLeaseProcess === null) {
            $this->activityLeaseHelper?->stop();
        }
        $this->diagnostic('worker.shutdown_requested', ['worker_id' => $this->workerId]);
    }

    /**
     * A worker that was asked to stop finishes its running activity, unless a second signal or the time limit ends it
     * (sdk-php#831). A worker whose registration ended stops at once.
     */
    private function assertActivityMayFinish(): void
    {
        if (!$this->shutdownRequested) {
            return;
        }
        $waited = $this->shutdownRequestedAt === null ? 0.0 : hrtime(true) / 1e9 - $this->shutdownRequestedAt;
        if (!$this->shutdownByRequest || $this->shutdownForced
            || ($this->shutdownTimeoutSeconds !== null && $waited >= $this->shutdownTimeoutSeconds)) {
            throw new WorkflowClaimAborted('Worker shutdown abandoned its remote activity claim.');
        }
    }

    /** Create an explicit typed worker-session lifecycle handle. */
    public function workerSession(WorkerSessionOptions $options): WorkerSession
    {
        $this->activeWorkerSessions[$options->sessionId] = $options;

        return new WorkerSession($this->client, $this->workerId, $options);
    }

    /** @return array{hit: int, miss: int, eviction: int, forced_cold_replay: int} */
    public function stickyCacheMetrics(): array
    {
        return $this->stickyCache->metrics();
    }

    /**
     * Register, initialize heartbeat state, poll, and deregister on exit.
     *
     * With a limit, the worker returns after the task that reached it, so that a process supervisor
     * can start a fresh process. An idle worker checks its time limit after each poll.
     *
     * @param int|null $maxTasks Return after this many tasks of any kind.
     * @param int|null $maxSeconds Return after this time. A running task is finished first.
     * @param int|null $maxMemoryMegabytes Return once PHP has reserved at least this much memory after a task.
     */
    public function run(
        int $pollTimeoutSeconds = 5,
        ?int $maxTasks = null,
        ?int $maxSeconds = null,
        ?int $maxMemoryMegabytes = null,
    ): void {
        foreach (compact('maxTasks', 'maxSeconds', 'maxMemoryMegabytes') as $limit => $value) {
            if ($value !== null && $value < 1) {
                throw new \InvalidArgumentException("{$limit} must be at least 1, or null for no limit.");
            }
        }
        $this->validate();
        $this->runLimits = ['tasks' => $maxTasks, 'seconds' => $maxSeconds, 'memory_megabytes' => $maxMemoryMegabytes];
        $this->runStartedAt = hrtime(true) / 1e9;
        $this->finishedTasks = 0;
        $this->unsentAtStop = null;
        $this->diagnostic('worker.starting', [
            'worker_id' => $this->workerId,
            'task_queue' => $this->taskQueue,
            'contracts' => $this->contracts(),
        ]);
        $this->installSignalHandlers();
        $runFailure = null;
        try {
            $registration = $this->registerWithRetry();
            if ($registration === null) {
                return;
            }
            $this->clearOutage();
            $this->establishRegistration($registration);
            $transientAttempt = 0;
            $this->managedRun = true;
            $this->client->observeWorkerAnswers(fn (string $method, string $path, int $status) => $this->refusedTokens->answered($method, $path, $status, $this->now()));
            $this->otherKindsSkipped = true; // The first tick looks at every kind.
            while (!$this->shutdownRequested || $this->staleRegistrationObserved) {
                try {
                    if ($this->completionPipeline !== null) {
                        $this->completionPipeline->tick($pollTimeoutSeconds);
                    } else {
                        $this->tick($pollTimeoutSeconds);
                    }
                    $this->heartbeatIfDue();
                    $transientAttempt = 0;
                    $this->clearOutage();
                    if (!($this->carriedWorkflowPoll?->hasLease() ?? false) && !($this->carriedActivityPoll?->hasLease() ?? false)) {
                        $this->stopAtRunLimit(); // an idle worker reaches its time limit here
                    }
                } catch (Throwable $exception) {
                    $tokenRefused = $this->refusedTokens->refusal($exception) !== null;
                    $expired = $tokenRefused ? $this->refusedTokens->expired($this->now(), $exception) : null;
                    $exception = $expired ?? $exception;
                    if ($this->recoversFromLostRegistration($exception)) {
                        $this->staleRegistrationObserved = true;
                    } elseif ($tokenRefused && $expired === null) {
                        $this->waitForTransientRetry($this->goOnAfterRefusedToken($exception));
                        $this->replaceRefusedPipeline();
                    } elseif (($refusal = self::conditionClockRefusal($exception)) !== null) {
                        // A resolution-clock refusal concerns one run, never this Worker (.github#525).
                        $this->diagnostic('worker.condition_wait_resolution_clock_refused', ['worker_id' => $this->workerId,
                            'task_queue' => $this->taskQueue, 'status' => $refusal->status, 'reason' => $refusal->reason,
                            'exception' => $exception], 'warning');
                    } elseif (TransientFailure::is($exception)) {
                        // The Server or network was briefly unavailable (for
                        // example a database warming up or failing over, or a
                        // generic HTTP 5xx). Keep the Worker running; any
                        // claimed task is re-delivered by the Server when its
                        // lease ends.
                        $delay = TransientFailure::delay(++$transientAttempt,
                            TransientFailure::retryAfterSeconds($exception, $this->now()));
                        $this->diagnostic('worker.transient_failure', ['worker_id' => $this->workerId,
                            'task_queue' => $this->taskQueue, 'attempt' => $transientAttempt,
                            'delay_seconds' => $delay, 'exception' => $exception], 'warning');
                        $this->observeOutage('run', $exception);
                        $this->waitForTransientRetry($delay);
                    } else {
                        $this->diagnostic('worker.fatal_failure', ['worker_id' => $this->workerId,
                            'task_queue' => $this->taskQueue,
                            'status' => $exception instanceof ServerException ? $exception->status : null,
                            'reason' => $exception instanceof ServerException ? $exception->reason : null,
                            'exception' => $exception], 'error');
                        throw $exception;
                    }
                }
                if ($this->staleRegistrationObserved && !$this->recoverStaleRegistration()) {
                    break;
                }
            }
        } catch (Throwable $exception) {
            $runFailure = $exception;
            $this->diagnostic('worker.failed', [
                'worker_id' => $this->workerId,
                'task_queue' => $this->taskQueue,
                'exception' => $exception,
            ], 'error');
            throw $exception;
        } finally {
            $this->completionPipeline?->finish();
            $this->completionPipeline = null;
            $this->managedRun = false;
            $this->client->observeWorkerAnswers(null);
            $this->replayer->useParallelGroupPolicies([]);
            $this->stopActivityLease();
            $this->activityLeaseHelper?->stop();
            $this->activityLeaseHelper = null;
            $this->closeWorkerSessions();
            $this->stickyCache->clear();
            if ($this->registered) {
                try {
                    $this->deregisterWithRetry();
                    $this->registered = false;
                    $this->client->setLeaseRegistrationToken($this->workerId, null);
                    $this->diagnostic('worker.deregistered', ['worker_id' => $this->workerId]);
                } catch (Throwable $exception) {
                    $this->diagnostic('worker.shutdown_failed', [
                        'worker_id' => $this->workerId,
                        'exception' => $exception,
                    ], 'error');
                    // The lost result below matters more.
                    if ($runFailure === null && $this->unsentAtStop === null) {
                        throw $exception;
                    }
                }
            }
            $this->diagnostic('worker.stopped', [
                'worker_id' => $this->workerId,
                'task_queue' => $this->taskQueue,
                'sticky_cache' => $this->stickyCacheMetrics(),
            ]);
            if ($runFailure === null && $this->unsentAtStop !== null) {
                throw $this->unsentAtStop;
            }
        }
    }

    /**
     * Scopes run when the Server advertises cancellation_scopes v1 to this cooperative
     * worker. The earlier source opt-in, enableCancellationScopes, still turns on scope
     * replay and run-cancellation delivery on a Server without it (sdk-php#702).
     */
    private function cancellationScopesEnabled(): bool
    {
        return $this->enableCooperativeCancellation
            && ($this->enableCancellationScopes || $this->cancellationScopeCapability !== null);
    }

    /** @param array<string, mixed> $registration */
    private function establishRegistration(array $registration): void
    {
        $this->applyHeartbeatInterval($registration);
        $this->captureRegistrationFence($registration);
        $this->activityContinuationV2Refused = false;
        $this->cancellationScopeCapability = $this->enableCooperativeCancellation
            && Version::supportsCooperativeCancellation($this->client->workerProtocolVersion)
            ? CancellationScopeCapability::fromServerCapabilities($registration['server_capabilities'] ?? null) : null;
        $this->discoverGroupedConditionWaitSupport($registration);
        $this->queryTaskAuthoritySupported = $this->client->workerProtocolVersion === '1.20'
            && ($registration['server_capabilities']['query_task_authority'] ?? null) === true
            && $this->client->supportsSupervisedQueryRequests();
        if (!$this->queryTaskAuthoritySupported && $this->queries !== []) {
            $this->diagnostic('worker.query_authority_unavailable', ['worker_id' => $this->workerId,
                'mode' => 'legacy_local_timing', 'strong_authority' => false], 'warning');
        }
        $this->registered = true;
        $this->lastHeartbeatAt = $this->now();
        $this->heartbeatRetryAt = 0.0;
        $this->heartbeatRetryAttempt = 0;
        $this->prepareActivityLeaseMaintenance();
        $this->diagnostic('worker.registered', [
            'worker_id' => $this->workerId,
            'task_queue' => $this->taskQueue,
            'heartbeat_interval_seconds' => $this->heartbeatIntervalSeconds,
            'server' => $this->client->displayUrl(),
            'namespace' => $this->client->namespace,
            'workflow_types' => array_keys($this->workflows),
            'activity_types' => array_keys($this->activities),
        ]);

        $this->startCompletionPipeline();
    }

    private function startCompletionPipeline(): void
    {
        if ($this->completionPipeliningAvailable()) {
            $this->completionPipeline = new CompletionPipeline($this->pipelineTick(...), $this->capturePipelineState(...),
                $this->resetPipelineState(...), $this->resumePipelineFiber(...), $this->client->disarmWorkflowCompletion(...));
        }
    }

    /**
     * Logs a refused token (401 or 403) of a running worker.
     *
     * @return float seconds to wait before the next request
     * @throws ServerException once this kind of request was refused for the whole refusedTokenTimeout
     */
    private function goOnAfterRefusedToken(Throwable $exception): float
    {
        $refused = $this->refusedTokens->last();
        $final = $this->refusedTokens->expired($this->now(), $exception);
        if ($final !== null) {
            throw $final;
        }
        $delay = TransientFailure::delay($refused['count']);
        $this->diagnostic('worker.token_refused', ['worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
            'request' => $refused['kind'], 'status' => $refused['status'], 'attempt' => $refused['count'], 'delay_seconds' => $delay,
            'message' => sprintf("The Server refused the %s of this worker (HTTP %d). The worker tries again, and stops after %s. Check the worker's token and its role.",
                $refused['kind'], $refused['status'], $this->refusedTokens->limit())], 'error');

        return $delay;
    }

    /** A pipeline stops for good at a refused token. Tasks that it held are delivered again when their leases end. */
    private function replaceRefusedPipeline(): void
    {
        if ($this->completionPipeline?->authorityLost() !== true) {
            return;
        }
        $this->completionPipeline->finish();
        $this->completionPipeline = null;
        $this->carriedWorkflowPoll = null;
        $this->carriedActivityPoll = null;
        $this->continuationActivityPoll = null;
        $this->queryPollDeferredForCarriedWorkflow = false;
        $this->shutdownRequested = $this->shutdownByRequest;
        $this->startCompletionPipeline();
    }

    /**
     * Native Server refuses condition waits inside all()/parallel() until it advertises
     * grouped_condition_waits (server#1142). The replayer asks this only when it is about to
     * send such a wait, so ordinary workers never make the extra cluster-info request.
     *
     * @param array<string, mixed> $registration
     */
    private function discoverGroupedConditionWaitSupport(array $registration): void
    {
        $this->nativeServerVersion = null;
        $this->groupedConditionWaitsAdvertised = self::advertisesGroupedConditionWaits($registration['server_capabilities'] ?? null);
        $this->replayer->refuseNewGroupedConditionWaits($this->groupedConditionWaitRefusal(...));
    }

    private function groupedConditionWaitRefusal(): ?string
    {
        if ($this->groupedConditionWaitsAdvertised) {
            return null;
        }
        if ($this->nativeServerVersion === null) {
            $this->nativeServerVersion = false;
            try {
                $info = $this->client->workerClusterInfo();
                if (($info->raw['implementation'] ?? null) === 'rust') {
                    $this->nativeServerVersion = 'native '.($info->version ?? 'unknown version');
                }
                $this->groupedConditionWaitsAdvertised = self::advertisesGroupedConditionWaits(
                    $info->raw['worker_protocol']['server_capabilities'] ?? null);
            } catch (Throwable $exception) {
                // Unknown identity keeps today's behavior; the Server still validates every completion.
                $this->diagnostic('worker.cluster_info_unavailable', ['worker_id' => $this->workerId, 'exception' => $exception], 'warning');
            }
        }

        return is_string($this->nativeServerVersion) && !$this->groupedConditionWaitsAdvertised ? $this->nativeServerVersion : null;
    }

    private static function advertisesGroupedConditionWaits(mixed $capabilities): bool
    {
        $capability = is_array($capabilities) ? ($capabilities['grouped_condition_waits'] ?? null) : null;

        return is_array($capability) && ($capability['supported'] ?? null) === true;
    }

    /**
     * Only run() recovers, only from the Server's own answer about this registration, and never past a requested
     * shutdown. `worker_not_registered` means that the Server doesn't know the worker anymore: it started with an
     * empty database, or it heard nothing from the worker for a day. No other process holds the ID then, so
     * stopOnStaleRegistration doesn't apply.
     */
    private function recoversFromLostRegistration(Throwable $exception): bool
    {
        if ($this->shutdownByRequest || !$this->registered) {
            return false;
        }
        for ($error = $exception; $error !== null; $error = $error->getPrevious()) {
            if ($error instanceof ServerException && ($error->reason === 'worker_not_registered'
                || ($error->status === 409 && $error->reason === 'stale_worker_registration' && !$this->stopOnStaleRegistration))) {
                return true;
            }
        }

        return false;
    }

    /** @param array<string, mixed> $response */
    private function staleRegistrationPoll(array $response): bool
    {
        return !$this->stopOnStaleRegistration && !$this->shutdownByRequest && $this->registered && self::reportsStaleRegistration($response);
    }

    /** @param array<string, mixed> $response */
    private static function reportsStaleRegistration(array $response): bool
    {
        return ($response['poll_status'] ?? null) === 'stale_worker_registration'
            || in_array($response['reason'] ?? null, ['stale_worker_registration', 'worker_heartbeat_stale'], true);
    }

    /**
     * The Server has fenced this incarnation. Every claim it held is dropped without completing, failing or
     * heartbeating it, because lease expiry redelivers that work. The worker then registers again, which
     * rotates the incarnation token. Consecutive recoveries back off with jitter so this can never loop tightly.
     */
    private function recoverStaleRegistration(): bool
    {
        $this->staleRegistrationObserved = false;
        $previousToken = $this->registrationToken;
        $this->registered = false;
        $this->completionPipeline?->finish();
        $this->completionPipeline = null;
        $this->carriedWorkflowPoll = null;
        $this->queryPollDeferredForCarriedWorkflow = false;
        $this->carriedActivityPoll = null;
        $this->continuationActivityPoll = null;
        $this->workflowPollGrant = null;
        $this->claimCancellation = null;
        $this->claimDeliveredCancellationId = null;
        $this->queryTaskAuthority = null;
        $this->pollSweepRequested = false;
        $this->otherKindsSkipped = true; // The first tick looks at every kind.
        $this->shutdownRequested = $this->shutdownByRequest;
        $this->stopActivityLease();
        $this->stickyCache->clear();
        if ($this->shutdownRequested) {
            return false;
        }

        $attempt = ++$this->staleRegistrationRecoveries;
        $delaySeconds = $attempt === 1 ? 0.0
            : min(self::MAX_STALE_REGISTRATION_BACKOFF_SECONDS, 2 ** min($attempt - 2, 6)) * (0.8 + 0.2 * random_int(0, 1000) / 1000);
        $this->diagnostic('worker.reregistering', [
            'message' => 'The worker\'s registration on the Server is gone, for example because the Server started with an empty database '
                .'or the worker paused for long. Registering again.',
            'worker_id' => $this->workerId,
            'task_queue' => $this->taskQueue,
            'attempt' => $attempt,
            'delay_seconds' => $delaySeconds,
        ], 'warning');
        if ($delaySeconds > 0) {
            $this->waitForTransientRetry($delaySeconds);
        }
        $registration = $this->registerWithRetry();
        if ($registration === null) {
            return false;
        }
        $this->establishRegistration($registration);
        $this->lastStaleRegistrationRecoveryAt = $this->now();
        $this->metricsObserver->count(self::REREGISTRATION_METRIC, ['task_queue' => $this->taskQueue]);
        $this->diagnostic('worker.reregistered', [
            'worker_id' => $this->workerId,
            'task_queue' => $this->taskQueue,
            'previous_incarnation' => self::incarnationLabel($previousToken),
            'incarnation' => self::incarnationLabel($this->registrationToken),
            'attempt' => $attempt,
        ], 'info');

        return true;
    }

    /** A short fingerprint names the incarnation in logs without exposing its deregistration token. */
    private static function incarnationLabel(?string $token): ?string
    {
        return $token === null ? null : substr(hash('sha256', $token), 0, 12);
    }

    /** @param array<string, mixed> $registration */
    private function captureRegistrationFence(array $registration): void
    {
        $capabilities = $registration['server_capabilities'] ?? [];
        $token = $registration['registration_token'] ?? null;
        if (!is_array($capabilities)) {
            throw new ServerException('The worker registration fencing contract is invalid.', 201,
                'invalid_worker_registration_fence');
        }
        $lease = $capabilities[self::LEASE_REGISTRATION_TOKEN_CAPABILITY] ?? null;
        $leaseTokenSupported = is_array($lease) && ($lease['supported'] ?? null) === true
            && ($lease['field'] ?? null) === 'registration_token';
        $this->client->setLeaseRegistrationToken($this->workerId,
            $leaseTokenSupported && is_string($token) && preg_match('/^[a-f0-9]{32}$/D', $token) === 1 ? $token : null);
        $this->activityLeaseRenewalSupported = ($capabilities['activity_lease_renewal'] ?? null) === true;
        $suffix = $capabilities['sticky_history_suffix'] ?? null;
        $this->stickyHistorySuffixSupported = is_array($suffix) && ($suffix['supported'] ?? null) === true
            && ($suffix['version'] ?? null) === 1;
        $capability = $capabilities['worker_deregistration_fencing'] ?? null;
        if (($capability === null || (is_array($capability) && ($capability['supported'] ?? null) === false))
            && $token === null) {
            $this->registrationToken = null;
            return;
        }
        if (!is_array($capability) || array_is_list($capability)
            || ($capability['schema'] ?? null) !== 'durable-workflow.v2.worker-deregistration.v1'
            || ($capability['supported'] ?? null) !== true
            || ($capability['endpoint'] ?? null) !== '/worker/registrations/{workerId}/deregister'
            || ($capability['receipt_retention_seconds'] ?? null) !== 600
            || !is_string($token) || preg_match('/^[a-f0-9]{32}$/D', $token) !== 1) {
            throw new ServerException('The worker registration fencing contract is invalid.', 201,
                'invalid_worker_registration_fence');
        }
        $this->registrationToken = $token;
    }

    private function deregisterWithRetry(): void
    {
        if ($this->registrationToken === null) {
            $this->client->deregisterWorkerRegistration($this->workerId);
            return;
        }
        if (!$this->client->supportsBoundedWorkerRequests()) {
            $this->diagnostic('worker.shutdown_retry_unavailable', [
                'worker_id' => $this->workerId, 'reason' => 'unbounded_transport',
            ], 'warning');
            $this->client->deregisterWorkerRegistration($this->workerId, $this->registrationToken);
            return;
        }

        $budget = new RequestBudget(10, hrtime(true) / 1e9 + 10);
        $deadline = $this->now() + 10;
        if ($this->claimCancellation !== null) {
            $authority = new \DateTimeImmutable($this->claimCancellation->cleanupDeadlineAt);
            $budget->restrictWallAuthorityDeadline($authority);
            $deadline = min($deadline, (float) $authority->format('U.u'));
        }
        for ($attempt = 1; ; ++$attempt) {
            $budget->remainingSeconds();
            try {
                $this->client->deregisterWorkerRegistration($this->workerId, $this->registrationToken, $budget);
                return;
            } catch (ServerException $error) {
                if (!$this->isTransientDeregistrationFailure($error) || $this->now() >= $deadline) {
                    throw $error;
                }
                $delay = max(min(5.0, 0.1 * (2 ** min($attempt - 1, 6))),
                    (float) ($error->details['retry_after_seconds'] ?? 0));
                if ($this->now() + $delay >= $deadline) {
                    $this->diagnostic('worker.shutdown_budget_expired', ['worker_id' => $this->workerId,
                        'attempt' => $attempt, 'exception' => $error], 'error');
                    throw $error;
                }
                $this->diagnostic('worker.retrying', ['worker_id' => $this->workerId,
                    'operation' => 'deregister_worker', 'attempt' => $attempt,
                    'delay_seconds' => $delay, 'exception' => $error], 'warning');
                $wake = $this->now() + $delay;
                while ($this->now() < $wake) {
                    $budget->remainingSeconds();
                    ($this->sleeper)((int) ceil(min(0.1, $wake - $this->now()) * 1_000_000));
                }
            }
        }
    }

    private function isTransientDeregistrationFailure(ServerException $error): bool
    {
        if ($error->isTransientConnectionFailure() || $error->isTransientUpstreamFailure()) {
            return true;
        }
        $reply = $error->details;
        return $error->status === 503
            && in_array($error->reason, ['backend_lock_pressure', 'backend_unavailable'], true)
            && $reply !== null && !array_is_list($reply)
            && ($reply['reason'] ?? null) === $error->reason
            && ($reply['operation'] ?? null) === 'deregister_worker'
            && ($reply['worker_id'] ?? null) === $this->workerId
            && ($reply['registration_token'] ?? null) === $this->registrationToken
            && ($reply['outcome'] ?? null) === 'unknown'
            && ($reply['retryable'] ?? null) === true
            && is_int($reply['retry_after_seconds'] ?? null) && $reply['retry_after_seconds'] > 0;
    }

    /** Validate every registered command contract without contacting the server. */
    public function validate(): void
    {
        foreach ($this->workflows as $name => $handler) {
            $this->assertValidDeclarationName((string) $name, 'workflow');
            $this->assertHandlerContext($handler->contract(), WorkflowContext::class, "workflow {$name}");
        }
        foreach ($this->activities as $name => $handler) {
            $this->assertValidDeclarationName((string) $name, 'activity');
            $this->assertHandlerContext($handler->contract(), ActivityContext::class, "activity {$name}");
        }
        foreach ($this->queries as $workflowType => $handlers) {
            foreach ($handlers as $name => $handler) {
                $this->assertValidDeclarationName((string) $name, 'query');
                $this->assertHandlerContext($handler->contract(), QueryContext::class, "query {$workflowType}.{$name}");
            }
        }
        foreach ($this->signals as $workflowType => $handlers) {
            foreach (array_keys($handlers) as $name) {
                $this->assertValidDeclarationName((string) $name, 'signal');
            }
        }
        foreach ($this->updates as $workflowType => $handlers) {
            foreach ($handlers as $name => $handler) {
                $this->assertValidDeclarationName((string) $name, 'update');
                $this->assertHandlerContext(
                    $handler->contract(),
                    QueryContext::class,
                    "update {$workflowType}.{$name}",
                );
            }
        }
        foreach ($this->updateValidators as $workflowType => $handlers) {
            foreach ($handlers as $name => $handler) {
                if (!isset($this->updates[$workflowType][$name])) {
                    throw new \InvalidArgumentException(
                        "Update validator {$workflowType}.{$name} has no registered update.",
                    );
                }
                $this->assertHandlerContext(
                    $handler->contract(),
                    QueryContext::class,
                    "update validator {$workflowType}.{$name}",
                );
            }
        }
    }

    /**
     * Return the complete local definition sent during worker registration.
     *
     * @return array{
     *     workflows: list<string>,
     *     activities: list<string>,
     *     workflow_commands: array<array-key, mixed>
     * }
     */
    public function contracts(): array
    {
        return [
            'workflows' => $this->declarationNames($this->workflows),
            'activities' => $this->declarationNames($this->activities),
            'workflow_commands' => $this->workflowCommandContracts(),
        ];
    }

    /**
     * Resolve a registered callable for the public worker test harness.
     *
     * @internal Applications should use register() or the explicit low-level registration methods.
     */
    public function registeredHandler(string $kind, string $name, ?string $workflowType = null): callable
    {
        $handler = match ($kind) {
            'workflow' => $this->workflows[$name] ?? null,
            'activity' => $this->activities[$name] ?? null,
            'query' => $workflowType === null ? null : ($this->queries[$workflowType][$name] ?? null),
            'signal' => $workflowType === null ? null : ($this->signals[$workflowType][$name] ?? null),
            'update' => $workflowType === null ? null : ($this->updates[$workflowType][$name] ?? null),
            'update_validator' => $workflowType === null ? null : ($this->updateValidators[$workflowType][$name] ?? null),
            default => null,
        };
        if ($handler === null) {
            $identity = $workflowType === null ? $name : "{$workflowType}.{$name}";
            throw new \InvalidArgumentException("No {$kind} handler is registered for {$identity}.");
        }

        return $handler;
    }

    /** @return array<string, mixed>|null */
    private function registerWithRetry(): ?array
    {
        $this->replayer->useParallelGroupPolicies([]);
        $groupPolicies = $this->discoverParallelGroupPolicies();
        if ($this->requireQueryTaskAuthority) {
            if ($this->client->workerProtocolVersion !== '1.20' || !$this->client->supportsSupervisedQueryRequests()) {
                throw new WorkflowClaimAborted('Query authority requires protocol 1.20 and bounded Worker transport.');
            }
            $protocol = $this->retryUntypedOutage('cluster_info',
                fn (): array => $this->client->withBoundedWorkerRequests()->workerClusterInfo()->raw)['worker_protocol'] ?? null;
            if (!is_array($protocol) || ($protocol['server_capabilities']['query_task_authority'] ?? null) !== true) {
                throw new WorkflowClaimAborted('The runtime does not advertise query task authority.');
            }
        }
        if ($this->enableCooperativeCancellation) {
            $protocol = $this->retryUntypedOutage('cluster_info',
                fn (): array => $this->client->workerClusterInfo()->raw)['worker_protocol'] ?? null;
            if (!is_array($protocol) || !is_string($protocol['version'] ?? null)
                || !Version::supportsCooperativeCancellation($protocol['version'])
                || ($protocol['server_capabilities']['cooperative_cancellation'] ?? null) !== true) {
                throw new WorkflowClaimAborted('Cooperative cancellation requires explicit compatible runtime discovery.');
            }
            if ($this->enablePreparedLocalActivities
                && ($protocol['server_capabilities']['prepared_local_activities'] ?? null) !== true) {
                throw new WorkflowClaimAborted('prepared_local_activity_not_supported: the Server must advertise the installed prepared-local bridge.');
            }
            $this->preparedLocalActivityGroupsSupported = $this->enablePreparedLocalActivities
                && ($protocol['server_capabilities']['prepared_local_activity_groups'] ?? null) === true;
            $policies = $protocol['server_capabilities']['prepared_local_activity_cancellation_policies'] ?? null;
            $this->preparedLocalActivityCancellationPolicies = $this->enablePreparedLocalActivities && is_array($policies)
                ? array_values(array_filter(['try_cancel', 'wait_cancellation_completed'], static fn (string $policy): bool => in_array($policy, $policies, true)))
                : [];
        }
        $this->updateValidationTasksEnabled = false;
        $protection = $this->client->payloadProtection();
        if ($protection !== null && !$protection->canWrite()) {
            throw new PayloadProtectionException('payload_key_unavailable');
        }
        $protectedUpdates = false;
        $protectedSignals = false;
        $hasValidators = $this->hasUpdateValidators();
        if ($hasValidators || ($protection !== null && ($this->updates !== [] || $this->signals !== []))) {
            $protocol = $this->retryUntypedOutage('cluster_info',
                fn (): array => $this->client->workerClusterInfo()->raw)['worker_protocol'] ?? null;
            $supportsValidation = self::serverSupportsUpdateValidationTasks($protocol);
            if ($hasValidators && !$supportsValidation) {
                throw new WorkflowClaimAborted('update_validation_tasks_unavailable: this worker declares update '
                    .'validators, but the Server does not advertise synchronous pre-accept update validation with '
                    .'multiplexed workflow/update-validation polling. Registration is refused so validated updates '
                    .'are never accepted without validator approval.');
            }
            $protectedUpdates = $protection !== null && $supportsValidation
                && ($protocol['server_capabilities'][self::PROTECTED_UPDATE_TASKS_CAPABILITY] ?? null) === true;
            $protectedSignals = $protection !== null && $supportsValidation && $this->signals !== []
                && ($protocol['server_capabilities'][self::PROTECTED_SIGNAL_VALIDATION_CAPABILITY] ?? null) === true;
            $this->updateValidationTasksEnabled = $hasValidators || $protectedUpdates || $protectedSignals;
        }
        $attempt = 0;
        while (!$this->shutdownRequested) {
            try {
                $registration = $this->client->registerWorker(
                    $this->workerId,
                    $this->taskQueue,
                    $this->declarationNames($this->workflows),
                    $this->declarationNames($this->activities),
                    [
                        'query_tasks',
                        'workflow_updates',
                        ...($protection !== null ? [self::PROTECTED_QUERY_TASKS_CAPABILITY] : []),
                        ...($protectedUpdates ? [self::PROTECTED_UPDATE_TASKS_CAPABILITY] : []),
                        ...($protectedSignals ? [self::PROTECTED_SIGNAL_VALIDATION_CAPABILITY] : []),
                        'durable_history_replay',
                        ConditionInputOrder::CAPABILITY,
                        ConditionWaitResolutionClock::CAPABILITY,
                        self::LEASE_REGISTRATION_TOKEN_CAPABILITY,
                        'grouped_condition_wait_replay',
                        'workflow_entry_arguments_validation',
                        'graceful_shutdown',
                        'message_streams',
                        'memo_upserts',
                        'typed_search_attributes',
                        'durable_selection',
                        'local_activities',
                        'worker_sessions',
                        'sticky_execution',
                        'cross_kind_poll_wake',
                        'sticky_history_suffix',
                        ActivityHeartbeatResume::CAPABILITY,
                        // server#1598: provisional activity delivery, admitted before the activity runs.
                        ...($this->activities !== [] ? [ActivityDelivery::CAPABILITY] : []),
                        // Server #1477: this worker replays and presents retained activity failure causes.
                        ...($this->workflows !== [] ? [ActivityFailureCauses::READER_CAPABILITY] : []),
                        ...($groupPolicies !== [] ? [ParallelGroupPolicies::CAPABILITY] : []),
                        ...($this->client->workerProtocolVersion === '1.20' ? [\DurableWorkflow\Worker\TaskDelivery::CAPABILITY] : []),
                        // Timeout cleanup is delivered through cooperative cancellation (server#1201).
                        ...($this->enableCooperativeCancellation
                            ? ['cooperative_cancellation', 'nexus_cooperative_cancellation', TimeoutCleanup::CAPABILITY] : []),
                        ...($this->enablePreparedLocalActivities ? ['prepared_local_activities'] : []),
                        ...($this->preparedLocalActivityGroupsSupported ? ['prepared_local_activity_groups'] : []),
                        ...($this->preparedLocalActivityCancellationPolicies !== [] ? ['prepared_local_activity_cancellation_policies'] : []),
                        ...($this->updateValidationTasksEnabled ? [self::UPDATE_VALIDATION_TASKS_CAPABILITY] : []),
                        // sdk-php#755: what this worker offers sessions, matched against their requirements.
                        ...$this->sessionCapabilities,
                    ],
                    buildId: $this->buildId,
                    workflowCommandContracts: $this->workflowCommandContracts(),
                    capabilityManifest: [
                        ...CapabilityManifest::portableWorkerAffinity(),
                        ...($groupPolicies !== [] ? [
                            ParallelGroupPolicies::CAPABILITY => ParallelGroupPolicies::descriptor($groupPolicies),
                        ] : []),
                        ContinueAsNewTargetBuild::CAPABILITY => [
                            'supported' => true,
                            'minimum_protocol_version' => Version::CONTINUE_AS_NEW_TARGET_BUILD_PROTOCOL,
                        ],
                        // Server #1017: a suffix is accepted only when it continues the cached prefix exactly.
                        'sticky_history_suffix' => ['supported' => true, 'minimum_protocol_version' => '1.18', 'version' => 1],
                        ...($this->preparedLocalActivityCancellationPolicies !== [] ? [
                            'prepared_local_activity_cancellation_policies' => [
                                'supported' => true,
                                'minimum_protocol_version' => Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL,
                                'implementation' => 'prepared_local_policy_admission_and_replay',
                            ],
                        ] : []),
                        ...($this->enablePreparedLocalActivities ? [
                            'prepared_local_activities' => [
                                'supported' => true,
                                'minimum_protocol_version' => Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL,
                                'implementation' => 'durable_sequential_admission',
                            ],
                        ] : []),
                        ...($this->preparedLocalActivityGroupsSupported ? [
                            'prepared_local_activity_groups' => [
                                'supported' => true,
                                'minimum_protocol_version' => Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL,
                                'implementation' => 'durable_atomic_all_admission',
                            ],
                        ] : []),
                        ...($this->enableCooperativeCancellation ? [
                            'nexus_cooperative_cancellation' => [
                                'supported' => true,
                                'minimum_protocol_version' => Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL,
                                'implementation' => 'owned_workflow_run_canonical_delivery',
                                'binding_kinds' => ['workflow_run'],
                            ],
                            'cooperative_cancellation' => [
                                'supported' => true,
                                'minimum_protocol_version' => Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL,
                                'implementation' => 'authored_call_canonical_delivery',
                            ],
                            TimeoutCleanup::CAPABILITY => TimeoutCleanup::manifestEntry(),
                        ] : []),
                    ],
                    workflowDefinitionFingerprints: $this->workflowDefinitionFingerprints(),
                    supportedPatchIds: $this->supportedPatchIds,
                    maxConcurrentWorkerSessions: $this->maxConcurrentWorkerSessions ?? self::DEFAULT_MAX_CONCURRENT_WORKER_SESSIONS,
                );
                if ($groupPolicies !== []) {
                    $this->confirmParallelGroupPolicies($registration, $groupPolicies);
                    $this->replayer->useParallelGroupPolicies($groupPolicies);
                }

                return $registration;
            } catch (ServerException $exception) {
                // A typed registration refusal keeps its protocol backoff. An
                // outage (a Server warming up or down, a refused or reset
                // connection, an empty reply, a bodiless 502/503/504 from a
                // load balancer, #448) uses the shared jittered schedule.
                // Registration is idempotent: Server 3.17.0 accepts the same
                // worker ID registering again, so repeating it after a lost
                // reply is safe.
                $untypedOutage = !$this->isTransientRegistrationFailure($exception)
                    && TransientFailure::is($exception, acknowledgement: true);
                if ($this->managedRun && $this->refusedTokens->refusal($exception) !== null) {
                    $this->waitForTransientRetry($this->goOnAfterRefusedToken($exception));
                    continue;
                }
                if (!$untypedOutage && !$this->isTransientRegistrationFailure($exception)) {
                    throw $exception;
                }

                ++$attempt;
                $delaySeconds = $untypedOutage
                    ? TransientFailure::delay($attempt, TransientFailure::retryAfterSeconds($exception, $this->now()))
                    : $this->transientRetryDelay($attempt, $exception->details['retry_after_seconds'] ?? null);
                if ($this->transientPollRetryObserver !== null) {
                    ($this->transientPollRetryObserver)('registration', $attempt, $delaySeconds, $exception);
                }
                $this->diagnostic('worker.retrying', [
                    'worker_id' => $this->workerId,
                    'operation' => 'registration',
                    'attempt' => $attempt,
                    'delay_seconds' => $delaySeconds,
                    'exception' => $exception,
                ], 'warning');
                $this->observeOutage('registration', $exception);
                $this->waitForTransientRetry($delaySeconds);
            }
        }

        return null;
    }

    /** @return list<string> */
    private function discoverParallelGroupPolicies(): array
    {
        if ($this->requestedParallelGroupPolicies === []) {
            return [];
        }

        $info = $this->retryUntypedOutage('cluster_info', fn (): array => $this->client->workerClusterInfo()->raw);
        $protocol = $info['worker_protocol'] ?? null;
        $capabilities = is_array($protocol) ? ($protocol['server_capabilities'] ?? null) : null;
        if (!is_array($capabilities) || !array_key_exists(ParallelGroupPolicies::CAPABILITY, $capabilities)) {
            return [];
        }

        try {
            $offered = ParallelGroupPolicies::readDescriptor($capabilities[ParallelGroupPolicies::CAPABILITY]);
        } catch (\InvalidArgumentException $error) {
            throw new WorkflowClaimAborted($error->getMessage(), previous: $error);
        }

        return array_values(array_intersect($this->requestedParallelGroupPolicies, $offered));
    }

    /**
     * @param array<string, mixed> $registration
     * @param non-empty-list<string> $expected
     */
    private function confirmParallelGroupPolicies(array $registration, array $expected): void
    {
        $manifest = $registration['capability_manifest'] ?? null;
        $flags = $registration['capabilities'] ?? null;
        try {
            if (($registration['registered'] ?? null) === true
                && ($registration['worker_id'] ?? null) === $this->workerId
                && ($registration['task_queue'] ?? null) === $this->taskQueue
                && ($registration['namespace'] ?? null) === $this->client->namespace
                && is_array($flags) && array_is_list($flags) && in_array(ParallelGroupPolicies::CAPABILITY, $flags, true)
                && is_array($manifest)
                && ParallelGroupPolicies::readDescriptor($manifest[ParallelGroupPolicies::CAPABILITY] ?? null) === $expected) {
                return;
            }
        } catch (\InvalidArgumentException $error) {
            throw new WorkflowClaimAborted('Server did not acknowledge the negotiated parallel group policies.', previous: $error);
        }

        throw new WorkflowClaimAborted('Server did not acknowledge the negotiated parallel group policies.');
    }

    /**
     * Escalate a lasting outage: one `worker.outage_persisting` error once it
     * has lasted 60 s, then one every 5 minutes, until a request succeeds.
     */
    private function observeOutage(string $operation, Throwable $exception, string $tracker = 'server'): void
    {
        $now = $this->now();
        $this->outageStartedAt[$tracker] ??= $now;
        $lasted = $now - $this->outageStartedAt[$tracker];
        if ($lasted < self::OUTAGE_ERROR_AFTER_SECONDS || (isset($this->outageErrorLoggedAt[$tracker])
            && $now - $this->outageErrorLoggedAt[$tracker] < self::OUTAGE_ERROR_EVERY_SECONDS)) {
            return;
        }
        $this->outageErrorLoggedAt[$tracker] = $now;
        $this->diagnostic('worker.outage_persisting', ['worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
            'operation' => $operation, 'outage_seconds' => round($lasted, 1), 'exception' => $exception], 'error');
    }

    /**
     * End a tracked outage. Ordinary requests succeeding end the `server`
     * outage; only a request that needed cluster info ends that one, because
     * polls keep succeeding while discovery alone is down.
     */
    private function clearOutage(string $tracker = 'server'): void
    {
        unset($this->outageStartedAt[$tracker], $this->outageErrorLoggedAt[$tracker]);
    }

    private function isTransientRegistrationFailure(ServerException $exception): bool
    {
        if ($this->isTransientDatabaseFailure($exception, 'register_worker')
            || $exception->isStorageAdmissionFailure()) {
            return true;
        }

        if ($exception->status !== 503 || $exception->reason !== 'backend_lock_pressure') {
            return false;
        }

        $response = $exception->details;
        if ($response === null || array_is_list($response)) {
            return false;
        }

        $backend = $response['backend'] ?? null;

        return ($response['reason'] ?? null) === 'backend_lock_pressure'
            && ($response['operation'] ?? null) === 'register_worker'
            && ($response['worker_id'] ?? null) === $this->workerId
            && ($response['task_queue'] ?? null) === $this->taskQueue
            && ($response['registered'] ?? null) === false
            && ($response['retryable'] ?? null) === true
            && is_int($response['retry_after_seconds'] ?? null)
            && $response['retry_after_seconds'] > 0
            && is_array($backend)
            && ($backend['lock_pressure'] ?? null) === true;
    }

    /**
     * Execute at most one task of each kind during an ordinary tick.
     * Shutdown also drains a lease already delivered by a completion.
     * This does not establish or close registration.
     * Use run() for the managed worker lifecycle.
     */
    public function tick(int $pollTimeoutSeconds = 1): bool
    {
        $managed = $this->pipelineManagedTick;
        $this->pipelineManagedTick = false;
        try {
            return $this->tickAllKinds($pollTimeoutSeconds);
        } finally {
            $this->pipelineManagedTick = $managed;
        }
    }

    private function pipelineTick(int $pollTimeoutSeconds): bool
    {
        $stop = $this->shutdownRequested && $this->completionPipeline?->prefetched !== null;
        $this->pipelineManagedTick = true;
        $this->drainingCarriedLease = $stop;
        if ($stop) {
            $this->shutdownRequested = false;
        }
        try {
            return $this->tickAllKinds($pollTimeoutSeconds);
        } finally {
            $this->pipelineManagedTick = false;
            $this->drainingCarriedLease = false;
            $this->shutdownRequested = $stop || $this->shutdownRequested;
        }
    }

    /**
     * The Server wakes a held poll only for work that becomes ready while it is held. Work of
     * another kind that was ready before waits until the poll ends (server#2087). So a tick after
     * handled work doesn't wait, and only the workflow poll of an idle tick waits: starts, signals
     * and updates never fall between two polls. An idle run() looks at activities and queries after
     * every second empty wait, which finds one that became ready between two workflow polls.
     */
    private function tickAllKinds(int $pollTimeoutSeconds): bool
    {
        $handled = $this->performTick($pollTimeoutSeconds);
        if ($handled) {
            $this->pollSweepRequested = true;
        }

        return $handled;
    }

    private function performTick(int $pollTimeoutSeconds): bool
    {
        if ($this->shutdownRequested) {
            return false;
        }

        if ($this->pollSweepRequested) {
            $pollTimeoutSeconds = 0;
            $this->pollSweepRequested = false;
        }

        $handled = false;
        $workflowPoll = $this->pollWorkflowForTick($pollTimeoutSeconds);
        if ($workflowPoll === null) {
            return false;
        }
        if ($this->stopForTerminalPoll($workflowPoll)) {
            return false;
        }
        $this->rememberWorkflowPollCapabilities($workflowPoll);
        $this->heartbeatIfDue();
        $this->crossKindPollWakeReceived($workflowPoll);
        $workflowTask = $this->taskFromPoll($workflowPoll);
        $this->otherKindsSkipped = $workflowTask === null && $pollTimeoutSeconds > 0 && $this->managedRun
            && !$this->otherKindsSkipped && !$this->pollSweepRequested && $this->completionPipeline === null
            && $this->carriedActivityPoll === null && $this->carriedWorkflowPoll === null;
        if ($this->otherKindsSkipped) {
            return false;
        }
        if ($workflowTask !== null) {
            $this->executePolledTask($this->polledWorkflowTaskKind($workflowTask), $workflowTask);
            $handled = true;
        }
        // Parse the sideband only after the parent task's completion/observation has finished.
        if ($this->carriedActivityPoll !== null && !$this->carriedActivityPoll->observeCompletion('activity_poll')) {
            $this->carriedActivityPoll = null;
        }
        $this->observeCarriedWorkflowCompletion();
        if (($this->carriedActivityPoll?->hasLease() ?? false) && ($this->carriedWorkflowPoll?->hasLease() ?? false)) {
            throw new ServerException('A completion cannot deliver both carried task kinds.', 200, 'invalid_carried_poll_response');
        }
        $stopAfterCarriedLease = $this->shutdownRequested;
        if ($stopAfterCarriedLease && !($this->carriedActivityPoll?->hasLease() ?? false)) {
            return $this->drainCarriedWorkflowLease() || $handled;
        }
        $this->drainingCarriedLease = $stopAfterCarriedLease;
        if ($stopAfterCarriedLease) {
            // Finish only a lease already delivered by the completion; create no new carrier.
            $this->shutdownRequested = false;
        }
        $this->continuationChainLength = 0;
        try {
            do {
                $activityPoll = $this->pollWithRetry(
                    'activity',
                    fn (string $requestId, int $timeoutSeconds): array => $this->client->pollActivityTaskResponse(
                        $this->workerId,
                        $this->taskQueue,
                        $timeoutSeconds,
                        $requestId,
                    ),
                    0,
                    $this->carriedActivityPoll,
                );
                if ($activityPoll === null) {
                    return $handled;
                }
                if ($this->stopForTerminalPoll($activityPoll)) {
                    return $handled;
                }
                $this->rememberCarriedPollCapabilities($activityPoll);
                $this->heartbeatIfDue();
                $this->crossKindPollWakeReceived($activityPoll);
                $activityTask = $this->taskFromPoll($activityPoll);
                $admitted = false;
                if ($activityTask !== null && ActivityDelivery::required($activityTask)) {
                    // server#1598: a reservation runs only once admitted; a draining Worker releases it.
                    // An admitted attempt is in-flight work, which a drain finishes.
                    $reserved = $activityTask;
                    try {
                        $activityTask = $this->settleProvisionalActivity($activityPoll, $reserved);
                    } catch (Throwable $fault) {
                        // Nothing ran. The Server offers the attempt again when its lease ends.
                        $activityTask = null;
                        $this->containTaskFault('activity', $reserved, $fault);
                    }
                    $admitted = $activityTask !== null;
                }
                if ($activityTask !== null && !$admitted && $this->shutdownRequested && !$this->drainingCarriedLease) {
                    // SIGINT or SIGTERM arrived while this poll was in flight. Drain finishes
                    // work that was already running and starts none (.github#536).
                    $this->leaveActivityClaimForShutdown($activityTask);
                    $activityTask = null;
                }
                if ($activityTask !== null) {
                    // Only the poll response carries server_capabilities; the claim alone cannot
                    // distinguish an older Server from a supported claim without a checkpoint.
                    $this->polledActivityHeartbeatResume = ActivityHeartbeatResume::fromPoll(
                        $activityPoll, $this->client->namespace, $this->workerId, $this->taskQueue);
                    try {
                        $this->executePolledTask('activity', $activityTask);
                    } finally {
                        $this->polledActivityHeartbeatResume = null;
                    }
                    $handled = true;
                }
                // Server #1181: an accepted v2 continuation leased the run's next activity.
                $this->carriedActivityPoll = $this->takeContinuationActivityLease();
                if ($this->carriedActivityPoll !== null) {
                    ++$this->continuationChainLength;
                }
                if ($this->carriedActivityPoll !== null && $this->shutdownRequested) {
                    // Finish only the lease the completion already delivered; create no new carrier.
                    $stopAfterCarriedLease = true;
                    $this->drainingCarriedLease = true;
                    $this->shutdownRequested = false;
                }
            } while ($this->carriedActivityPoll !== null);
        } finally {
            $this->carriedActivityPoll = null;
            $this->continuationActivityPoll = null;
            $this->shutdownRequested = $stopAfterCarriedLease || $this->shutdownRequested;
            $this->drainingCarriedLease = false;
        }
        $this->observeCarriedWorkflowCompletion();
        if ($this->shutdownRequested) {
            return $this->drainCarriedWorkflowLease() || $handled;
        }
        if ($this->carriedWorkflowPoll?->hasLease() ?? false) {
            // Handle the already-leased workflow next. One deferred query poll
            // prevents a new workflow lease from being carried in the meantime.
            $this->queryPollDeferredForCarriedWorkflow = true;
            return $handled;
        }
        $this->queryPollDeferredForCarriedWorkflow = false;

        $queryPoll = $this->pollWithRetry(
            'query',
            fn (string $requestId, int $timeoutSeconds): array => $this->client->pollQueryTaskResponse(
                $this->workerId,
                $this->taskQueue,
                $timeoutSeconds,
                $requestId,
            ),
            0,
        );
        if ($queryPoll === null) {
            return $handled;
        }
        if ($this->managedRun && self::reportsStaleRegistration($queryPoll)) {
            // Servers up to 3.75 also answer this when they have no record of the worker. The next workflow poll,
            // which starts every tick, or a heartbeat says which of the two it is (durable-workflow/.github#954).
            return $handled;
        }
        if ($this->stopForTerminalPoll($queryPoll)) {
            return $handled;
        }
        $this->heartbeatIfDue();
        $this->crossKindPollWakeReceived($queryPoll);
        $queryTask = $this->taskFromPoll($queryPoll);
        if ($queryTask !== null) {
            $this->executePolledTask('query', $queryTask);
            $handled = true;
        }

        return $handled;
    }

    private function negotiatedStagedPatches(): bool
    {
        return $this->supportedPatchIds !== null && $this->client->stagedWorkflowPatchesNegotiated($this->workerId, $this->taskQueue);
    }

    private function completionPipeliningAvailable(): bool
    {
        return $this->enableCompletionPipelining && !$this->enableCooperativeCancellation
            && $this->telemetry === null && !$this->metricsObserver->enabled()
            && $this->client->supportsCompletionPipelining();
    }

    /** @return array<string, mixed>|null */
    private function pollWorkflowForTick(int $pollTimeoutSeconds): ?array
    {
        $retry = $this->pipelineManagedTick ? $this->completionPipeline?->recovery : null;
        try {
            $carriedWorkflow = $this->carriedWorkflowPoll;
            $retryResponse = null;
            $previousAttempts = 0;
            if ($retry !== null) {
                $this->waitForPollRetry('workflow', 1, $retry->error);
                if ($this->shutdownRequested) {
                    return null;
                }
                $previousAttempts = 1;
                if ($this->isPollCapacityRefusal($retry->error)) {
                    $retryResponse = $retry->error->details;
                } else {
                    $carriedWorkflow = $retry->carried;
                }
            }
            $prefetch = $this->pipelineManagedTick ? $this->completionPipeline?->prefetched : null;
            if ($retryResponse !== null) {
                $workflowPoll = $retryResponse;
            } elseif ($prefetch !== null) {
                $this->completionPipeline->prefetched = null;
                $this->workflowPollGrant = $prefetch->grant;
                $this->workflowPollStartedAt = $prefetch->startedAt;
                $workflowPoll = $prefetch->response;
            } else {
                $workflowPoll = $this->pollWithRetry(
                    'workflow',
                    fn (string $requestId, int $timeoutSeconds): array => $this->client->pollWorkflowTaskResponse(
                        $this->workerId,
                        $this->taskQueue,
                        $timeoutSeconds,
                        $requestId,
                        self::WORKFLOW_HISTORY_PAGE_SIZE,
                        $this->workflowPollTaskKinds($carriedWorkflow),
                    ),
                    $pollTimeoutSeconds,
                    $carriedWorkflow,
                    $previousAttempts,
                );
            }
            if ($this->carriedWorkflowPoll === $carriedWorkflow) {
                $this->carriedWorkflowPoll = null;
            }
            return $workflowPoll;
        } finally {
            // Heartbeats must keep this unresolved slot busy throughout backoff and recovery.
            if ($retry !== null && $this->completionPipeline?->recovery === $retry) {
                $this->completionPipeline->recovery = null;
            }
        }
    }

    /** @param array<string, mixed> $response */
    private function crossKindPollWakeReceived(array $response): void
    {
        if (($response['poll_status'] ?? null) === 'task_queue_changed') {
            $this->pollSweepRequested = true;
        }
    }

    /** @param array<string, mixed> $response */
    private function rememberWorkflowPollCapabilities(array $response): void
    {
        $this->rememberWorkflowMemoCapability($response);
        $capabilities = $response['server_capabilities'] ?? null;
        $this->localActivityFailureDetailsMaxBytes = LocalActivityFailureDetails::limit($capabilities);
        $this->rememberCarriedPollCapabilities($response);
        $supportedCommands = is_array($capabilities) ? ($capabilities['supported_workflow_task_commands'] ?? null) : null;
        $this->serviceOperationsSupported = is_array($supportedCommands)
            && in_array('start_service_operation', $supportedCommands, true);
        $this->childStartTurnSupported = is_array($capabilities)
            && ($capabilities['child_workflow_start_turn'] ?? null) === true;
        $this->childWorkflowIdSupported = is_array($capabilities)
            && ($capabilities['child_workflow_explicit_id'] ?? null) === true;
        $this->selectionChildAwaitAdvertised = is_array($capabilities)
            && ($capabilities['selection_child_await'] ?? null) === true;
        $this->signalExternalWorkflowSupported = is_array($capabilities)
            && ($capabilities['signal_external_workflow'] ?? null) === true;
        $this->replayer->useConditionOccurrenceDeadline(is_array($capabilities)
            && ($capabilities['condition_wait_occurrence_deadline'] ?? null) === true);
        if (self::advertisesGroupedConditionWaits($capabilities)) {
            $this->groupedConditionWaitsAdvertised = true;
        }
    }

    /** @param array<string, mixed> $response */
    private function rememberCarriedPollCapabilities(array $response): void
    {
        $capabilities = $response['server_capabilities'] ?? null;
        $this->workflowCompletionActivityPollSupported = is_array($capabilities)
            && ($capabilities['workflow_task_completion_activity_poll'] ?? null) === true;
        $this->activityCompletionWorkflowPollSupported = is_array($capabilities)
            && ($capabilities['activity_completion_workflow_poll'] ?? null) === true;
        $this->workflowCompletionWorkflowPollSupported = is_array($capabilities)
            && ($capabilities['workflow_task_completion_workflow_poll'] ?? null) === true;
        $continuation = is_array($capabilities) ? ($capabilities['activity_workflow_continuation'] ?? null) : null;
        $this->activityContinuation = is_array($continuation) && ($continuation['version'] ?? null) === 1
            && is_array($continuation['supported_commands'] ?? null) && is_int($continuation['max_commands'] ?? null)
            && ($continuation['complete_endpoint'] ?? null) === '/worker/activity-tasks/{taskId}/continuation/complete'
            ? $continuation : null;
        $this->activityContinuationV2 = self::activityContinuationV2Contract($continuation);
    }

    /**
     * Server #1181: the v2 member of activity_workflow_continuation, or null. It is read on its
     * own, so a malformed member disables v2 and never v1.
     *
     * @return array{supported_commands: list<string>, max_commands: int}|null
     */
    private static function activityContinuationV2Contract(mixed $continuation): ?array
    {
        if (!is_array($continuation)) {
            return null;
        }
        $versions = $continuation['supported_versions'] ?? null;
        $v2 = $continuation['v2'] ?? null;
        if (!is_array($versions) || !in_array(2, $versions, true) || !is_array($v2) || array_is_list($v2)
            || ($v2['version'] ?? null) !== 2
            || ($v2['complete_endpoint'] ?? null) !== '/worker/activity-tasks/{taskId}/continuation/complete') {
            return null;
        }
        $commands = $v2['supported_commands'] ?? null;
        $maxCommands = $v2['max_commands'] ?? null;
        $required = $v2['requires_worker_capabilities'] ?? null;
        if (!is_array($commands) || !array_is_list($commands) || $commands === []
            || array_filter($commands, static fn (mixed $command): bool => !is_string($command)) !== []
            || !is_int($maxCommands) || $maxCommands < 1
            || !is_array($required) || !array_is_list($required)
            // Every Worker registers both; a requirement it does not know is never met.
            || array_diff($required, self::CONTINUATION_V2_WORKER_CAPABILITIES) !== []
            || !is_int($v2['tail_max_events'] ?? null) || $v2['tail_max_events'] < 1
            || !is_int($v2['tail_max_bytes'] ?? null) || $v2['tail_max_bytes'] < 1) {
            return null;
        }

        return ['supported_commands' => $commands, 'max_commands' => $maxCommands];
    }

    /**
     * Server #1181: v2 is used only when the option is not false, the Server advertises a well-formed
     * v2 member and has not refused its version, and this registration takes sticky history suffixes.
     * Worker interceptors wrap every workflow task, so they keep the ordinary path, as in v1. A
     * continuation carries a plain result envelope, so payload protection keeps the ordinary path too.
     * A worker without activities never speculates, so it asks for no tail either.
     */
    private function activityContinuationV2Selected(): bool
    {
        return !$this->negotiatedStagedPatches() && $this->enableActivityContinuation !== false
            && $this->activityContinuationV2 !== null
            && !$this->activityContinuationV2Refused && $this->stickyHistorySuffixSupported
            && $this->interceptors->isEmpty() && $this->client->payloadProtection() === null
            && $this->activities !== [];
    }

    private function observeCarriedWorkflowCompletion(): void
    {
        if ($this->carriedWorkflowPoll !== null && !$this->carriedWorkflowPoll->observeCompletion('workflow_poll')) {
            $this->carriedWorkflowPoll = null;
        }
    }

    private function drainCarriedWorkflowLease(): bool
    {
        if (!($this->carriedWorkflowPoll?->hasLease() ?? false)) {
            return false;
        }
        $stop = $this->shutdownRequested;
        $this->shutdownRequested = false;
        $this->drainingCarriedLease = true;
        try {
            $response = $this->pollWithRetry('workflow',
                fn (string $id, int $timeout): array => $this->client->pollWorkflowTaskResponse(
                    $this->workerId, $this->taskQueue, $timeout, $id, self::WORKFLOW_HISTORY_PAGE_SIZE),
                0, $this->carriedWorkflowPoll);
            $this->carriedWorkflowPoll = null;
            if ($response !== null && !$this->stopForTerminalPoll($response)) {
                $this->rememberWorkflowPollCapabilities($response);
                $task = $this->taskFromPoll($response);
                if ($task !== null) {
                    $this->executePolledTask('workflow', $task);

                    return true;
                }
            }

            return false;
        } finally {
            $this->carriedWorkflowPoll = null;
            $this->shutdownRequested = $stop || $this->shutdownRequested;
            $this->drainingCarriedLease = false;
        }
    }

    /**
     * @param \Closure(string, int): array<string, mixed> $poll
     * @return array<string, mixed>|null
     */
    private function pollWithRetry(string $taskKind, \Closure $poll, int $requestedTimeoutSeconds, ?CarriedPoll $carried = null, int $previousAttempts = 0): ?array
    {
        $attempt = $previousAttempts;
        $requestId = $carried === null ? 'php-'.$taskKind.'-poll-'.bin2hex(random_bytes(16))
            : $carried->request['poll_request_id'];
        $answer = $carried?->takeAnswer();
        if ($taskKind === 'activity') {
            $this->claimingActivityTask = null;
        }
        while (!$this->shutdownRequested) {
            try {
                $this->claimBeingRead = null;
                $timeoutSeconds = $this->preparePoll($requestedTimeoutSeconds);
                if ($this->shutdownRequested) {
                    return null;
                }

                if ($carried !== null && $answer !== null) {
                    $currentAnswer = $answer;
                    $answer = null;
                    if ($taskKind === 'workflow') {
                        $this->workflowPollGrant = null;
                        $this->workflowPollStartedAt = $carried->startedAt;

                        return $this->client->carriedWorkflowPollResponse($currentAnswer, $carried->request);
                    }
                    $this->activityPollStartedAt = $carried->startedAt;

                    return $this->client->carriedActivityPollResponse($currentAnswer, $carried->request);
                }

                return $this->observePoll($taskKind, fn (): array => $poll($requestId, $timeoutSeconds), $carried?->startedAt);
            } catch (WorkflowClaimRevoked $exception) {
                $claim = null;
                if ($taskKind === 'activity') {
                    $this->stopActivityLease();
                    $claim = $this->claimingActivityTask;
                    $this->claimingActivityTask = null;
                }
                if ($taskKind === 'query') {
                    $this->queryTaskAuthority = null;
                }
                $cause = $exception->getPrevious();
                $this->diagnostic('worker.claim_aborted', ['task_kind' => $taskKind, 'task_id' => $exception->taskId,
                    'workflow_task_attempt' => $exception->taskAttempt, 'reason' => $exception->reason,
                    'cause_reason' => $cause instanceof ServerException ? $cause->reason : null,
                    'cause_type' => $cause === null ? null : $cause::class,
                    'message' => $exception->getMessage()], 'warning');
                if ($claim !== null) {
                    // Its callback never started, so it is stopped. The Server
                    // still holds the claim; never let its lease run out silently.
                    $this->releaseAbandonedActivityClaim($claim, $exception->reason, $this->claimingActivityDeadline);
                }

                return ['task' => null, 'poll_status' => 'empty'];
            } catch (ServerException $exception) {
                if ($taskKind === 'activity') {
                    $this->stopActivityLease();
                }
                $policy = $this->pollFailurePolicy($taskKind, $requestId, $exception);
                if (!$policy['retry']) {
                    if ($this->failUnreadableClaim($taskKind, $exception)) {
                        return ['task' => null, 'poll_status' => 'empty'];
                    }
                    throw $exception;
                }
                if ($carried === null && !$policy['retain']) {
                    $requestId = 'php-'.$taskKind.'-poll-'.bin2hex(random_bytes(16));
                }

                ++$attempt;
                $this->waitForPollRetry($taskKind, $attempt, $exception);
                if ($this->isPollCapacityRefusal($exception)) {
                    // This explicit empty-task refusal acquired no lease. Give
                    // other task kinds a turn instead of retrying only this one.
                    return $this->shutdownRequested ? null : $exception->details;
                }
            } catch (Throwable $exception) {
                if ($taskKind === 'activity') {
                    $this->stopActivityLease();
                }
                throw $exception;
            }
        }

        return null;
    }

    /**
     * The poll leased a task, but a stored payload of it is missing or doesn't
     * match its reference. Fail that task; the poll itself worked.
     */
    private function failUnreadableClaim(string $pollKind, ServerException $error): bool
    {
        $task = $this->claimBeingRead;
        $this->claimBeingRead = null;
        if (!$this->managedRun || $task === null || !$error instanceof ExternalPayloadException || TaskFaults::stopsWorker($error)) {
            return false;
        }
        $kind = $pollKind === 'workflow' ? $this->polledWorkflowTaskKind($task) : $pollKind;
        $this->claimingActivityTask = null;
        $this->workflowPollGrant = null;
        $this->queryTaskAuthority = null;
        $previous = $this->currentTask;
        $this->currentTask = $task;
        try {
            if ($kind === 'activity' && ActivityDelivery::required($task)) {
                // Never admitted, so there is no attempt to fail. The reservation expires.
                throw $error;
            }
            $this->rejectPolledTask($kind, $task, $error);
        } catch (Throwable $fault) {
            $this->containTaskFault($kind, $task, $fault);
        } finally {
            $this->currentTask = $previous;
        }

        return true;
    }

    private function isPollCapacityRefusal(ServerException $error): bool
    {
        return $error->status === 429 && $error->reason === 'long_poll_capacity_exhausted'
            && ($error->details['poll_status'] ?? null) === 'long_poll_capacity_exhausted';
    }

    private function waitForPollRetry(string $kind, int $attempt, ServerException $error): void
    {
        // Typed refusals keep their protocol backoff; an untyped outage uses
        // the shared jittered schedule so Workers do not retry in step, and
        // waits at least the Server's bounded Retry-After.
        $delay = !PollResponse::isTransientFailure($error) && TransientFailure::is($error)
            ? TransientFailure::delay($attempt, TransientFailure::retryAfterSeconds($error, $this->now()))
            : $this->transientRetryDelay($attempt, $error->details['retry_after_seconds'] ?? null);
        ($this->transientPollRetryObserver)?->__invoke($kind, $attempt, $delay, $error);
        $this->diagnostic('worker.retrying', ['worker_id' => $this->workerId, 'operation' => "{$kind}_poll",
            'attempt' => $attempt, 'delay_seconds' => $delay, 'exception' => $error], 'warning');
        $this->observeOutage("{$kind}_poll", $error);
        $this->waitForTransientRetry($delay);
    }

    /** @return array{retry: bool, retain: bool} */
    private function pollFailurePolicy(string $kind, string $requestId, ServerException $error): array
    {
        if ($error instanceof \DurableWorkflow\Exception\TaskDeliveryUncertain) {
            return ['retry' => true, 'retain' => true];
        }
        if (\DurableWorkflow\Worker\TaskDelivery::isIssuanceUnavailable($error)) {
            // An offer request selects nothing; retry after backoff while the Server renews its window.
            return ['retry' => true, 'retain' => false];
        }

        $database = $this->isTransientDatabaseFailure($error, "poll_{$kind}_task", $requestId);
        $storage = $error->isStorageAdmissionFailure($requestId);
        $normalization = $kind === 'workflow' && PollResponse::isNormalizationPendingFailure($error, $requestId);
        $retry = match ($error->reason) {
            'backend_unavailable' => $database,
            'storage_pressure', 'storage_admission_unavailable' => $storage,
            'workflow_poll_normalization_pending' => $normalization,
            default => PollResponse::isTransientFailure($error) || TransientFailure::is($error),
        };

        return ['retry' => $retry, 'retain' => $database || $storage || $normalization
            || $error->isTransientConnectionFailure() || $error->isTransientUpstreamFailure()
            || PollResponse::isTransientPayloadFailure($error)
            // An untyped outage committed nothing; a typed refusal keeps its own identity rule.
            || (!PollResponse::isTransientFailure($error) && TransientFailure::is($error))];
    }

    /**
     * @template T
     * @param \Closure(): T $request
     * @param array{task_id: string, lease_owner: string, attempt: int}|null $workflowTaskLease
     * @param array{task_id: string, activity_attempt_id: string, lease_owner: string}|null $activityTaskLease
     * @param string|null $fencedTaskId A failure report or query answer repeated under its original task,
     *     attempt and lease through an outage (see settledByServer()).
     * @param (\Closure(): bool)|null $uncertainOutcome True when the failed request's outcome is unknown
     *     and the identical request must be resent (an activity workflow continuation v2, Server #1181).
     * @return T
     */
    private function retryStorageAdmission(
        string $operation,
        \Closure $request,
        ?array $workflowTaskLease = null,
        ?array $activityTaskLease = null,
        ?string $fencedTaskId = null,
        ?\Closure $uncertainOutcome = null,
    ): mixed
    {
        $attempt = 0;
        $uncertainActivityCompletion = false;
        $resentUncertain = false;
        $stopEnd = null;
        while (true) {
            $stopEnd ??= $this->stopReportEnd($operation);
            if (str_starts_with($operation, 'query_')) {
                $this->queryTaskAuthority?->confirm();
            }
            if ($operation !== 'workflow_fail') {
                $this->assertCancellationDeadline();
            }
            try {
                $this->client->limitWorkerRequests($stopEnd === null ? null : self::STOP_REQUEST_SECONDS);
                try {
                    $result = $request();
                } finally {
                    $this->client->limitWorkerRequests(null);
                }
                if (str_ends_with($operation, '_complete')) {
                    // A completion got through, so its payload policy was available.
                    $this->clearOutage('cluster_info');
                }

                return $result;
            } catch (ServerException $exception) {
                $workflowCompletionDeferred = $operation === 'workflow_complete' && $workflowTaskLease !== null
                    && ($exception->isWorkflowTaskCompletionDeferred(
                        $workflowTaskLease['task_id'], $workflowTaskLease['lease_owner'], $workflowTaskLease['attempt'],
                    ) || $exception->isWorkflowTaskCompletionPublicationDeferred(
                        $workflowTaskLease['task_id'], $workflowTaskLease['lease_owner'], $workflowTaskLease['attempt'],
                    ));
                $workflowBackendUnavailable = $workflowTaskLease !== null
                    && $exception->isWorkflowTaskBackendUnavailable(
                        $workflowTaskLease['task_id'],
                        $workflowTaskLease['lease_owner'],
                        $workflowTaskLease['attempt'],
                        $operation === 'workflow_complete' ? 'complete_workflow_task' : 'heartbeat_workflow_task',
                    );
                $activityBackendUnavailable = $operation === 'activity_complete'
                    && $activityTaskLease !== null
                    && $exception->isActivityTaskBackendUnavailable(
                        $activityTaskLease['task_id'],
                        $activityTaskLease['activity_attempt_id'],
                        $activityTaskLease['lease_owner'],
                    );
                $activityDiscoveryUnavailable = $operation === 'activity_complete'
                    && $activityTaskLease !== null
                    && $exception->isActivityCompletionPayloadDiscoveryUnavailable(
                        $activityTaskLease['task_id'],
                        $activityTaskLease['activity_attempt_id'],
                        $activityTaskLease['lease_owner'],
                    );
                // Only this Worker can complete this attempt as its lease owner,
                // so this exact refusal proves our completion was committed,
                // even on the first answer: cURL can resend a POST whose reply
                // was lost on a reused connection before the Worker sees it.
                if ($operation === 'activity_complete' && $activityTaskLease !== null
                    && $this->isCommittedActivityCompletion($exception, $activityTaskLease)) {
                    if (!$uncertainActivityCompletion) {
                        $this->diagnostic('worker.completion_already_committed', ['worker_id' => $this->workerId,
                            'task_id' => $activityTaskLease['task_id'],
                            'activity_attempt_id' => $activityTaskLease['activity_attempt_id']], 'info');
                    }

                    return null;
                }
                if ($fencedTaskId !== null && $resentUncertain && $this->settledByServer($exception, $fencedTaskId)) {
                    // An earlier copy met an outage and may have been
                    // recorded. The Server now fences this task: our report
                    // landed or the lease moved on. Either way it owns the
                    // outcome, and nothing is reported twice.
                    $this->diagnostic('worker.outcome_already_settled', ['worker_id' => $this->workerId,
                        'operation' => $operation, 'task_id' => $fencedTaskId, 'reason' => $exception->reason], 'info');

                    return null;
                }
                $backendUnavailable = $workflowBackendUnavailable || $activityBackendUnavailable;
                // These requests retain their original lease fence and computed
                // outcome. An uncertain reply retries the request, never the handler.
                // An untyped outage (#448), such as 503 storage_unavailable, is
                // just as uncertain: the Server may have committed the request.
                $untypedOutage = !$exception->isStorageAdmissionFailure() && !$backendUnavailable
                    && !$activityDiscoveryUnavailable
                    && !$exception->isTransientConnectionFailure() && !$exception->isTransientUpstreamFailure()
                    && (TransientFailure::is($exception, acknowledgement: true)
                        || ($uncertainOutcome !== null && $uncertainOutcome() === true));
                // Cluster info failed before this request was sent (see
                // RuntimePayloadUploads); repeating it is safe.
                $discoveryOutage = $untypedOutage && $exception->isPayloadDiscoveryUnavailable();
                // Each of these is repeated with its original task, attempt
                // and lease, so the Server's fence decides a copy it may have
                // committed: a heartbeat is idempotent, an activity completion
                // is answered by its committed receipt, and a workflow
                // completion, failure report or query answer is refused as no
                // longer leased.
                $claimedTaskTransportFailure = ($workflowTaskLease !== null
                        || ($operation === 'activity_complete' && $activityTaskLease !== null)
                        || $operation === 'activity_heartbeat' || $fencedTaskId !== null)
                    && ($exception->isTransientConnectionFailure() || $exception->isTransientUpstreamFailure()
                        || $untypedOutage);
                if ((!$exception->isStorageAdmissionFailure() && !$backendUnavailable && !$activityDiscoveryUnavailable
                    && !$workflowCompletionDeferred && !$claimedTaskTransportFailure)
                    || ($this->shutdownRequested && ($workflowCompletionDeferred || $this->shutdownForced
                        || ($stopEnd ??= $this->stopReportEnd($operation)) === null || $this->now() >= $stopEnd))) {
                    if ($workflowCompletionDeferred && $this->shutdownRequested) {
                        throw new WorkflowClaimDeferred('Shutdown stopped the fenced workflow completion retry.');
                    }
                    if ($operation === 'workflow_complete' && $this->gaveUpReportAtStop($exception)) {
                        $this->outcomeNotSent((string) ($this->currentTask['task_id'] ?? ''), $exception,
                            $this->workflowExecutedLocalActivity ? $this->lastLocalActivity : null);
                    }
                    throw $exception;
                }
                $uncertainActivityCompletion = $uncertainActivityCompletion || $activityBackendUnavailable
                    || ($operation === 'activity_complete' && $claimedTaskTransportFailure);
                $resentUncertain = $resentUncertain || $claimedTaskTransportFailure;
                if ($untypedOutage && $stopEnd === null && $attempt >= $this->untypedOutageAttemptLimit($operation)) {
                    // Retries stay inside the claim: with lease maintenance the
                    // publication fence ends them when the grant ends; without
                    // it, a bounded number of attempts does. The Server then
                    // settles the attempt (lease expiry and re-delivery).
                    $this->diagnostic('worker.outcome_retry_exhausted', ['worker_id' => $this->workerId,
                        'operation' => $operation, 'attempts' => $attempt + 1, 'exception' => $exception], 'error');
                    throw $exception;
                }

                ++$attempt;
                // An untyped outage uses the shared jittered schedule; typed
                // refusals keep their protocol backoff. The lease fence still
                // bounds every retry: once the claim's grant ends, publication
                // is refused and the Server settles the attempt.
                $delaySeconds = $untypedOutage
                    ? TransientFailure::delay($attempt, TransientFailure::retryAfterSeconds($exception, $this->now()))
                    : $this->transientRetryDelay($attempt, $exception->details['retry_after_seconds'] ?? null);
                if ($stopEnd !== null) {
                    $delaySeconds = min($delaySeconds, max(0.0, $stopEnd - $this->now()));
                }
                if ($this->transientPollRetryObserver !== null) {
                    ($this->transientPollRetryObserver)($operation, $attempt, $delaySeconds, $exception);
                }
                $this->diagnostic('worker.retrying', [
                    'worker_id' => $this->workerId,
                    'operation' => $discoveryOutage ? 'cluster_info' : $operation,
                    'attempt' => $attempt,
                    'delay_seconds' => $delaySeconds,
                    'exception' => $exception,
                ], 'warning');
                if ($discoveryOutage) {
                    $this->observeOutage('cluster_info', $exception, 'cluster_info');
                }
                if ($stopEnd !== null) {
                    $this->waitWhileStopping($delaySeconds);
                } else {
                    $this->waitForTransientRetry($delaySeconds);
                }
                if ($this->shutdownRequested) {
                    if ($workflowCompletionDeferred) {
                        throw new WorkflowClaimDeferred('Shutdown stopped the fenced workflow completion retry.');
                    }
                    if (!$this->shutdownForced && ($stopEnd ??= $this->stopReportEnd($operation)) !== null) {
                        continue;
                    }
                    // Leave the task unacknowledged; shutdown is not completion.
                    throw $exception;
                }
            }
        }
    }

    /**
     * Until when a worker that was asked to stop repeats the report of finished work: until its time limit
     * ends, and for at least 5 seconds (durable-workflow/.github#933). Null: it isn't stopping, or not for that.
     */
    private function stopReportEnd(string $operation): ?float
    {
        if (!$this->managedRun || !$this->shutdownByRequest || $this->shutdownForced || $this->shutdownRequestedAt === null
            || !in_array($operation, ['activity_complete', 'activity_fail', 'workflow_complete'], true)) {
            return null;
        }

        return $this->now() + ($this->shutdownTimeoutSeconds === null ? self::STOP_REPORT_SECONDS
            : max(self::MIN_STOP_REPORT_SECONDS, $this->shutdownTimeoutSeconds - (hrtime(true) / 1e9 - $this->shutdownRequestedAt)));
    }

    /** waitForTransientRetry() ends at a stop. This wait ends early only at a second signal. */
    private function waitWhileStopping(float $seconds): void
    {
        $until = $this->now() + $seconds;
        while (!$this->shutdownForced && ($left = $until - $this->now()) > 0) {
            ($this->sleeper)((int) max(1, ceil(min(self::TRANSIENT_RETRY_SLEEP_SLICE_SECONDS, $left) * 1_000_000)));
        }
    }

    /** The Server didn't take the outcome of finished work. It isn't a failure of that work, so none is reported. */
    private function outcomeNotSent(string $taskId, Throwable $error, ?string $localActivity = null): void
    {
        $task = $this->currentTask;
        $type = $localActivity ?? $task['activity_type'] ?? null;
        $attempt = $localActivity === null && $type !== null ? (int) ($task['attempt_number'] ?? 1) : 1;
        $attemptId = $task['activity_attempt_id'] ?? $task['attempt_id'] ?? null;
        $this->diagnostic('worker.outcome_unpublished', ['task_id' => $taskId, 'task_kind' => $type === null || $localActivity !== null ? 'workflow' : 'activity',
            ...($attemptId === null ? [] : ['activity_attempt_id' => $attemptId]),
            ...($type === null ? [] : ['activity_type' => $type, 'attempt_number' => $attempt]),
            'workflow_id' => $task['workflow_id'] ?? null, 'run_id' => $task['run_id'] ?? null, 'exception' => $error], 'error');
        if ($this->shutdownByRequest && $type !== null) {
            $this->unsentAtStop ??= new ActivityResultNotSent((string) $type, (string) ($task['workflow_id'] ?? ''),
                (string) ($task['run_id'] ?? ''), $attempt, $localActivity !== null, $error);
        }
    }

    /** A stopping worker reached the end of its time to report finished work, and the Server still didn't answer. */
    private function gaveUpReportAtStop(Throwable $error): bool
    {
        return $this->managedRun && $this->shutdownByRequest && (TransientFailure::is($error, acknowledgement: true)
            || ($error instanceof ServerException && $error->isStorageAdmissionFailure()));
    }

    /**
     * Repeat a read-only request (cluster info) through an outage, using the
     * shared jittered schedule and reporting a lasting outage, until it
     * succeeds, fails otherwise, or shutdown.
     *
     * @template T
     * @param \Closure(): T $call
     * @return T
     */
    private function retryUntypedOutage(string $operation, \Closure $call): mixed
    {
        $attempt = 0;
        while (true) {
            try {
                $result = $call();
                $this->clearOutage('cluster_info');

                return $result;
            } catch (ServerException|TransportException $exception) {
                if ($this->managedRun && !$this->shutdownRequested && $this->refusedTokens->refusal($exception) !== null) {
                    $this->waitForTransientRetry($this->goOnAfterRefusedToken($exception));
                    continue;
                }
                if (!TransientFailure::isReadOutage($exception) || $this->shutdownRequested) {
                    throw $exception;
                }
                $delay = TransientFailure::delay(++$attempt, TransientFailure::retryAfterSeconds($exception, $this->now()));
                $this->diagnostic('worker.retrying', ['worker_id' => $this->workerId, 'operation' => $operation,
                    'attempt' => $attempt, 'delay_seconds' => $delay, 'exception' => $exception], 'warning');
                $this->observeOutage($operation, $exception, 'cluster_info');
                $this->waitForTransientRetry($delay);
                if ($this->shutdownRequested) {
                    throw $exception;
                }
            }
        }
    }

    /** Retries of one outcome through an untyped outage before the Server's lease handling takes over. */
    private function untypedOutageAttemptLimit(string $operation): int
    {
        // A maintained activity lease fences publication at the grant's end.
        return str_starts_with($operation, 'activity_') && $this->activityLeaseProcess !== null
            ? PHP_INT_MAX : self::UNTYPED_OUTAGE_MAX_ATTEMPTS;
    }

    /**
     * A 409 that fences this very task, answered to a repeated report. It
     * never matches a stale registration, which run() recovers from itself.
     */
    private function settledByServer(ServerException $exception, string $taskId): bool
    {
        $details = $exception->details;
        if ($exception->status !== 409 || $taskId === '' || $details === null || array_is_list($details)
            || in_array($exception->reason, PollResponse::TERMINAL_REASONS, true)) {
            return false;
        }
        foreach (['task_id', 'query_task_id', 'update_validation_task_id'] as $field) {
            if (($details[$field] ?? null) === $taskId) {
                return true;
            }
        }

        return false;
    }

    /** @param array{task_id: string, activity_attempt_id: string, lease_owner: string} $lease */
    private function isCommittedActivityCompletion(ServerException $exception, array $lease): bool
    {
        $details = $exception->details;

        return $exception->status === 409
            && $exception->reason === 'stale_attempt'
            && $details !== null && !array_is_list($details)
            && ($details['reason'] ?? null) === 'stale_attempt'
            && ($details['recorded'] ?? null) === false
            && ($details['task_id'] ?? null) === $lease['task_id']
            && ($details['activity_attempt_id'] ?? null) === $lease['activity_attempt_id']
            && ($details['lease_owner'] ?? null) === $lease['lease_owner']
            && ($details['activity_status'] ?? null) === 'completed'
            && ($details['attempt_status'] ?? null) === 'completed'
            && ($details['task_status'] ?? null) === 'completed';
    }

    private function isTransientDatabaseFailure(
        ServerException $exception,
        string $operation,
        ?string $pollRequestId = null,
    ): bool {
        $response = $exception->details;
        if ($exception->status !== 503 || $exception->reason !== 'backend_unavailable'
            || $response === null || array_is_list($response)
            || ($response['reason'] ?? null) !== 'backend_unavailable'
            || ($response['operation'] ?? null) !== $operation
            || ($response['worker_id'] ?? null) !== $this->workerId
            || ($response['outcome'] ?? null) !== 'unknown'
            || ($response['retryable'] ?? null) !== true
            || !is_int($response['retry_after_seconds'] ?? null)
            || $response['retry_after_seconds'] <= 0) {
            return false;
        }
        if ($operation !== 'heartbeat_worker' && ($response['task_queue'] ?? null) !== $this->taskQueue) {
            return false;
        }

        // Database loss can follow a committed claim. Keep the same identity
        // so the Server can return its existing lease instead of claiming again.
        return $pollRequestId === null || (
            array_key_exists('task', $response) && $response['task'] === null
            && ($response['poll_status'] ?? null) === 'backend_unavailable'
            && ($response['poll_request_id'] ?? null) === $pollRequestId
            && ($response['retry_same_poll_request_id'] ?? null) === true
        );
    }

    private function transientRetryDelay(int $attempt, mixed $retryAfterSeconds): float
    {
        $exponent = min(max(0, $attempt - 1), 6);
        $delaySeconds = self::INITIAL_TRANSIENT_RETRY_DELAY_SECONDS * (2 ** $exponent);
        if (is_int($retryAfterSeconds)) {
            $delaySeconds = max($delaySeconds, (float) $retryAfterSeconds);
        }

        return min(self::MAX_TRANSIENT_RETRY_DELAY_SECONDS, $delaySeconds);
    }

    /** @param \Closure(): array<string, mixed> $operation
     * @return array<string, mixed>
     */
    private function observePoll(string $taskKind, \Closure $operation, ?float $originalStartedAt = null): array
    {
        if ($taskKind === 'activity') {
            $this->activityPollStartedAt = $originalStartedAt ?? hrtime(true) / 1e9;
        }
        if ($taskKind === 'workflow') {
            $this->workflowPollGrant = null;
            $this->workflowPollStartedAt = $originalStartedAt ?? hrtime(true) / 1e9;
        }
        if (!$this->metricsObserver->enabled()) {
            return $operation();
        }
        $started = hrtime(true);
        $outcome = 'error';
        try {
            $response = $operation();
            if (is_array($response['task'] ?? null)) {
                $outcome = 'task';
            } elseif (PollResponse::isTerminal($response)) {
                $outcome = 'stopped';
            } else {
                $outcome = 'empty';
            }

            return $response;
        } catch (ServerException $error) {
            if ($error->status === 429
                || ($error->status === 503 && $error->reason === 'backend_lock_pressure' && PollResponse::isTransientFailure($error))) {
                $outcome = 'backpressure';
            }
            throw $error;
        } finally {
            $this->metricsObserver->observe('worker_poll', (hrtime(true) - $started) / 1e9,
                ['task_kind' => $taskKind, 'task_queue' => $this->taskQueue, 'outcome' => $outcome]);
        }
    }

    private function waitForTransientRetry(float $delaySeconds): void
    {
        $deadline = $this->now() + $delaySeconds;
        while (!$this->shutdownRequested) {
            $this->assertCancellationDeadline();
            $this->queryTaskAuthority?->remaining();
            $this->heartbeatIfDue($this->queryRequestBudget($this->queryTaskAuthority));
            $remainingSeconds = $deadline - $this->now();
            if ($remainingSeconds <= 0) {
                return;
            }

            $sleepSeconds = min(self::TRANSIENT_RETRY_SLEEP_SLICE_SECONDS, $remainingSeconds);
            $sleepSeconds = min($sleepSeconds, $this->queryTaskAuthority?->remaining() ?? INF);
            if ($this->registered) {
                $untilHeartbeatSeconds = max(
                    $this->lastHeartbeatAt + $this->heartbeatIntervalSeconds,
                    $this->heartbeatRetryAt,
                ) - $this->now();
                if ($untilHeartbeatSeconds > 0) {
                    $sleepSeconds = min($sleepSeconds, $untilHeartbeatSeconds);
                }
            }

            ($this->sleeper)((int) max(1, ceil($sleepSeconds * 1_000_000)));
        }
    }

    /**
     * Read a claimed task's history again when the connection was lost. Dropping the claim would leave the
     * run waiting for the end of the lease.
     *
     * @template T
     * @param \Closure(): T $read
     * @return T
     */
    private function readAgainAfterOutage(string $taskId, \Closure $read): mixed
    {
        $until = $this->now() + self::HISTORY_RETRY_SECONDS;
        for ($attempt = 1; ; ++$attempt) {
            try {
                return $read();
            } catch (Throwable $error) {
                $delay = TransientFailure::delay($attempt);
                if (!$this->managedRun || $this->shutdownRequested || $attempt === self::TASK_REQUEST_TRIES
                    || !TransientFailure::is($error) || $this->now() + $delay >= $until) {
                    throw $error;
                }
                $this->diagnostic('worker.history_read_retrying', ['worker_id' => $this->workerId, 'task_id' => $taskId,
                    'attempt' => $attempt, 'delay_seconds' => $delay, 'exception' => $error], 'info');
                $this->waitForTransientRetry($delay);
            }
        }
    }

    /** @param array<string, mixed> $response */
    private function stopForTerminalPoll(array $response): bool
    {
        if (!PollResponse::isTerminal($response)) {
            return false;
        }
        if ($this->staleRegistrationPoll($response)) {
            // Leases carried by an earlier completion belong to the fenced incarnation; never drain them.
            $this->staleRegistrationObserved = true;
            $this->carriedWorkflowPoll = null;
            $this->carriedActivityPoll = null;
            $this->continuationActivityPoll = null;
            $this->completionPipeline?->requestStop();
            $this->shutdownRequested = true;

            return true;
        }

        $this->completionPipeline?->requestStop();
        $prefetched = $this->completionPipeline?->prefetched;
        if ($prefetched !== null) {
            // A terminal runtime observation overrides the earlier fast-grant shortcut.
            $this->completionPipeline->prefetched = new WorkflowPrefetch($prefetched->response, null, $prefetched->startedAt);
        }
        $this->shutdownRequested = true;
        $this->registered = false;
        $this->diagnostic('worker.stopped_by_server', [
            'worker_id' => $this->workerId,
            'poll_status' => $response['poll_status'] ?? null,
            'reason' => $response['reason'] ?? null,
        ], 'warning');

        return true;
    }

    /**
     * @param array<string, mixed> $response
     * @return array<string, mixed>|null
     */
    private function taskFromPoll(array $response): ?array
    {
        $task = $response['task'] ?? null;
        if (!is_array($task)) {
            return null;
        }

        /** @var array<string, mixed> $task */
        return $task;
    }

    /** @param array<string, mixed> $task */
    private function executePolledTask(string $taskKind, array $task): void
    {
        $previous = $this->currentTask;
        $this->currentTask = $task;
        try {
            $this->observePolledTask($taskKind, $task);
            $this->taskFaults->settled(self::faultKey($task));
        } catch (Throwable $fault) {
            $this->containTaskFault($taskKind, $task, $fault);
        } finally {
            $this->currentTask = $previous;
        }
    }

    /**
     * A claimed task that could be neither finished nor failed is left to its
     * lease, and the Server hands it out again. Only run() contains it; tick()
     * returns every error to its caller.
     *
     * @param array<string, mixed> $task
     */
    private function containTaskFault(string $taskKind, array $task, Throwable $fault): void
    {
        if (!$this->managedRun || TaskFaults::stopsWorker($fault) || self::conditionClockRefusal($fault) !== null) {
            throw $fault;
        }
        $context = $this->taskContext($taskKind, $task) + [
            'status' => $fault instanceof ServerException ? $fault->status : null,
            'reason' => $fault instanceof ServerException ? $fault->reason : null,
            'exception' => $fault,
        ];
        if (TransientFailure::is($fault)) {
            // The outage's own warning names no run.
            $this->diagnostic('worker.task_unfinished', $context, 'warning');
            throw $fault;
        }
        $attempt = $this->taskFaults->unsettled(self::faultKey($task));
        $delay = TransientFailure::delay($attempt);
        $this->diagnostic('worker.task_abandoned', $context + ['attempt' => $attempt, 'delay_seconds' => $delay,
            'message' => 'The task could not be settled. Its claim will expire, and the Worker keeps running.'], 'error');
        // The Server may offer the same task again at once.
        $this->waitForTransientRetry($delay);
    }

    /** @param array<string, mixed> $task */
    private static function faultKey(array $task): string
    {
        $key = $task['run_id'] ?? $task['task_id'] ?? '';

        return is_scalar($key) ? (string) $key : '';
    }

    /**
     * @param array<string, mixed> $task
     * @return array<string, mixed>
     */
    private function taskContext(string $taskKind, array $task): array
    {
        $context = ['worker_id' => $this->workerId, 'task_queue' => $this->taskQueue, 'task_kind' => $taskKind,
            'task_id' => $task['task_id'] ?? $task['query_task_id'] ?? $task['update_validation_task_id'] ?? null,
            'workflow_id' => $task['workflow_id'] ?? null, 'run_id' => $task['run_id'] ?? null];
        foreach (['workflow_type', 'activity_type', 'activity_attempt_id', 'workflow_task_attempt', 'query_name', 'update_name'] as $field) {
            if (isset($task[$field])) {
                $context[$field] = $task[$field];
            }
        }

        return $context;
    }

    /** @param array<string, mixed> $task */
    private function observePolledTask(string $taskKind, array $task): void
    {
        $this->observeTaskReadyAge($taskKind, $task);
        if (!$this->metricsObserver->enabled()) {
            $this->dispatchPolledTask($taskKind, $task);

            return;
        }
        $previous = $this->taskObservation;
        $observation = new WorkerTaskObservation($this->metricsObserver, $taskKind, $this->taskQueue);
        $this->taskObservation = $observation;
        try {
            $this->dispatchPolledTask($taskKind, $task);
        } catch (Throwable $error) {
            $observation->outcome('error');
            throw $error;
        } finally {
            $observation->finish();
            $this->taskObservation = $previous;
        }
    }

    /** @param array<string, mixed> $task */
    private function observeTaskReadyAge(string $taskKind, array $task): void
    {
        if (!$this->metricsObserver->enabled() || !in_array($taskKind, ['workflow', 'activity'], true)
            || !$this->client->claimedTaskReadyAgeAvailable() || !array_key_exists('ready_age_ms', $task)) {
            return;
        }
        $milliseconds = $task['ready_age_ms'];
        if (!is_int($milliseconds) || $milliseconds < 0 || $milliseconds > 9007199254740991) {
            try {
                $this->diagnostic('worker.metrics_invalid_ready_age', ['task_kind' => $taskKind], 'warning');
            } catch (Throwable) {
                // A diagnostic failure cannot change the claimed task's result.
            }
            return;
        }
        $this->metricsObserver->observeHistogram('worker_task_dispatch', $milliseconds / 1000,
            ['task_kind' => $taskKind, 'task_queue' => $this->taskQueue]);
    }

    /** @param array<string, mixed> $task */
    private function dispatchPolledTask(string $taskKind, array $task): void
    {
        if ($taskKind === 'activity') {
            ++$this->activityTasksInFlight;
        } elseif ($taskKind === 'workflow') {
            ++$this->workflowTasksInFlight;
        }
        try {
            if ($this->telemetry === null || $this->client->observabilityContextAvailable()) {
                $this->executeTask($taskKind, $task);

                return;
            }
            $this->telemetry->task($taskKind, $task, $this->client->namespace, $this->taskQueue,
                fn () => $this->executeTask($taskKind, $task));
        } finally {
            if ($taskKind === 'activity') {
                --$this->activityTasksInFlight;
                $this->stopActivityLease();
                if ($this->abandonedActivityClaim !== null) {
                    [$claim, $reason, $deadline] = $this->abandonedActivityClaim;
                    $this->abandonedActivityClaim = null;
                    $this->releaseAbandonedActivityClaim($claim, $reason, $deadline);
                }
                if ($this->endedActivity !== null && $this->endedActivityRefused
                    && Version::supportsCooperativeCancellation($this->client->workerProtocolVersion)) {
                    // sdk-php#804: with wait_cancellation_completed, the workflow gets its cancellation only
                    // after the Server knows that the activity's code stopped. It takes an acknowledgement from
                    // a cooperative Worker only, and the attempt's own late outcome from any other.
                    if ($this->enableCooperativeCancellation) {
                        $this->acknowledgeStoppedRemoteActivity(...$this->endedActivity, onlyIfCancelled: true);
                    } elseif (!$this->endedActivityReported) {
                        $this->reportStoppedActivity(...$this->endedActivity);
                    }
                }
                $this->endedActivity = null;
            } elseif ($taskKind === 'workflow') {
                --$this->workflowTasksInFlight;
            }
            ++$this->finishedTasks;
            // Within the tick, so that a task that the last completion already brought along is finished too.
            $this->stopAtRunLimit();
        }
    }

    /** Ends run() as a signal does once it has reached one of its limits. */
    private function stopAtRunLimit(): void
    {
        if (!$this->managedRun || $this->shutdownRequested || $this->drainingCarriedLease) {
            return;
        }
        $reached = [
            'tasks' => $this->finishedTasks,
            'seconds' => (int) floor(hrtime(true) / 1e9 - $this->runStartedAt),
            'memory_megabytes' => (int) ceil(memory_get_usage(true) / 1048576),
        ];
        foreach ($this->runLimits as $limit => $value) {
            if ($value !== null && $reached[$limit] >= $value) {
                $this->diagnostic('worker.limit_reached', ['worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
                    'limit' => $limit, 'value' => $value] + $reached);
                $this->requestShutdown();

                return;
            }
        }
    }

    /** @param array<string, mixed> $task */
    private function executeTask(string $taskKind, array $task): void
    {
        try {
            $this->assertSupportedTaskPayloadCodec($task);
        } catch (CodecException $exception) {
            $this->rejectPolledTask($taskKind, $task, $exception);

            return;
        }

        try {
            match ($taskKind) {
                'workflow' => $this->executeWorkflowTask($task),
                'activity' => $this->executeActivityTask($task),
                'query' => $this->executeQueryTask($task),
                'update_validation' => $this->executeUpdateValidationTask($task),
                default => throw new \LogicException("Unsupported polled task kind {$taskKind}."),
            };
        } catch (ServerException $exception) {
            if ($taskKind === 'activity' && ($this->discardUnknownActivity($task, $exception) || $this->discardClosedActivityAttempt($task, $exception))) {
                return;
            }
            if ($taskKind !== 'workflow' || !$this->isTimedOutWorkflowCompletion($task, $exception)) {
                throw $exception;
            }
            $this->taskObservation?->outcome('expired');
        }
    }

    /**
     * The Server has no such activity anymore, for example because it started with an empty database while the
     * activity ran. Nothing can be reported, released or tried again.
     *
     * @param array<string, mixed> $task
     */
    private function discardUnknownActivity(array $task, Throwable $exception): bool
    {
        $unknown = false;
        for ($error = $exception; $error !== null && !$unknown; $error = $error->getPrevious()) {
            // An activity's own code can fail with such an answer about another task.
            $unknown = ($error instanceof WorkflowClaimRevoked && $error->reason === ActivityLeaseMaintainer::UNKNOWN_ACTIVITY)
                || ($error instanceof ServerException && ActivityLeaseMaintainer::unknownActivity($error)
                    && ($exception instanceof WorkflowClaimAborted || ($error->details['task_id'] ?? null) === ($task['task_id'] ?? '')));
        }
        if (!$unknown) {
            return false;
        }
        $this->endedActivity = null;
        $this->diagnostic('worker.activity_unknown', [...$this->taskContext('activity', $task), 'reason' => ActivityLeaseMaintainer::UNKNOWN_ACTIVITY,
            'message' => 'The Server no longer knows this activity, for example because it started with an empty database. Its result isn\'t recorded.'], 'warning');

        return true;
    }

    /** @param array<string, mixed> $task */
    private function discardClosedActivityAttempt(array $task, ServerException $exception): bool
    {
        $taskId = (string) ($task['task_id'] ?? '');
        $attemptId = (string) ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? '');
        $owner = (string) ($task['lease_owner'] ?? $this->workerId);
        $details = $exception->details;
        if ($taskId === '' || $attemptId === '' || $owner === ''
            || $exception->status !== 409 || $exception->reason !== 'stale_attempt'
            || $details === null || array_is_list($details)
            || ($details['reason'] ?? null) !== 'stale_attempt'
            || ($details['recorded'] ?? null) !== false
            || ($details['task_id'] ?? null) !== $taskId
            || ($details['activity_attempt_id'] ?? null) !== $attemptId
            || (array_key_exists('lease_owner', $details) && $details['lease_owner'] !== $owner)) {
            return false;
        }

        // Server failure acknowledgements prove the refusal with the submitted
        // task/attempt IDs. Completion replies also include the original owner
        // and closed state, which must agree before discarding that result.
        $failureRefusal = ($details['outcome'] ?? null) === 'failed'
            && !array_key_exists('attempt_status', $details)
            && !array_key_exists('activity_status', $details)
            && !array_key_exists('task_status', $details);
        $closedCompletion = ($details['outcome'] ?? null) === 'completed'
            && ($details['lease_owner'] ?? null) === $owner
            && in_array($details['attempt_status'] ?? null, ['failed', 'expired', 'cancelled'], true)
            && in_array($details['activity_status'] ?? null, ['pending', 'running', 'failed', 'cancelled'], true)
            && in_array($details['task_status'] ?? null, ['completed', 'cancelled', 'failed'], true);
        if ((!$failureRefusal && !$closedCompletion)
            || (array_key_exists('can_continue', $details) && $details['can_continue'] !== false)
            || (array_key_exists('heartbeat_recorded', $details) && $details['heartbeat_recorded'] !== false)) {
            return false;
        }

        $this->diagnostic('worker.claim_aborted', [
            'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
            'task_kind' => 'activity', 'reason' => 'stale_attempt',
            'message' => 'Discarded a late activity outcome after the Server fenced its original attempt.',
        ], 'warning');
        $this->endedActivityRefused = $this->endedActivityReported = true;

        return true;
    }

    /** @param array<string, mixed> $task */
    private function rejectPolledTask(string $taskKind, array $task, CodecException|ExternalPayloadException $exception): void
    {
        $taskId = (string) ($task[$taskKind === 'query' ? 'query_task_id' : 'task_id'] ?? '');
        $leaseOwner = (string) ($task['lease_owner'] ?? $this->workerId);
        $protected = $this->client->payloadProtection() !== null;
        $this->acknowledgeTaskFailure(
            $taskKind,
            $taskId,
            $exception,
            match ($taskKind) {
                'workflow' => function (Throwable $failure) use ($taskId, $leaseOwner, $task, $protected): void {
                    $this->client->failWorkflowTask(
                        $taskId,
                        $leaseOwner,
                        (int) ($task['workflow_task_attempt'] ?? 1),
                        $this->workflowTaskFailureMessage($failure),
                        $failure::class,
                        self::workflowTaskFailureReason($failure),
                        stackTrace: $protected ? null : $failure->getTraceAsString(),
                    );
                },
                'activity' => function (Throwable $failure) use ($taskId, $leaseOwner, $task, $protected): void {
                    $this->client->failActivityTask(
                        $taskId,
                        (string) ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? ''),
                        $leaseOwner,
                        $protected ? self::PROTECTED_ACTIVITY_FAILURE : $failure->getMessage(),
                        $failure::class,
                        // A codec stays unsupported. A stored payload can be restored.
                        nonRetryable: !$failure instanceof ExternalPayloadException,
                        stackTrace: $protected ? null : $failure->getTraceAsString(),
                    );
                },
                'query' => function (Throwable $failure) use ($taskId, $leaseOwner, $task, $protected): void {
                    $this->client->failQueryTask(
                        $taskId,
                        $leaseOwner,
                        (int) ($task['query_task_attempt'] ?? 1),
                        $protected ? 'Protected query failed.' : $failure->getMessage(),
                    );
                },
                'update_validation' => function (Throwable $failure) use ($leaseOwner, $task, $protected): void {
                    $this->client->rejectUpdateValidationTask(
                        (string) ($task['update_validation_task_id'] ?? ''),
                        $leaseOwner,
                        (int) ($task['update_validation_attempt'] ?? 1),
                        $protected ? 'Protected update validation failed.' : $failure->getMessage(),
                        'update_validation_worker_failed',
                        $failure::class,
                    );
                },
                default => throw new \LogicException("Unsupported polled task kind {$taskKind}."),
            },
        );
    }

    /** @param array<string, mixed> $task */
    private function executeWorkflowTask(array $task): void
    {
        // Lines a replay left behind (a failed task, a declined speculation) are never written by another task.
        $this->replayer->takeWorkflowLogs();
        $traceScope = null;
        $previousLocalActivity = $this->workflowExecutedLocalActivity;
        $this->workflowExecutedLocalActivity = false;
        $this->claimCancellation = null;
        $this->claimDeliveredCancellationId = null;
        $taskId = (string) ($task['task_id'] ?? '');
        $attempt = (int) ($task['workflow_task_attempt'] ?? 1);
        $leaseOwner = (string) ($task['lease_owner'] ?? $this->workerId);
        $messageStreamCursors = [];
        $messageStreamWaits = [];
        $selectionChildAwait = null;
        $conditionClockConfirmation = null;
        try {
            if (array_key_exists('cancellation_request', $task) && $task['cancellation_request'] !== null) {
                $this->observeClaimCancellation($task['cancellation_request']);
            }
            $history = $this->completeHistory($task, $leaseOwner, $attempt);
            $task = $this->taskWithTrackedWorkflowHistory($task);
            if (!$this->confirmWorkflowPollGrant($task, $taskId, $leaseOwner, $attempt)) {
                return;
            }
            if ($this->trackedWorkflowHistory !== null
                && $this->releaseUnsupportedTrackedPatch('workflow', $taskId, $leaseOwner, $attempt, $history)) {
                return;
            }
            if ($this->releaseUnsupportedBehaviorFlag($task, $taskId, $leaseOwner, $attempt, $history)) {
                return;
            }
            if ($this->client->observabilityContextAvailable()) {
                $traceScope = $this->telemetry?->enterTask('workflow', $task, $this->client->namespace, $this->taskQueue);
            }
            $workflowType = (string) ($task['workflow_type'] ?? '');
            $updateId = isset($task['workflow_update_id']) ? (string) $task['workflow_update_id'] : null;
            $commands = $this->interceptors->workflowTask(
                fn (): WorkflowTaskInterceptorContext => WorkflowTaskInterceptorContext::forTask(
                    $this->workerId, $this->taskQueue, $this->client->namespace, $task, $history,
                    $this->client->observabilityContextAvailable()),
                function () use ($task, $history, $workflowType, $updateId, &$messageStreamCursors, &$messageStreamWaits, &$selectionChildAwait, &$conditionClockConfirmation): array {
                    if ($updateId !== null && $updateId !== '') {
                        $commands = $this->executeUpdate($workflowType, $updateId, $history, $task);
                    } else {
                        $handler = $this->workflows[$workflowType] ?? null;
                        if ($handler === null) {
                            throw new \RuntimeException("No workflow handler is registered for {$workflowType}.");
                        }
                        $input = $this->decodeArguments($task['arguments'] ?? $task['input'] ?? null, 'workflow_input');
                        // Keep pre-entry refusal outside the application-error boundary.
                        // A valid-bound body throwing the same exception is still a body failure.
                        WorkflowEntryArguments::validate($handler, $input, $workflowType);
                        try {
                            $replay = $this->replayWorkflowClaim(
                                $handler,
                                $history,
                                $input,
                                $task,
                            );
                            $commands = $replay->commands;
                            $messageStreamCursors = $replay->messageStreamCursors;
                            $messageStreamWaits = $replay->messageStreamWaits;
                            $selectionChildAwait = $this->selectionChildAwaitAdvertised ? $replay->selectionChildAwait : null;
                            $conditionClockConfirmation = $replay->conditionWaitResolutionClockWaitId;
                            if ($replay->terminalFailure instanceof ServerException
                                && $replay->terminalFailure->isStorageAdmissionFailure()) {
                                throw $replay->terminalFailure;
                            }
                            if ($replay->terminalFailure instanceof Throwable) {
                                $this->workflowEndedWithError($workflowType, $replay->terminalFailure);
                                $commands[] = $this->workflowFailureCommand(
                                    $replay->terminalFailure,
                                    $replay->failedActivitySequence,
                                    $replay->failedActivityExecutionId,
                                    is_string($task['run_id'] ?? null) ? $task['run_id'] : null,
                                );
                            } else {
                                $this->diagnoseWorkflowWait($task, $commands);
                            }
                        } catch (ActivityResultTypeMismatch|HistoryPayloadTypeMismatch|NonDeterministicWorkflow|StepNeverStarted|WorkflowClaimAborted|UnsupportedSdkBehaviorFlag $exception) {
                            throw $exception;
                        } catch (Throwable $exception) {
                            if ($exception instanceof ServerException && $exception->isStorageAdmissionFailure()) {
                                throw $exception;
                            }
                            $this->workflowEndedWithError($workflowType, $exception);
                            $commands = [$this->workflowFailureCommand($exception,
                                runId: is_string($task['run_id'] ?? null) ? $task['run_id'] : null)];
                        }
                    }

                    return $commands;
                },
            );
            // The final replay's new-code log lines, written once this task is submitted (#227).
            $workflowLogs = $this->replayer->takeWorkflowLogs();
            $this->completionPipeline?->join();
            $this->assertPipelineAuthority();
            if ($commands === [] && $conditionClockConfirmation === null && array_key_exists(ConditionInputOrder::PENDING_INPUT, $task)) {
                $this->client->failWorkflowTask($taskId, $leaseOwner, $attempt,
                    'Workflow task waiting for scheduled history.', 'WorkflowTaskWaitingForHistory');

                return;
            }
            $commands = $this->client->sealWorkflowCommands($commands);
            $this->assertWorkflowMemoUpdatesAvailable($commands);
            $this->assertServiceOperationsAvailable($commands);
            $this->assertChildStartTurnAvailable($commands);
            $this->assertChildWorkflowIdsAvailable($commands);
            $this->assertSignalExternalWorkflowAvailable($commands);
            $this->assertCancellationScopeCommandsAvailable($commands);
            $this->assertCancellationPoliciesAvailable($commands);
            $stickyClaim = $this->stickyCacheClaim($task);
            // Server #1181: seed the cache for a v2 continuation of the activity this completion schedules.
            $continuationTail = $this->activityContinuationV2Selected() && isset($stickyClaim['history_last_sequence']);
            if ($continuationTail && ($updateId === null || $updateId === '')) {
                $this->stickyCache->rememberContext((string) $task['workflow_id'], (string) $task['run_id'],
                    $this->effectiveBuildId(), ['workflow_type' => $workflowType,
                        'arguments' => $task['arguments'] ?? $task['input'] ?? null]);
            }
            $this->prepareCompletionPipeline($task, $commands);
            $this->assertPipelineAuthority();
            $promotedContinuation = false;
            foreach ($commands as $command) {
                if (($command['type'] ?? null) === 'continue_as_new'
                    && ($command['target_build'] ?? null) === ContinueAsNewTargetBuild::Promoted->value) {
                    $promotedContinuation = true;
                    break;
                }
            }
            $canCarryPoll = $commands !== [] && !$promotedContinuation;
            $carried = $this->reserveActivityPoll($leaseOwner, $canCarryPoll);
            $workflowCarried = $canCarryPoll ? $this->reserveWorkflowPoll($leaseOwner, workflowCompletion: true) : null;
            $this->notifyDeliveredWorkflowHistory('completion', $taskId, $attempt, $commands);
            $complete = fn (array $commands, array $messageStreamCursors, array $messageStreamWaits, ?array $selectionChildAwait = null): array
                => $this->retryStorageAdmission('workflow_complete', function () use (
                    $task, $taskId, $leaseOwner, $attempt, $commands, $messageStreamCursors, $messageStreamWaits, $stickyClaim, $carried, $workflowCarried, $promotedContinuation, $selectionChildAwait, $conditionClockConfirmation, &$continuationTail,
                ): array {
                    try {
                        try {
                            return $this->client->completeWorkflowTask($taskId, $leaseOwner, $attempt, $commands,
                                $messageStreamCursors, $messageStreamWaits, $stickyClaim, $carried?->request, $workflowCarried?->request, $selectionChildAwait,
                                $continuationTail ? ['version' => 2] : null, $conditionClockConfirmation);
                        } catch (ServerException $error) {
                            if (!$continuationTail || $error->status !== 422 || $error->reason !== 'invalid_continuation_tail') {
                                throw $error;
                            }
                            // Refused before any write: the Server holds no history after the cached
                            // boundary. The cache cannot be trusted, so complete without a tail.
                            $continuationTail = false;
                            $this->forgetCachedRun($task);
                            $this->diagnostic('worker.activity_continuation_tail_refused', [
                                'task_id' => $taskId, 'workflow_task_attempt' => $attempt, 'reason' => $error->reason,
                            ], 'warning');

                            return $this->client->completeWorkflowTask($taskId, $leaseOwner, $attempt, $commands,
                                $messageStreamCursors, $messageStreamWaits, $stickyClaim, $carried?->request, $workflowCarried?->request, $selectionChildAwait,
                                conditionWaitResolutionClockWaitId: $conditionClockConfirmation);
                        }
                    } catch (ServerException $error) {
                        $carried?->uncertainCompletion();
                        $workflowCarried?->uncertainCompletion();
                        if ($this->completionPipeline?->abandoningCurrent() ?? false) {
                            throw new WorkflowClaimDeferred('The owned completion request was abandoned during pipeline cleanup.');
                        }
                        $refusedPolicy = $error->details[ParallelGroupPolicies::FIELD] ?? null;
                        if ($error->status === 409 && $error->reason === 'parallel_group_policy_not_supported'
                            && ($error->details['recorded'] ?? null) === false
                            && ($error->details['worker_id'] ?? null) === $leaseOwner
                            && ($error->details['required_capability'] ?? null) === ParallelGroupPolicies::CAPABILITY
                            && ParallelGroupPolicies::supports($refusedPolicy)
                            && in_array($refusedPolicy, array_column($commands, ParallelGroupPolicies::FIELD), true)) {
                            throw new WorkflowClaimDeferred('parallel_group_policy_not_supported: Server refused the group before recording it.',
                                previous: $error);
                        }
                        if ($promotedContinuation
                            && $error->status === 409 && $error->reason === PromotedBuildUnavailable::REASON
                            && ($error->details['request_admitted'] ?? null) === false
                            && ($error->details['retryable'] ?? null) === true) {
                            throw new PromotedBuildUnavailable('The promoted build is unavailable for the successor workflow.', previous: $error);
                        }
                        throw $error;
                    }
                }, ['task_id' => $taskId, 'lease_owner' => $leaseOwner, 'attempt' => $attempt]);
            try {
                try {
                    $completion = $complete($commands, $messageStreamCursors, $messageStreamWaits, $selectionChildAwait);
                } catch (WorkflowTaskCompletionTooLarge|WorkflowTaskHistoryLimitExceeded $tooLarge) {
                    // .github#228: the Server refused the whole completion before reading it
                    // (413) or rolled its history transaction back over the history budget
                    // (409), so nothing was recorded and the lease is unchanged. Replaying
                    // gives the same commands, and a task failure would only be retried into
                    // the same refusal. Never send the refused completion again: fail the run
                    // with a structural-limit failure on the same lease instead.
                    $commands = [$tooLarge->failWorkflowCommand()];
                    $fields = ['worker_id' => $this->workerId, 'task_id' => $taskId, 'workflow_task_attempt' => $attempt,
                        'workflow_id' => $task['workflow_id'] ?? null, 'run_id' => $task['run_id'] ?? null,
                        'workflow_type' => $workflowType];
                    if ($tooLarge instanceof WorkflowTaskCompletionTooLarge) {
                        $this->diagnostic('worker.workflow_task_completion_too_large', $fields + [
                            'limit_kind' => WorkflowTaskCompletionTooLarge::LIMIT_KIND,
                            'limit_bytes' => $tooLarge->limitBytes, 'size_bytes' => $tooLarge->sizeBytes,
                            'message' => $tooLarge->getMessage(), 'exception' => $tooLarge,
                        ], 'error');
                    } else {
                        $this->diagnostic('worker.workflow_task_history_limit_exceeded', $fields + [
                            'reason' => $tooLarge->reason, 'limit_kind' => $tooLarge->limitKind,
                            'current_value' => $tooLarge->currentValue, 'configured_limit' => $tooLarge->configuredLimit,
                            'message' => $tooLarge->getMessage(), 'exception' => $tooLarge,
                        ], 'error');
                    }
                    ExecutionTelemetry::failure($tooLarge);
                    $this->notifyDeliveredWorkflowHistory('completion', $taskId, $attempt, $commands);
                    $completion = $complete($commands, [], []);
                }
            } catch (ServerException $error) {
                if ($error->status !== 422 || self::conditionClockRefusal($error) !== null || $this->managedRun) {
                    throw $error;
                }

                $this->forgetCachedRun($task);
                $this->diagnostic('worker.claim_aborted', [
                    'task_kind' => 'workflow', 'task_id' => $taskId, 'workflow_task_attempt' => $attempt,
                    'workflow_id' => $task['workflow_id'] ?? null, 'run_id' => $task['run_id'] ?? null,
                    'workflow_type' => $workflowType, 'status' => $error->status,
                    'reason' => $error->reason ?? 'workflow_task_completion_rejected',
                    'message' => 'The Server rejected workflow task completion. The claim will expire.',
                ], 'warning');

                return;
            }
            $this->notifyDeliveredWorkflowHistory('accepted', $taskId, $attempt, $commands);
            if ($continuationTail) {
                $this->applyWorkflowCompletionTail($task, $stickyClaim['history_last_sequence'], $completion);
            }
            $this->writeWorkflowLogs($workflowLogs);
            if ($carried !== null) {
                // Payload hydration belongs to the next task, never this completed parent's catch path.
                $carried->completion = $completion;
            }
            if ($workflowCarried !== null) {
                $workflowCarried->completion = $completion;
            }
        } catch (Throwable $exception) {
            if ($exception instanceof WorkflowClaimDeferred) {
                // A deferral the replay itself requires names its stable reason
                // (such as condition_wait_occurrence_deadline_unavailable); the
                // claim is kept, not released, until its lease or authority ends.
                $deferredReason = preg_match('/\A([a-z][a-z0-9_]*): /', $exception->getMessage(), $match) === 1 ? $match[1] : null;
                $this->diagnostic('worker.claim_deferred', [
                    'task_id' => $taskId, 'task_kind' => 'workflow',
                    'reason' => $deferredReason ?? ($this->shutdownRequested ? 'shutdown_requested' : 'claim_released'),
                    'message' => $exception->getMessage(),
                ], 'info');

                return;
            }
            if ($exception instanceof WorkflowClaimRevoked) {
                $this->diagnostic('worker.claim_aborted', [
                    'task_id' => $taskId, 'task_kind' => 'workflow',
                    'reason' => $exception->reason, 'message' => $exception->getMessage(),
                ], 'warning');

                return;
            }
            if ($exception instanceof UnsupportedSdkBehaviorFlag) {
                // Admission releases these claims before replay. Never turn one into a task failure.
                $this->diagnostic('worker.claim_aborted', [
                    'task_id' => $taskId, 'task_kind' => 'workflow', 'workflow_task_attempt' => $attempt,
                    'reason' => $exception->reason, 'message' => $exception->getMessage(),
                ], 'warning');
                $this->taskObservation?->outcome('aborted');

                return;
            }
            if (($refusal = self::causeReaderRefusal($exception)) !== null) {
                // Server #1477: this history retains activity failure causes and the
                // Server no longer counts this registration as a reader. The task is
                // abandoned to its lease, without failing it or stopping the worker.
                $this->diagnostic('worker.claim_aborted', [
                    'task_id' => $taskId, 'task_kind' => 'workflow', 'workflow_task_attempt' => $attempt,
                    'reason' => $refusal->reason, 'message' => $refusal->getMessage(),
                ], 'error');

                return;
            }
            if (($refusal = self::conditionClockRefusal($exception)) !== null) {
                // The Server recorded nothing. Leave the claim to its lease rather than
                // failing the worker, so one refused run cannot stop its queue.
                $this->diagnostic('worker.claim_aborted', [
                    'task_id' => $taskId, 'task_kind' => 'workflow', 'workflow_task_attempt' => $attempt,
                    'reason' => $refusal->reason, 'message' => $refusal->getMessage(),
                ], 'warning');

                return;
            }
            if ($exception instanceof ServerException && $this->isTimedOutWorkflowCompletion($task, $exception)) {
                // The run closed at its deadline, so there is nothing left to report.
                throw $exception;
            }
            $this->acknowledgeTaskFailure(
                'workflow',
                $taskId,
                $exception,
                function (Throwable $failure) use ($taskId, $leaseOwner, $attempt): void {
                    $this->client->failWorkflowTask(
                        $taskId,
                        $leaseOwner,
                        $attempt,
                        $this->workflowTaskFailureMessage($failure),
                        $failure::class,
                        self::workflowTaskFailureReason($failure),
                        match (true) {
                            $failure instanceof NonDeterministicWorkflow, $failure instanceof ActivityResultTypeMismatch,
                            $failure instanceof HistoryPayloadTypeMismatch => $failure->sequence,
                            default => null,
                        },
                        $failure instanceof NonDeterministicWorkflow || $failure instanceof HistoryPayloadTypeMismatch
                            || $this->client->payloadProtection() !== null
                            ? null : $failure->getTraceAsString(),
                        codecError: $failure instanceof ActivityResultTypeMismatch || $failure instanceof HistoryPayloadTypeMismatch
                            ? $failure->codecError : null,
                    );
                },
                $attempt,
            );
        } finally {
            $this->workflowPollGrant = null;
            $this->workflowExecutedLocalActivity = $previousLocalActivity;
            $traceScope?->__invoke();
            $this->claimCancellation = null;
            $this->claimDeliveredCancellationId = null;
            $this->trackedWorkflowHistory = null;
        }
    }

    private function reserveActivityPoll(string $leaseOwner, bool $completing): ?CarriedPoll
    {
        if (!$completing || !$this->workflowCompletionActivityPollSupported || $this->activities === []
            || $leaseOwner !== $this->workerId || $this->shutdownRequested || $this->drainingCarriedLease
            || $this->activityTasksInFlight !== 0 || $this->carriedActivityPoll !== null) {
            return null;
        }

        return $this->carriedActivityPoll = new CarriedPoll([
            'worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
            'poll_request_id' => 'php-activity-poll-'.bin2hex(random_bytes(16)), 'timeout_seconds' => 0,
        ], hrtime(true) / 1e9);
    }

    private function assertPipelineAuthority(): void
    {
        if ($this->completionPipeline?->authorityLost() ?? false) {
            $this->haltPolling();
            throw new WorkflowClaimRevoked('pipeline_worker_fenced', 'The completion reply invalidated Worker authority.');
        }
    }

    /** @return array<string, mixed> */
    private function capturePipelineState(): array
    {
        return ['cancellation' => $this->claimCancellation, 'delivered' => $this->claimDeliveredCancellationId,
            'grant' => $this->workflowPollGrant, 'started' => $this->workflowPollStartedAt,
            'local' => $this->workflowExecutedLocalActivity, 'managed' => $this->pipelineManagedTick,
            'tracked_history' => $this->trackedWorkflowHistory, 'task' => $this->currentTask,
            'draining' => $this->drainingCarriedLease];
    }

    private function resetPipelineState(): void
    {
        $this->claimCancellation = null;
        $this->claimDeliveredCancellationId = null;
        $this->workflowPollGrant = null;
        $this->workflowPollStartedAt = null;
        $this->trackedWorkflowHistory = null;
        $this->currentTask = [];
        $this->workflowExecutedLocalActivity = false;
        $this->pipelineManagedTick = false;
        $this->drainingCarriedLease = false;
    }

    /** @param array<string, mixed> $state */
    private function installPipelineState(array $state): void
    {
        $this->claimCancellation = $state['cancellation'];
        $this->claimDeliveredCancellationId = $state['delivered'];
        $this->workflowPollGrant = $state['grant'];
        $this->workflowPollStartedAt = $state['started'];
        $this->trackedWorkflowHistory = $state['tracked_history'];
        $this->currentTask = $state['task'];
        $this->workflowExecutedLocalActivity = $state['local'];
        $this->pipelineManagedTick = $state['managed'];
        $this->drainingCarriedLease = $state['draining'];
    }

    /**
     * @param \Fiber<mixed, mixed, mixed, mixed> $parent
     * @param array<string, mixed> $state
     */
    private function resumePipelineFiber(\Fiber $parent, array $state): void
    {
        $child = $this->capturePipelineState();
        $this->installPipelineState($state);
        $this->shutdownRequested = $this->shutdownRequested || ($this->completionPipeline?->stopping() ?? false);
        try {
            while ($parent->isSuspended()) {
                $parent->resume();
            }
        } finally {
            $this->installPipelineState($child);
        }
    }

    /**
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $commands
     */
    private function prepareCompletionPipeline(array $task, array $commands): void
    {
        $pipeline = $this->completionPipeline;
        if ($pipeline === null || !$pipeline->canPrefetch() || !$this->pipelineManagedTick
            || $this->updateValidationTasksEnabled
            || !$this->workflowExecutedLocalActivity || $this->claimCancellation !== null
            || $this->shutdownRequested || $this->drainingCarriedLease || $this->carriedWorkflowPoll !== null
            || ($task['lease_owner'] ?? null) !== $this->workerId
            || !is_int($task['workflow_task_attempt'] ?? null) || $task['workflow_task_attempt'] < 1
            || !is_string($task['task_id'] ?? null) || $task['task_id'] === '') {
            return;
        }
        foreach ($commands as $command) {
            if (in_array($command['type'] ?? null, ['schedule_activity', 'fail_workflow', 'cancel_workflow'], true)
                || (($command['type'] ?? null) === 'record_local_activity' && (($command['outcome'] ?? null) !== 'completed'
                    || array_filter($command['attempts'] ?? [], static fn (array $attempt): bool => ($attempt['outcome'] ?? null) !== 'completed') !== []))) {
                return;
            }
        }
        $startedAt = hrtime(true) / 1e9;
        $requestId = 'php-workflow-poll-'.bin2hex(random_bytes(16));
        $pipeline->prefetchPending = true;
        try {
            $answer = $this->observePoll('workflow', fn (): array => $this->client->pollWorkflowTaskResponse(
                $this->workerId, $this->taskQueue, 0, $requestId, self::WORKFLOW_HISTORY_PAGE_SIZE));
        } catch (Throwable $error) {
            if ($error instanceof ServerException && $this->pollFailurePolicy('workflow', $requestId, $error)['retry']) {
                $retain = $this->pollFailurePolicy('workflow', $requestId, $error)['retain'];
                $carried = $retain ? new CarriedPoll(['worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
                    'poll_request_id' => $requestId, 'timeout_seconds' => 0,
                    'history_page_size' => self::WORKFLOW_HISTORY_PAGE_SIZE, 'task_kinds' => ['workflow']], $startedAt, workflow: true) : null;
                $pipeline->recovery = new WorkflowPollRetry($error, $carried);
                $pipeline->prefetchPending = false;
            } elseif ($error instanceof ServerException && $this->failUnreadableClaim('workflow', $error)) {
                $pipeline->prefetchPending = false;
            } else {
                $pipeline->defer($error);
            }
            return;
        }
        $pipeline->prefetchPending = false;
        if ($this->taskFromPoll($answer) === null) {
            $this->stopForTerminalPoll($answer);
            return;
        }
        $pipeline->prefetched = new WorkflowPrefetch($answer, $this->workflowPollGrant, $startedAt);
        $owner = \Fiber::getCurrent();
        if ($owner !== null) {
            $this->client->armWorkflowCompletion($owner, $task['task_id']);
        }
    }

    /**
     * Server #1078: replay the activity's run with its own result appended and return the next
     * workflow commands, or null for the ordinary completion. The replay has no local executor,
     * preparation, checkpoint or scope delivery, so it makes no request. It is abandoned when the
     * workflow reads business time the server has not assigned yet, or produces anything outside
     * the advertised v1 command set. The server still decides; a decline is always safe.
     *
     * @param array<string, mixed> $task
     * @return array{version: int, history_through_sequence: int, history_last_event_id: string, commands: list<array<string, mixed>>}|null
     */
    private function speculateActivityContinuation(array $task, mixed $result): ?array
    {
        $contract = $this->activityContinuation;
        $executionId = $task['activity_execution_id'] ?? null;
        // v1 needs the explicit option. Interceptors wrap every workflow task, so keep the ordinary
        // completion and workflow poll.
        // Speculative history lacks the committed logical turns and the open writer's frozen decisions.
        if ($this->negotiatedStagedPatches() || $this->enableActivityContinuation !== true
            || $contract === null || !is_string($executionId) || $executionId === ''
            || !$this->interceptors->isEmpty()) {
            return null;
        }
        $taskId = (string) ($task['task_id'] ?? '');
        $attemptId = (string) ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? '');
        $leaseOwner = (string) ($task['lease_owner'] ?? $this->workerId);
        try {
            $read = $this->client->activityContinuationHistory($taskId, $attemptId, $leaseOwner);
            if (($read['continuation']['eligible'] ?? null) !== true || ($read['continuation']['version'] ?? null) !== 1) {
                return null;
            }
            $workflowType = (string) ($read['workflow_type'] ?? '');
            $handler = $this->workflows[$workflowType] ?? null;
            $history = $read['history_events'] ?? null;
            $through = $read['history_through_sequence'] ?? null;
            $lastEventId = $read['history_last_event_id'] ?? null;
            if ($handler === null || !is_array($history) || !array_is_list($history) || !is_int($through)
                || count($history) !== $through || !is_string($lastEventId) || $lastEventId === ''
                || ($history[$through - 1]['id'] ?? null) !== $lastEventId) {
                return null;
            }
            // The worker's own result, in the shape the server records: this activity's last
            // scheduling event with its result. The event has no time: the server assigns it.
            $scheduled = null;
            foreach ($history as $event) {
                if (in_array($event['event_type'] ?? null, ['ActivityScheduled', 'ActivityStarted'], true)
                    && ($event['payload']['activity_execution_id'] ?? null) === $executionId) {
                    $scheduled = $event;
                }
            }
            if (!is_array($scheduled) || !is_array($scheduled['payload'] ?? null)) {
                return null;
            }
            $payload = $scheduled['payload'];
            $payload['result'] = $this->client->payloadCodec()->envelope($result);
            $payload['payload_codec'] = 'avro';
            $payload['activity_attempt_id'] = $attemptId;
            $payload['attempt_number'] = (int) ($task['attempt_number'] ?? 1);
            $history[] = ['id' => null, 'sequence' => $through + 1, 'event_type' => 'ActivityCompleted', 'payload' => $payload,
                'recorded_at' => null, 'workflow_task_id' => $taskId, 'workflow_command_id' => null];
            $input = $this->decodeArguments($read['arguments'] ?? null, 'workflow_input');
            WorkflowEntryArguments::validate($handler, $input, $workflowType);
            $replay = $this->replayer->replay($handler, $history, $input, $this->taskQueue, [
                'workflow_type' => $workflowType, 'workflow_id' => (string) ($read['workflow_id'] ?? ''),
                'run_id' => (string) ($read['run_id'] ?? ''), 'cancel_requested' => false,
            ], stagedPatchIds: $this->supportedPatchIds, allowNewSideEffects: false, argumentCheck: $this->argumentCheck($read));
        } catch (Throwable $error) {
            $this->diagnostic('worker.activity_continuation_skipped', [
                'task_id' => $taskId, 'activity_attempt_id' => $attemptId, 'error' => $error::class,
            ]);

            return null;
        }
        $supported = $contract['supported_commands'];
        $commands = $replay->commands;
        if ($this->replayer->lastReplayReadUnavailableTime() || $replay->terminalFailure !== null
            || $replay->messageStreamCursors !== [] || $replay->messageStreamWaits !== []
            || $replay->cancellationDelivery !== null || $replay->preparedLocalActivity !== null
            || $replay->preparedLocalActivityGroup !== null || $replay->cancellationScopeOpening !== null
            || $replay->cancellationScopeDelivery !== null
            || $commands === [] || count($commands) > $contract['max_commands']) {
            return null;
        }
        foreach ($commands as $command) {
            if (!in_array($command['type'] ?? null, $supported, true)
                || array_key_exists('cancellation_scope_id', $command) || array_key_exists('parallel_group_path', $command)) {
                return null;
            }
        }

        $this->speculativeWorkflowLogs = $this->replayer->takeWorkflowLogs();

        return ['version' => 1, 'history_through_sequence' => $through, 'history_last_event_id' => $lastEventId,
            'commands' => $commands];
    }

    /**
     * Server #1181: speculate the run's next workflow task from the sticky cache plus this
     * activity's own result, with no history request. Returns the v2 continuation member, or
     * null for the ordinary completion. The worker preconditions of the v2 contract:
     * - the cache entry exists, starts with WorkflowStarted and is contiguous;
     * - its tail ends in this attempt's ActivityStarted, so a lease this Worker did not seed
     *   (for example one a replayed carried poll handed back) is completed the ordinary way;
     * - the replay of the cache plus one synthetic ActivityCompleted at through + 1 produced
     *   1 to max_commands supported commands and passes the v1 speculation checks.
     * The caller has reserved the workflow poll slot.
     *
     * @param array<string, mixed> $task
     * @return array{version: int, history_through_sequence: int, history_last_event_id: string, sticky_cache: array<string, mixed>, commands: list<array<string, mixed>>}|null
     */
    private function speculateActivityContinuationV2(array $task, mixed $result): ?array
    {
        $contract = $this->activityContinuationV2;
        $taskId = (string) ($task['task_id'] ?? '');
        $attemptId = (string) ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? '');
        $executionId = $task['activity_execution_id'] ?? null;
        $workflowId = $task['workflow_id'] ?? null;
        $runId = $task['run_id'] ?? null;
        $skip = function (string $reason) use ($taskId, $attemptId): ?array {
            $this->diagnostic('worker.activity_continuation_skipped', [
                'task_id' => $taskId, 'activity_attempt_id' => $attemptId, 'version' => 2, 'reason' => $reason,
            ]);

            return null;
        };
        if ($contract === null || $attemptId === '' || !is_string($executionId) || $executionId === ''
            || !is_string($workflowId) || $workflowId === '' || !is_string($runId) || $runId === ''
            || ($task['lease_owner'] ?? $this->workerId) !== $this->workerId) {
            return $skip('task_identity');
        }
        $buildId = $this->effectiveBuildId();
        $history = $this->stickyCache->cachedHistory($workflowId, $runId, $buildId);
        if ($history === null) {
            return $skip('cache_miss');
        }
        if (!StickyWorkflowCache::startsWithWorkflowStart($history)) {
            return $skip('cache_incomplete');
        }
        $expected = 1;
        foreach ($history as $event) {
            if (($event['sequence'] ?? null) !== $expected) {
                return $skip('cache_not_contiguous');
            }
            ++$expected;
        }
        $last = $history[array_key_last($history)];
        $through = $last['sequence'];
        $lastEventId = $last['id'] ?? null;
        if (($last['event_type'] ?? $last['type'] ?? null) !== 'ActivityStarted'
            || !is_array($last['payload'] ?? null) || ($last['payload']['activity_attempt_id'] ?? null) !== $attemptId) {
            return $skip('cache_tail_not_this_activity');
        }
        if (!is_string($lastEventId) || $lastEventId === '' || strlen($lastEventId) > 64) {
            return $skip('cache_event_id');
        }
        $claim = $this->stickyCacheClaim($task);
        $context = $this->stickyCache->context($workflowId, $runId, $buildId);
        $workflowType = $context['workflow_type'] ?? null;
        $handler = is_string($workflowType) ? ($this->workflows[$workflowType] ?? null) : null;
        if ($claim === null || ($claim['history_last_sequence'] ?? null) !== $through || $handler === null) {
            return $skip('cache_context');
        }
        // The worker's own result, in the shape the server records: this activity's last
        // scheduling event with its result. The event has no ID or time: the Server assigns them.
        $scheduled = null;
        foreach ($history as $event) {
            if (in_array($event['event_type'] ?? null, ['ActivityScheduled', 'ActivityStarted'], true)
                && ($event['payload']['activity_execution_id'] ?? null) === $executionId) {
                $scheduled = $event;
            }
        }
        if (!is_array($scheduled) || !is_array($scheduled['payload'] ?? null)) {
            return $skip('activity_not_scheduled');
        }
        try {
            $payload = $scheduled['payload'];
            $payload['result'] = $this->client->payloadCodec()->envelope($result);
            $payload['payload_codec'] = 'avro';
            $payload['activity_attempt_id'] = $attemptId;
            $payload['attempt_number'] = (int) ($task['attempt_number'] ?? 1);
            $history[] = ['id' => null, 'sequence' => $through + 1, 'event_type' => 'ActivityCompleted', 'payload' => $payload,
                'recorded_at' => null, 'workflow_task_id' => $taskId, 'workflow_command_id' => null];
            $input = $this->decodeArguments($context['arguments'] ?? null, 'workflow_input');
            WorkflowEntryArguments::validate($handler, $input, $workflowType);
            $replay = $this->replayer->replay($handler, $history, $input, $this->taskQueue, [
                'workflow_type' => $workflowType, 'workflow_id' => $workflowId, 'run_id' => $runId, 'cancel_requested' => false,
            ], stagedPatchIds: $this->supportedPatchIds, allowNewSideEffects: false,
                argumentCheck: $this->argumentCheck(['workflow_id' => $workflowId, 'run_id' => $runId]));
        } catch (Throwable $error) {
            $this->diagnostic('worker.activity_continuation_skipped', [
                'task_id' => $taskId, 'activity_attempt_id' => $attemptId, 'version' => 2, 'error' => $error::class,
            ]);

            return null;
        }
        $commands = $replay->commands;
        if ($this->replayer->lastReplayReadUnavailableTime() || $replay->terminalFailure !== null
            || $replay->messageStreamCursors !== [] || $replay->messageStreamWaits !== []
            || $replay->cancellationDelivery !== null || $replay->preparedLocalActivity !== null
            || $replay->preparedLocalActivityGroup !== null || $replay->cancellationScopeOpening !== null
            || $replay->cancellationScopeDelivery !== null
            || $commands === [] || count($commands) > $contract['max_commands']) {
            return null;
        }
        foreach ($commands as $command) {
            if (!in_array($command['type'] ?? null, $contract['supported_commands'], true)
                || array_key_exists('cancellation_scope_id', $command) || array_key_exists('parallel_group_path', $command)) {
                return null;
            }
        }

        $this->speculativeWorkflowLogs = $this->replayer->takeWorkflowLogs();

        return ['version' => 2, 'history_through_sequence' => $through, 'history_last_event_id' => $lastEventId,
            'sticky_cache' => $claim, 'commands' => $commands];
    }

    /** Server #1181: an activity poll for the activity an accepted v2 continuation's commands schedule. */
    private function reserveContinuationActivityPoll(string $leaseOwner): ?CarriedPoll
    {
        if (!$this->workflowCompletionActivityPollSupported || $this->activities === []
            || $leaseOwner !== $this->workerId || $this->shutdownRequested || $this->drainingCarriedLease
            || $this->continuationActivityPoll !== null
            || $this->continuationChainLength >= self::CONTINUATION_V2_MAX_CHAINED_ACTIVITIES) {
            return null;
        }

        return new CarriedPoll([
            'worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
            'poll_request_id' => 'php-activity-poll-'.bin2hex(random_bytes(16)), 'timeout_seconds' => 0,
        ], hrtime(true) / 1e9);
    }

    /** The activity lease an accepted v2 continuation carried, observed after its own activity task ended. */
    private function takeContinuationActivityLease(): ?CarriedPoll
    {
        $poll = $this->continuationActivityPoll;
        $this->continuationActivityPoll = null;
        if ($poll === null || !$poll->observeCompletion('activity_poll') || !$poll->hasLease()) {
            return null;
        }

        return $poll;
    }

    /**
     * The contract's "Refusals" table: a 5xx other than the corrupt-state refusals, or a
     * transport failure, leaves the outcome unknown.
     */
    private static function continuationV2OutcomeUnknown(ServerException $error): bool
    {
        return $error->status === 0 || $error->isTransientUpstreamFailure()
            || ($error->status >= 500 && $error->status <= 599
                && !in_array($error->reason, self::CONTINUATION_V2_CORRUPT_STATE, true));
    }

    /**
     * A refused v2 continuation wrote nothing; the caller sends the ordinary completion.
     *
     * @param array<string, mixed> $task
     */
    private function refuseActivityContinuationV2(array $task, ServerException $error): void
    {
        $corrupt = $error->status >= 500 && in_array($error->reason, self::CONTINUATION_V2_CORRUPT_STATE, true);
        if ($error->status === 422 && $error->reason === 'unsupported_continuation_version') {
            // A Server without v2: use v1 or the ordinary path until the Worker registers again.
            $this->activityContinuationV2Refused = true;
        }
        if ($corrupt) {
            $this->forgetCachedRun($task);
        }
        $this->diagnostic('worker.activity_continuation_refused', [
            'task_id' => $task['task_id'] ?? null,
            'activity_attempt_id' => $task['activity_attempt_id'] ?? $task['attempt_id'] ?? null,
            'version' => 2, 'status' => $error->status, 'reason' => $error->reason,
        ], $corrupt ? 'error' : (ActivityLeaseMaintainer::unknownActivity($error) ? 'info' : 'warning'));
    }

    /**
     * Server #1181: apply a v2 answer (contract "Answer", "Declines and fallback"). The carried
     * workflow poll answer is processed by its own carrier; this handles the cache, the carried
     * activity lease and the speculative workflow logs.
     *
     * @param array<string, mixed> $task
     * @param array{history_through_sequence: int} $continuation
     * @param array<string, mixed> $completion
     */
    private function observeActivityContinuationV2(array $task, array $continuation, array $completion,
        ?CarriedPoll $workflowCarrier, ?CarriedPoll $activityCarrier): void
    {
        $decision = $completion['continuation'] ?? null;
        $outcome = is_array($decision) && ($decision['version'] ?? null) === 2 ? ($decision['outcome'] ?? null) : null;
        $reason = is_array($decision) ? ($decision['reason'] ?? null) : null;
        $tail = null;
        if ($outcome === 'accepted') {
            // The accepted speculation is this run's workflow task.
            $this->writeWorkflowLogs($this->speculativeWorkflowLogs);
            $tail = $this->applyContinuationTail($task, $continuation['history_through_sequence'],
                $completion['continuation_tail'] ?? null, missingIsOmitted: false);
            $runStatus = is_array($decision['completion'] ?? null) ? ($decision['completion']['run_status'] ?? null) : null;
            if (!in_array($runStatus, ['running', 'waiting'], true)) {
                $this->forgetCachedRun($task);
            }
            // The resumed workflow task was completed by this request, so its carried poll
            // leased nothing to drain, even after an uncertain first attempt.
            if ($workflowCarrier !== null && $this->carriedWorkflowPoll === $workflowCarrier) {
                $this->carriedWorkflowPoll = null;
            }
            if ($activityCarrier !== null) {
                $activityCarrier->completion = $completion;
                $this->continuationActivityPoll = $activityCarrier;
            }
            $this->pollSweepRequested = true;
        } elseif ($outcome === 'declined') {
            if (in_array($reason, self::CONTINUATION_V2_EVICTING_DECLINES, true)) {
                $this->forgetCachedRun($task);
            }
        } else {
            // The result is recorded, but the decision is unreadable: trust nothing speculative.
            $this->forgetCachedRun($task);
        }
        $this->diagnostic('worker.activity_continuation', [
            'task_id' => $task['task_id'] ?? null,
            'activity_attempt_id' => $task['activity_attempt_id'] ?? $task['attempt_id'] ?? null,
            'version' => 2, 'outcome' => $outcome, 'reason' => $reason, 'tail' => $tail,
            'workflow_task_id' => is_array($decision) ? ($decision['workflow_task_id'] ?? null) : null,
        ], $outcome === null ? 'warning' : 'info');
    }

    /**
     * Server #1181: the tail a workflow task completion returned for its continuation_tail request.
     *
     * @param array<string, mixed> $task
     */
    private function applyWorkflowCompletionTail(array $task, int $afterSequence, mixed $completion): void
    {
        if (!is_array($completion)) {
            return;
        }
        // An older Server ignores the request and records the old boundary, as for an omitted tail.
        $this->applyContinuationTail($task, $afterSequence, $completion['continuation_tail'] ?? null, missingIsOmitted: true);
        if (array_key_exists('run_status', $completion) && !in_array($completion['run_status'], ['running', 'waiting'], true)) {
            $this->forgetCachedRun($task);
        }
    }

    /**
     * The contract's "Tail rules": append a tail only when it continues the cache exactly, keep
     * the old boundary for an omitted tail, and evict otherwise. Returns what happened.
     *
     * @param array<string, mixed> $task
     */
    private function applyContinuationTail(array $task, int $afterSequence, mixed $tail, bool $missingIsOmitted): string
    {
        $workflowId = (string) ($task['workflow_id'] ?? '');
        $runId = (string) ($task['run_id'] ?? '');
        if ($workflowId === '' || $runId === '') {
            return 'evicted';
        }
        if ($tail === null && $missingIsOmitted) {
            return 'omitted';
        }
        if (is_array($tail) && ($tail['version'] ?? null) === 2 && ($tail['after_sequence'] ?? null) === $afterSequence) {
            if (array_key_exists('omitted', $tail)) {
                if (is_string($tail['omitted']) && $tail['omitted'] !== '' && !array_key_exists('history_events', $tail)) {
                    // The next sticky poll delivers the suffix after the old boundary. The leased
                    // activity is not speculated on: the cache does not end in its ActivityStarted.
                    return 'omitted';
                }
            } else {
                $events = $tail['history_events'] ?? null;
                $last = $tail['last_sequence'] ?? null;
                if (is_int($last) && is_array($events) && array_is_list($events)
                    && array_filter($events, static fn (mixed $event): bool => !is_array($event) || ($event !== [] && array_is_list($event))) === []
                    && $this->stickyCache->appendTail($workflowId, $runId, $this->effectiveBuildId(), $afterSequence, $last, $events)) {
                    return 'appended';
                }
            }
        }
        $this->forgetCachedRun($task);
        $this->diagnostic('worker.activity_continuation_tail_rejected', [
            'task_id' => $task['task_id'] ?? null, 'workflow_id' => $workflowId, 'run_id' => $runId,
            'after_sequence' => $afterSequence,
        ], 'warning');

        return 'evicted';
    }

    /** @param array<string, mixed> $task */
    private function forgetCachedRun(array $task): void
    {
        $workflowId = (string) ($task['workflow_id'] ?? '');
        $runId = (string) ($task['run_id'] ?? '');
        if ($workflowId !== '' && $runId !== '') {
            $this->stickyCache->forget($workflowId, $runId, $this->effectiveBuildId());
        }
    }

    /** @param list<array{level: mixed, message: string, context: array<array-key, mixed>}> $records */
    private function writeWorkflowLogs(array $records): void
    {
        foreach ($records as $record) {
            try {
                $this->logger->log($record['level'], $record['message'], $record['context']);
            } catch (Throwable) {
                // Workflow logging is an observation; it never fails the worker.
            }
        }
    }

    private function reserveWorkflowPoll(string $leaseOwner, bool $workflowCompletion = false): ?CarriedPoll
    {
        $supported = $workflowCompletion ? $this->workflowCompletionWorkflowPollSupported : $this->activityCompletionWorkflowPollSupported;
        // The Server carries only workflow-only polls. A validator worker polls
        // both kinds itself, so update validation tasks keep their turn (#234).
        if (!$supported || $this->workflows === [] || $this->updateValidationTasksEnabled
            || $leaseOwner !== $this->workerId || $this->shutdownRequested || $this->drainingCarriedLease
            || $this->queryPollDeferredForCarriedWorkflow
            || $this->workflowTasksInFlight !== ($workflowCompletion ? 1 : 0) || $this->carriedWorkflowPoll !== null
            || ($this->completionPipeline?->hasAhead() ?? false)) {
            return null;
        }

        return $this->carriedWorkflowPoll = new CarriedPoll([
            'worker_id' => $this->workerId, 'task_queue' => $this->taskQueue,
            'poll_request_id' => 'php-workflow-poll-'.bin2hex(random_bytes(16)), 'timeout_seconds' => 0,
            'history_page_size' => self::WORKFLOW_HISTORY_PAGE_SIZE, 'task_kinds' => ['workflow'],
        ], hrtime(true) / 1e9, workflow: true);
    }

    /** @param array<string, mixed> $task */
    private function isTimedOutWorkflowCompletion(array $task, ServerException $exception): bool
    {
        $details = $exception->details;
        $runId = $task['run_id'] ?? null;

        return $exception->status === 409
            && $exception->reason === 'run_timed_out'
            && is_string($runId) && $runId !== ''
            && ($details['outcome'] ?? null) === 'completed'
            && ($details['recorded'] ?? null) === false
            && ($details['run_status'] ?? null) === 'failed'
            && ($details['run_id'] ?? null) === $runId
            && ($details['task_id'] ?? null) === ($task['task_id'] ?? '')
            && ($details['workflow_task_attempt'] ?? null) === (int) ($task['workflow_task_attempt'] ?? 1);
    }

    /** @param array<string, mixed> $task */
    private function confirmWorkflowPollGrant(array $task, string $taskId, string $owner, int $attempt): bool
    {
        $grant = $this->workflowPollGrant;
        $this->workflowPollGrant = null;
        if ($this->shutdownRequested) {
            return false;
        }

        return ($grant?->isFreshFor($task, hrtime(true) / 1e9) ?? false)
            || $this->renewWorkflowTaskLease($taskId, $owner, $attempt);
    }

    private function renewWorkflowTaskLease(string $taskId, string $leaseOwner, int $taskAttempt): bool
    {
        $retryAttempt = 0;
        while (!$this->shutdownRequested) {
            $response = $this->retryStorageAdmission('workflow_heartbeat', fn (): array =>
                $this->client->heartbeatWorkflowTask($taskId, $leaseOwner, $taskAttempt), [
                    'task_id' => $taskId,
                    'lease_owner' => $leaseOwner,
                    'attempt' => $taskAttempt,
                ]);
            if (!$this->matchesWorkflowTaskLeaseFence($response, $taskId, $leaseOwner, $taskAttempt)) {
                throw $this->workflowTaskLeaseResponseFailure(
                    'Workflow task lease renewal returned mismatched fencing fields.',
                    $response,
                );
            }

            if (($response['renewed'] ?? null) === true) {
                if (array_key_exists('cancellation_request', $response) && $response['cancellation_request'] !== null) {
                    $this->observeClaimCancellation($response['cancellation_request']);
                }
                return true;
            }

            if (!$this->isTransientWorkflowTaskLeaseRefusal($response)) {
                throw $this->workflowTaskLeaseResponseFailure(
                    'Workflow task lease renewal was not acknowledged.',
                    $response,
                );
            }

            ++$retryAttempt;
            $this->waitForTransientRetry($this->transientRetryDelay(
                $retryAttempt,
                $response['retry_after_seconds'] ?? null,
            ));
        }

        return false;
    }

    /**
     * A provisional activity reservation (server#1598) is not maintained
     * while it arrives: nothing may renew or heartbeat it before admission,
     * which starts its maintenance.
     * @param array<string, mixed>|null $body
     * @param array<string, mixed> $response
     */
    private function observeWorkerPayload(string $path, ?array $body, array $response, ?RequestBudget $budget): ?\Closure
    {
        // Renewals of the claim pass here too while its payloads are read.
        if (str_ends_with($path, '/poll')) {
            $this->claimBeingRead = is_array($response['task'] ?? null) ? $response['task'] : null;
        }
        if ($path === self::ACTIVITY_POLL_PATH && is_array($response['task'] ?? null)
            && ActivityDelivery::required($response['task'])) {
            return null;
        }

        return $this->workerPayloadProgress($path, $body, $response, $budget);
    }

    /**
     * @param array<string, mixed>|null $body
     * @param array<string, mixed> $response
     * @return (\Closure(): void)|null
     */
    private function workerPayloadProgress(string $path, ?array $body, array $response, ?RequestBudget $budget): ?\Closure
    {
        if (in_array($path, ['/worker/query-tasks/poll', '/worker/activity-tasks/poll'], true)) {
            if (!$this->registered || !is_array($response['task'] ?? null)) {
                return null;
            }

            // Presence keeps this registration alive. It is not application
            // progress and cannot renew an activity or query execution budget.
            $task = $response['task'];
            $activity = $path === '/worker/activity-tasks/poll';
            if ($activity && $this->activityLeaseRenewalSupported) {
                // Recorded before anything can refuse it, so no refusal drops it silently.
                $this->claimingActivityTask = $task;
                $this->claimingActivityDeadline = $this->conservativeActivityDeadline($task, $response['server_time'] ?? null);
                if ($this->activityLeaseProcess !== null) {
                    throw new WorkflowClaimRevoked('activity_supervisor_conflict', 'A previous activity supervisor is still active.');
                }
                $presence = ['registered' => $this->registered, 'heartbeat_interval' => $this->heartbeatIntervalSeconds,
                    'presence_due_in' => max(0.0, $this->heartbeatIntervalSeconds - $this->elapsedSinceHeartbeat()),
                    'poll_started_at' => $this->activityPollStartedAt];
                $this->activityPollStartedAt = null;
                if ($this->activityLeaseHelper === null) {
                    $this->activityLeaseHelper = new ActivityLeaseProcess($this->client, $task, $this->workerId,
                        $this->taskQueue, $response['server_time'] ?? null, hrtime(true) / 1e9, $presence);
                } else {
                    $this->activityLeaseHelper->start($this->client, $task, $this->workerId,
                        $this->taskQueue, $response['server_time'] ?? null, hrtime(true) / 1e9, $presence);
                }
                $this->activityLeaseProcess = $this->activityLeaseHelper;
                $this->unbindActivityLease = $this->client->bindActivityLease($this->activityLeaseProcess);

                $process = $this->activityLeaseProcess;

                return static fn () => $process->checkTransfer();
            }
            $queryAuthority = null;
            if (!$activity) {
                $this->queryTaskAuthority = $queryAuthority = $this->queryAuthorityForTask($task);
                $queryAuthority?->confirm();
            }
            $observedAt = null;
            $queryObservedAt = hrtime(true) / 1e9;
            return function () use ($budget, $task, $activity, $queryAuthority, &$observedAt, &$queryObservedAt): void {
                if ($this->shutdownRequested) {
                    throw new WorkflowClaimRevoked('worker_stopped', 'Payload transfer stopped with its Worker.');
                }
                $queryAuthority?->remaining();
                if ($queryAuthority !== null && hrtime(true) / 1e9 - $queryObservedAt >= 1) {
                    $queryAuthority->confirm();
                    $queryObservedAt = hrtime(true) / 1e9;
                }
                $heartbeatBudget = $this->queryRequestBudget($queryAuthority) ?? $budget
                    ?? ($this->client->supportsBoundedWorkerRequests() ? new RequestBudget(5) : null);
                if ($activity && $this->enableCooperativeCancellation && isset($task['lease_expires_at'])) {
                    $this->assertPayloadDeadline($task['lease_expires_at']);
                    $heartbeatBudget?->restrictWallAuthorityDeadline(new \DateTimeImmutable($task['lease_expires_at']));
                }
                if ($queryAuthority !== null && $heartbeatBudget !== null) {
                    $queryAuthority->assertRequestBudget($heartbeatBudget);
                } else {
                    $heartbeatBudget?->remainingSeconds();
                }
                $this->heartbeatIfDue($heartbeatBudget);
                if ($queryAuthority !== null && $heartbeatBudget !== null) {
                    $queryAuthority->assertRequestBudget($heartbeatBudget);
                } else {
                    $heartbeatBudget?->remainingSeconds();
                }
                if ($this->heartbeatRetryAttempt > 0) {
                    // Drop the partial body and let the existing heartbeat-aware
                    // poll retry preserve the original request and task identity.
                    throw new TransportException('Payload loading waits for confirmed Worker presence.',
                        transientConnectionFailure: true);
                }
                if ($this->enableCooperativeCancellation) {
                    if ($activity && ($observedAt === null || $this->now() - $observedAt >= 1)) {
                        try {
                            $this->assertRemoteActivityClaimActive($task, $heartbeatBudget);
                        } catch (Throwable $error) {
                            throw new WorkflowClaimRevoked('payload_activity_claim_unconfirmed',
                                'Activity payload loading stopped before callback dispatch.', previous: $error);
                        }
                        $observedAt = $this->now();
                    }
                }
                $queryAuthority?->remaining();
            };
        }
        if ($path === '/worker/workflow-tasks/poll') {
            // Capture metadata before external payload loading and history paging.
            $this->workflowPollGrant = $this->workflowPollStartedAt === null ? null
                : WorkflowPollGrant::observe($response, $this->workerId, $this->workflowPollStartedAt, hrtime(true) / 1e9);
            $task = $response['task'] ?? null;
            if (!is_array($task)) {
                return null;
            }
            $taskId = $task['task_id'] ?? null;
            $owner = $task['lease_owner'] ?? $this->workerId;
            $attempt = $task['workflow_task_attempt'] ?? 1;
        } elseif (preg_match('~\A/worker/workflow-tasks/([^/]+)/history\z~', $path, $matches) === 1) {
            $taskId = rawurldecode($matches[1]);
            $owner = $body['lease_owner'] ?? null;
            $attempt = $body['workflow_task_attempt'] ?? null;
        } else {
            return null;
        }
        if (!is_string($taskId) || $taskId === '' || $owner !== $this->workerId || !is_int($attempt) || $attempt < 1) {
            return null;
        }
        $renewedAt = null;
        $cancellation = $path === '/worker/workflow-tasks/poll' ? ($task['cancellation_request'] ?? null)
            : ($this->claimCancellation === null ? null : [
                'request_id' => $this->claimCancellation->requestId,
                'requested_at' => $this->claimCancellation->requestedAt,
                'cleanup_deadline_at' => $this->claimCancellation->cleanupDeadlineAt,
                'history_refresh_page_token' => $this->claimCancellation->historyRefreshPageToken,
            ]);
        $originalCancellation = null;

        return function () use ($taskId, $owner, $attempt, $budget, &$renewedAt, &$cancellation, &$originalCancellation): void {
            if ($this->shutdownRequested) {
                throw new WorkflowClaimRevoked('worker_stopped', 'Payload transfer stopped with its Worker.');
            }
            $this->assertPayloadCancellation($cancellation, $originalCancellation);
            if ($renewedAt !== null && $this->now() - $renewedAt < 10) {
                return;
            }
            $heartbeatBudget = $budget ?? ($this->client->supportsBoundedWorkerRequests() ? new RequestBudget(5) : null);
            if ($originalCancellation !== null) {
                $heartbeatBudget?->restrictWallAuthorityDeadline(new \DateTimeImmutable($originalCancellation->cleanupDeadlineAt));
            }
            try {
                $heartbeatBudget?->remainingSeconds();
                $receipt = $this->client->heartbeatWorkflowTask($taskId, $owner, $attempt, $heartbeatBudget);
                if (!$this->matchesWorkflowTaskLeaseFence($receipt, $taskId, $owner, $attempt)
                    || ($receipt['renewed'] ?? null) !== true) {
                    throw $this->workflowTaskLeaseResponseFailure('Payload transfer lease renewal was not acknowledged.', $receipt);
                }
                if (isset($receipt['cancellation_request'])) {
                    $cancellation = $receipt['cancellation_request'];
                    $this->assertPayloadCancellation($cancellation, $originalCancellation);
                    $heartbeatBudget?->restrictWallAuthorityDeadline(new \DateTimeImmutable($originalCancellation->cleanupDeadlineAt));
                }
                $this->heartbeatIfDue($heartbeatBudget);
                $heartbeatBudget?->remainingSeconds();
            } catch (Throwable $error) {
                if ($error instanceof ServerException && in_array($error->status, [401, 403], true)) {
                    throw $error;
                }
                throw new WorkflowClaimRevoked('payload_lease_unconfirmed',
                    'Payload transfer stopped because its original workflow lease could not be confirmed.', previous: $error,
                    taskId: $taskId, taskAttempt: $attempt);
            }
            $renewedAt = $this->now();
        };
    }

    private function assertPayloadDeadline(mixed $value): void
    {
        if (!is_string($value)
            || preg_match('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\z/', $value) !== 1) {
            throw new WorkflowClaimRevoked('payload_deadline_invalid', 'Payload loading requires its original valid deadline.');
        }
        $deadline = new \DateTimeImmutable($value);
        $errors = \DateTimeImmutable::getLastErrors();
        if (($errors !== false && ($errors['warning_count'] > 0 || $errors['error_count'] > 0))
            || $this->now() >= (float) $deadline->format('U.u')) {
            throw new WorkflowClaimRevoked('payload_deadline_expired', 'Payload loading exceeded its original authority deadline.');
        }
    }

    private function assertPayloadCancellation(mixed $value, ?CancellationRequest &$original): void
    {
        if ($value === null) {
            return;
        }
        try {
            if (!$this->enableCooperativeCancellation || !is_array($value) || array_is_list($value)) {
                throw new \InvalidArgumentException('Payload cancellation was not negotiated or is malformed.');
            }
            $request = CancellationRequest::fromObservation($value);
            if ($original !== null && ($original->requestId !== $request->requestId
                || $original->requestedAt !== $request->requestedAt
                || $original->cleanupDeadlineAt !== $request->cleanupDeadlineAt)) {
                throw new \InvalidArgumentException('Payload cancellation changed its original identity or deadline.');
            }
            $original ??= $request;
            $this->assertPayloadDeadline($original->cleanupDeadlineAt);
        } catch (WorkflowClaimRevoked $error) {
            throw $error;
        } catch (Throwable $error) {
            throw new WorkflowClaimRevoked('payload_cancellation_invalid', 'Payload loading lost cancellation authority.', previous: $error);
        }
    }

    private function observeClaimCancellation(mixed $observation): CancellationRequest
    {
        if (!$this->enableCooperativeCancellation || !is_array($observation) || array_is_list($observation)) {
            throw new WorkflowClaimAborted('Workflow cancellation observation was not negotiated or is malformed.');
        }
        try {
            $current = CancellationRequest::fromObservation($observation);
        } catch (\InvalidArgumentException $error) {
            throw new WorkflowClaimAborted('Workflow cancellation observation is malformed.', previous: $error);
        }
        $original = $this->claimCancellation;
        if ($original !== null && ($original->requestId !== $current->requestId
            || $original->requestedAt !== $current->requestedAt
            || $original->cleanupDeadlineAt !== $current->cleanupDeadlineAt)) {
            throw new WorkflowClaimAborted('Workflow cancellation observation changed its original identity or deadline.');
        }
        $this->claimCancellation = $current;

        return $current;
    }

    /** @return array<string, string> */
    private function claimCancellationObservation(): array
    {
        $request = $this->claimCancellation;
        if ($request === null || $request->historyRefreshPageToken === null) {
            throw new WorkflowClaimAborted('Cancellation needs the Server-issued history refresh token on this claim.');
        }

        return ['request_id' => $request->requestId, 'requested_at' => $request->requestedAt,
            'cleanup_deadline_at' => $request->cleanupDeadlineAt,
            'history_refresh_page_token' => $request->historyRefreshPageToken];
    }

    /** @param array<string, mixed> $task
     *  @return list<array<string, mixed>>
     */
    private function refreshCancellationHistory(array $task): array
    {
        return $this->refreshWorkflowClaimHistory($task, $this->claimCancellationObservation()['history_refresh_page_token'], true);
    }

    /** @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    private function refreshWorkflowClaimHistory(array $task, string $token, bool $requireCancellation = false, ?RequestBudget $budget = null): array
    {
        if (trim($token) === '') {
            throw new WorkflowClaimAborted('Claim history refresh needs a nonempty Server-issued cursor.');
        }
        if (isset($task['workflow_task_turn'])) {
            $history = $this->readTrackedWorkflowHistory($this->taskWithTrackedWorkflowHistory($task), $token, $budget);
            if ($requireCancellation && !in_array(CancellationHistory::REQUEST_EVENT, array_column($history, 'event_type'), true)) {
                throw new WorkflowClaimAborted('Claim refresh must contain its canonical cancellation.');
            }

            return $history;
        }
        $seen = [];
        $history = [];
        $hasCanonicalRequest = false;
        do {
            if (isset($seen[$token])) {
                throw new WorkflowClaimAborted('Cancellation history paging repeated its opaque token.');
            }
            $seen[$token] = true;
            try {
                $page = $this->readAgainAfterOutage((string) $task['task_id'], fn (): array => $this->client->workflowTaskHistory((string) $task['task_id'],
                    (string) ($task['lease_owner'] ?? $this->workerId), (int) ($task['workflow_task_attempt'] ?? 1), $token, $budget));
            } catch (Throwable $error) {
                throw new WorkflowClaimAborted('Canonical cancellation history could not be loaded on this claim.', previous: $error);
            }
            $events = $page['history_events'] ?? null;
            if (!is_array($events) || !array_is_list($events)) {
                throw new WorkflowClaimAborted('Cancellation history page is not a list of canonical events.');
            }
            foreach ($events as $event) {
                if (!is_array($event) || array_is_list($event)) {
                    throw new WorkflowClaimAborted('Cancellation history page contains a malformed event.');
                }
                $history[] = $event;
                $hasCanonicalRequest = $hasCanonicalRequest
                    || ($event['event_type'] ?? $event['type'] ?? null) === CancellationHistory::REQUEST_EVENT;
            }
            $next = $page['next_history_page_token'] ?? null;
            if ($next !== null && !is_string($next)) {
                throw new WorkflowClaimAborted('Cancellation history page has a malformed next token.');
            }
            $token = $next ?? '';
        } while ($token !== '');
        if (!StickyWorkflowCache::startsWithWorkflowStart($history) || ($requireCancellation && !$hasCanonicalRequest)) {
            throw new WorkflowClaimAborted('Claim refresh must contain the original start and any required canonical cancellation.');
        }
        $workflowId = (string) ($task['workflow_id'] ?? '');
        $runId = (string) ($task['run_id'] ?? '');
        if ($workflowId !== '' && $runId !== '') {
            $this->stickyCache->remember($workflowId, $runId, $this->effectiveBuildId(), $history, $task);
        }

        return $history;
    }

    /** @param array<string, mixed> $task */
    private function argumentCheck(array $task): ArgumentCheck
    {
        return match ($this->changedArguments) {
            ChangedArguments::Off => ArgumentCheck::off(),
            ChangedArguments::Block => ArgumentCheck::block(),
            ChangedArguments::Warn => ArgumentCheck::warn(
                function (string $kind, string $name, int $sequence, ArgumentComparison $found) use ($task): void {
                    $run = (string) ($task['run_id'] ?? '');
                    if (isset($this->loggedChangedArguments["{$run} {$sequence}"])) {
                        return; // A run is replayed many times.
                    }
                    $this->loggedChangedArguments["{$run} {$sequence}"] = true;
                    if (count($this->loggedChangedArguments) > 10_000) {
                        array_shift($this->loggedChangedArguments);
                    }
                    $this->logger->warning(sprintf(
                        'Workflow %s, run %s: the arguments of %s "%s" (step %d) differ from the recorded ones at %s. '
                        .'The run goes on with the recorded result.',
                        (string) ($task['workflow_id'] ?? ''), $run, $kind, $name, $sequence, $found->paths(),
                    ));
                },
            ),
        };
    }

    /** @param callable(WorkflowContext, mixed ...$input): mixed $handler
     *  @param list<array<string, mixed>> $history
     *  @param list<mixed> $input
     *  @param array<string, mixed> $task
     */
    private function replayWorkflowClaim(callable $handler, array $history, array $input, array $task): ReplayResult
    {
        if ($this->claimCancellation !== null) {
            $history = $this->refreshCancellationHistory($task);
        }
        $cancellationPasses = 0;
        $lastScopeOpening = 0;
        /** @var array<string, array{claim: CancellationScopeDeliveryClaim, budget: RequestBudget, phase: string, checkpointed: bool}> $scopeClaims */
        $scopeClaims = [];
        while (true) {
            $task = $this->taskWithTrackedWorkflowHistory($task);
            $observation = $this->claimCancellation === null ? null : $this->claimCancellationObservation();
            $state = CancellationHistory::fromEvents($history, (string) ($task['run_id'] ?? ''),
                $observation === null ? null : CancellationRequest::fromObservation($observation));
            if ($state->request !== null && $state->delivery === null && !$this->enableCooperativeCancellation) {
                throw new WorkflowClaimAborted('Pending cancellation requires a negotiated capable worker.');
            }
            $this->claimDeliveredCancellationId = $state->delivery?->requestId;
            $task['cancellation_request'] = $observation;
            $this->notifyDeliveredWorkflowHistory('history', (string) ($task['task_id'] ?? ''), (int) ($task['workflow_task_attempt'] ?? 1), $history);
            $replay = null;
            try {
                $replay = $this->replayer->replay($handler, $history, $input, $this->taskQueue, $task,
                    fn (string $activityType, array $arguments, array $options): array => $this->executeLocalActivity(
                        $task, $activityType, $arguments, $options,
                    ), $this->enablePreparedLocalActivities, $this->preparedLocalActivityGroupsSupported,
                    $this->preparedLocalActivityCancellationPolicies, allowCancellationScopeAuthoring: $this->cancellationScopesEnabled(),
                    replayCommittedCancellationScopes: $this->cancellationScopesEnabled(),
                    prepareCancellationScopeDelivery: $this->cancellationScopesEnabled(),
                    allowScopedPreparedLocalActivities: $this->enableCancellationScopes && $this->enablePreparedLocalActivities,
                    allowContinueAsNewTargetBuild: $this->client->supportsContinueAsNewTargetBuild((string) ($task['lease_owner'] ?? $this->workerId)),
                    stagedPatchIds: $this->supportedPatchIds,
                    cancellationScopes: $this->cancellationScopeCapability, now: new \DateTimeImmutable(),
                    argumentCheck: $this->argumentCheck($task));
            } catch (CooperativeCancellationObserved) {
                if (($confirmed = $this->replayer->conditionClockConfirmation()) !== null) {
                    return $this->confirmBeforeClaimBoundary($task, new ReplayResult([], conditionWaitResolutionClockWaitId: $confirmed),
                        'cooperative_cancellation_refresh');
                }
                if (++$cancellationPasses > 3) {
                    throw new WorkflowClaimAborted('Cancellation replay did not converge on its canonical delivery.');
                }
                $history = $this->refreshCancellationHistory($task);
                continue;
            }
            if (($boundary = self::claimBoundary($replay)) !== null && $replay->commands === []
                && $replay->conditionWaitResolutionClockWaitId !== null) {
                return $this->confirmBeforeClaimBoundary($task, $replay, $boundary);
            }
            if ($replay->terminalFailure instanceof CooperativeCancellationObserved) {
                if ($replay->commands !== []) {
                    // Earlier local reports must commit before this claim is released.
                    return new ReplayResult($replay->commands, $replay->messageStreamCursors, $replay->messageStreamWaits,
                        conditionWaitResolutionClockWaitId: $replay->conditionWaitResolutionClockWaitId);
                }
                $history = $this->refreshCancellationHistory($task);
                continue;
            }
            if ($replay->terminalFailure instanceof WorkflowClaimAborted) {
                throw $replay->terminalFailure;
            }
            if ($replay->cancellationScopeDelivery !== null) {
                $intent = $replay->cancellationScopeDelivery;
                $key = $intent->context->scopeId;
                try {
                    if (!isset($scopeClaims[$key])) {
                        $budget = new RequestBudget(5);
                        $scopeClaims[$key] = [
                            'claim' => new CancellationScopeDeliveryClaim($this->client, (string) $task['task_id'],
                                (string) ($task['lease_owner'] ?? $this->workerId), (int) ($task['workflow_task_attempt'] ?? 1), $intent, $budget),
                            'budget' => $budget, 'phase' => 'selected', 'checkpointed' => false,
                        ];
                    }
                    $claim = $scopeClaims[$key];
                    $claim['budget']->remainingSeconds();
                    if ($claim['phase'] === 'delivered') {
                        throw new WorkflowClaimAborted('Scope replay did not consume its original canonical delivery.');
                    }
                    if ($replay->commands !== []) {
                        if ($claim['checkpointed']) {
                            throw new WorkflowClaimAborted('Scope prefix did not advance past its original canonical checkpoint.');
                        }
                        $history = $this->completionInsteadOf($task, $history, $replay, fn (): array => $this->checkpointPreparedLocalPrefix($task, $replay->commands, $intent->boundary->sequence,
                            scopePrefix: true, budget: $claim['budget'], conditionClockConfirmation: $replay->conditionWaitResolutionClockWaitId));
                        if ($history instanceof ReplayResult) {
                            return $history;
                        }
                        $scopeClaims[$key]['checkpointed'] = true;
                    } elseif ($claim['phase'] === 'selected') {
                        $receipt = $claim['claim']->prepare();
                        $history = $receipt->history;
                        $this->adoptRunCancellation($task, $history, $receipt->historyRefreshPageToken);
                        $scopeClaims[$key]['phase'] = 'prepared';
                    } else {
                        $receipt = $claim['claim']->deliver($intent);
                        $history = $receipt->history;
                        $this->adoptRunCancellation($task, $history, $receipt->historyRefreshPageToken);
                        $scopeClaims[$key]['phase'] = 'delivered';
                    }
                } catch (CancellationScopeChildCompletionPending $pending) {
                    // The scope's waited child has not closed. Its close wakes this run, and
                    // the next task delivers again from the retained preparation.
                    $this->diagnostic('worker.cancellation_scope_delivery_waiting', [
                        'task_id' => $task['task_id'] ?? null, 'scope_id' => $key, 'reason' => CancellationScopeChildCompletionPending::REASON,
                    ]);

                    return new ReplayResult([], $replay->messageStreamCursors, $replay->messageStreamWaits);
                } catch (WorkflowClaimAborted|NonDeterministicWorkflow $error) {
                    throw $error;
                } catch (Throwable $error) {
                    throw new WorkflowClaimAborted(ScopeRefusal::message('Scope delivery authority could not be proved on the original claim.', $error,
                        $scopeClaims[$key]['budget'] ?? null), previous: $error);
                }
                continue;
            }
            if ($replay->cancellationScopeOpening !== null) {
                $opening = $replay->cancellationScopeOpening;
                if ($opening->sequence <= $lastScopeOpening) {
                    throw new WorkflowClaimAborted('Scope authoring did not advance past its original canonical opening.');
                }
                try {
                    if ($replay->commands !== []) {
                        $history = $this->completionInsteadOf($task, $history, $replay, fn (): array => $this->checkpointPreparedLocalPrefix(
                            $task, $replay->commands, $opening->sequence, scopePrefix: true,
                            conditionClockConfirmation: $replay->conditionWaitResolutionClockWaitId));
                        if ($history instanceof ReplayResult) {
                            return $history;
                        }
                    } else {
                        $receipt = $this->client->openCancellationScopeOnClaim(
                            (string) $task['task_id'], (string) $task['run_id'],
                            (string) ($task['lease_owner'] ?? $this->workerId), (int) ($task['workflow_task_attempt'] ?? 1),
                            $opening->sequence, $opening->parentScopeId, $opening->shieldParent,
                        );
                        $history = $receipt->history;
                        $this->adoptRunCancellation($task, $history, $receipt->historyRefreshPageToken);
                        $lastScopeOpening = $opening->sequence;
                    }
                } catch (WorkflowClaimAborted|NonDeterministicWorkflow $error) {
                    throw $error;
                } catch (Throwable $error) {
                    throw new WorkflowClaimAborted(ScopeRefusal::message('Scope authoring authority could not be proved on the original claim.', $error), previous: $error);
                }
                continue;
            }
            if ($replay->preparedLocalActivityGroup !== null) {
                try {
                    $history = $this->completionInsteadOf($task, $history, $replay,
                        fn (): array => $this->executePreparedLocalActivityGroup($task, $history, $replay));
                    if ($history instanceof ReplayResult) {
                        return $history;
                    }
                } catch (CooperativeCancellationObserved) {
                    $history = $this->refreshCancellationHistory($task);
                }
                $cancellationPasses = 0;
                continue;
            }
            if ($replay->preparedLocalActivity !== null) {
                try {
                    $history = $this->completionInsteadOf($task, $history, $replay,
                        fn (): array => $this->executePreparedLocalActivity($task, $history, $replay));
                    if ($history instanceof ReplayResult) {
                        return $history;
                    }
                } catch (ScopedActivityCancellationObserved $error) {
                    if (!$this->cancellationScopesEnabled() || $error->historyRefreshPageToken === null
                        || trim($error->historyRefreshPageToken) === '') {
                        throw new WorkflowClaimAborted('Scoped local stop lacks canonical scope replay authority.', previous: $error);
                    }
                    // The runner has already joined and acknowledged this attempt.
                    // Retain the hosting claim and replay the canonical scope boundary.
                    $history = $this->refreshWorkflowClaimHistory($task, $error->historyRefreshPageToken);
                    $this->adoptRunCancellation($task, $history, $error->historyRefreshPageToken);
                } catch (CooperativeCancellationObserved) {
                    $history = $this->refreshCancellationHistory($task);
                }
                $cancellationPasses = 0;
                continue;
            }
            $intent = $replay->cancellationDelivery;
            if ($intent === null || $replay->commands !== []) {
                return $replay;
            }
            $this->claimCancellationObservation();
            if (++$cancellationPasses > 3) {
                throw new WorkflowClaimAborted('Cancellation replay did not converge on its canonical delivery.');
            }
            $deliveryError = null;
            try {
                $this->deliverCancellationOrDeferClaim($task, $intent);
            } catch (WorkflowClaimRevoked|WorkflowClaimDeferred $error) {
                throw $error;
            } catch (Throwable $error) {
                $deliveryError = $error;
            }
            $history = $this->refreshCancellationHistory($task);
            $committed = CancellationHistory::fromEvents($history, (string) ($task['run_id'] ?? ''),
                CancellationRequest::fromObservation($this->claimCancellationObservation()));
            if ($committed->delivery != $intent) {
                throw new WorkflowClaimAborted(self::undeliveredCancellation($deliveryError), previous: $deliveryError);
            }
        }

    }

    private static function undeliveredCancellation(?Throwable $error): string
    {
        if ($error instanceof ServerException && $error->reason === 'cancellation_delivery_boundary_not_available') {
            return 'This Server can\'t cancel a workflow that waits for a condition or a child workflow in all() or select(). '
                .'The run closes without its cleanup when its cleanup time is over.';
        }
        $message = 'The history doesn\'t show that the cancellation arrived.';

        return $error === null ? $message : ScopeRefusal::message($message, $error);
    }

    /**
     * Keep the run's cancellation that this claim's reloaded history shows. It can be requested while the
     * claim settles a scope, so the poll didn't name it. The root delivery then uses the cursor that the
     * Server issued with that answer, for this same claim (sdk-php#820).
     *
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     */
    private function adoptRunCancellation(array $task, array $history, string $historyRefreshPageToken): void
    {
        $request = CancellationHistory::fromEvents($history, (string) $task['run_id'], $this->claimCancellation)->request;
        if ($request !== null) {
            $this->claimCancellation = $request->withHistoryRefreshPageToken($historyRefreshPageToken);
        }
    }

    /**
     * The mid-claim boundary this replay pass stops at, if any: a cooperative
     * cancellation refresh, a scope delivery, a scope opening, a prepared local
     * activity or group, or a root cancellation delivery.
     */
    private static function claimBoundary(ReplayResult $replay): ?string
    {
        return match (true) {
            $replay->terminalFailure instanceof CooperativeCancellationObserved => 'cooperative_cancellation_refresh',
            $replay->cancellationScopeDelivery !== null => 'cancellation_scope_delivery',
            $replay->cancellationScopeOpening !== null => 'cancellation_scope_opening',
            $replay->preparedLocalActivityGroup !== null => 'prepared_local_activity_group',
            $replay->preparedLocalActivity !== null => 'prepared_local_activity',
            $replay->cancellationDelivery !== null => 'cancellation_delivery',
            default => null,
        };
    }

    /**
     * A claim that confirmed a marked wait and has no commands yet settles the
     * wait with a bare confirmation before any mid-claim boundary. A boundary
     * written first would commit the wait's continuation without it, so no
     * later pass could confirm (.github#525). The next claim replays the
     * settled wait and reaches the boundary again.
     *
     * @param array<string, mixed> $task
     */
    private function confirmBeforeClaimBoundary(array $task, ReplayResult $replay, string $boundary): ReplayResult
    {
        $this->diagnostic('worker.condition_wait_resolution_clock_confirmed_before_boundary', [
            'task_id' => $task['task_id'] ?? null, 'boundary' => $boundary,
            'condition_wait_id' => $replay->conditionWaitResolutionClockWaitId,
        ], 'info');

        return new ReplayResult([], $replay->messageStreamCursors, $replay->messageStreamWaits,
            conditionWaitResolutionClockWaitId: $replay->conditionWaitResolutionClockWaitId);
    }

    /**
     * Run a retained-claim operation, or complete the task with its commands so
     * far and the confirmation when Core requires completion first (.github#525).
     *
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     * @param callable(): list<array<string, mixed>> $operation
     * @return list<array<string, mixed>>|ReplayResult
     */
    private function completionInsteadOf(array $task, array $history, ReplayResult $replay, callable $operation): array|ReplayResult
    {
        $requested = array_column(array_filter($replay->commands,
            static fn (array $command): bool => $command['type'] === 'request_scope_cancellation'), 'scope_id');
        if ($requested !== []) {
            // Only a completion can carry a scope's request. The Server then creates the task that delivers it (sdk-php#823).
            foreach ($history as $event) {
                if (($event['event_type'] ?? $event['type'] ?? null) === 'CancellationScopeRequested') {
                    $requested = array_diff($requested, [$event['payload']['scope_id'] ?? null]);
                }
            }
            if ($requested === []) {
                // It creates none for a scope that already has a request, and the run would wait forever.
                throw new WorkflowClaimAborted('cancellation_scope_repeated_request: the workflow cancelled a scope again and then opened a scope '
                    .'or started a local activity in the same workflow task. Remove the second cancel(), or run an activity after it.');
            }

            return new ReplayResult($replay->commands, $replay->messageStreamCursors, $replay->messageStreamWaits,
                conditionWaitResolutionClockWaitId: $replay->conditionWaitResolutionClockWaitId);
        }
        try {
            return $operation();
        } catch (ConditionClockCompletionRequired $required) {
            $this->diagnostic('worker.condition_wait_resolution_clock_completion_required', [
                'task_id' => $task['task_id'] ?? null, 'reason' => ConditionClockCompletionRequired::REASON,
                'condition_wait_id' => $replay->conditionWaitResolutionClockWaitId, 'message' => $required->getMessage(),
            ], 'info');

            return new ReplayResult($replay->commands, $replay->messageStreamCursors, $replay->messageStreamWaits,
                conditionWaitResolutionClockWaitId: $replay->conditionWaitResolutionClockWaitId);
        } catch (ServerException $error) {
            // The Server takes no scope checkpoint once the run's cancellation is requested. The
            // ordinary completion records the prefix, and the next task delivers the cancellation.
            if ($error->status !== 409 || $error->reason !== 'cancellation_requested' || $replay->commands === []) {
                throw $error;
            }

            return new ReplayResult($replay->commands, $replay->messageStreamCursors, $replay->messageStreamWaits,
                conditionWaitResolutionClockWaitId: $replay->conditionWaitResolutionClockWaitId);
        }
    }

    /** @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private function executePreparedLocalActivityGroup(array $task, array $history, ReplayResult $replay): array
    {
        $group = $replay->preparedLocalActivityGroup ?? throw new \LogicException('Missing prepared local group.');
        if (!$this->preparedLocalActivityGroupsSupported) {
            throw new WorkflowClaimAborted('Prepared local group execution lacks its negotiated capability.');
        }
        $taskId = (string) $task['task_id'];
        $runId = (string) $task['run_id'];
        $owner = (string) ($task['lease_owner'] ?? $this->workerId);
        $epoch = (int) ($task['workflow_task_attempt'] ?? 1);
        $members = [];
        $executionStarted = false;
        try {
            if ($replay->commands !== []) {
                return $this->checkpointPreparedLocalPrefix($task, $replay->commands, $group->baseSequence);
            }
            if (!$group->committed) {
                $this->assertChildWorkflowIdsAvailable($group->commands);
                $checkpointId = PreparedLocalCheckpointId::for($taskId, $owner, $epoch, $group->baseSequence, $group->commands);
                $receipt = self::clockGuarded(fn (): array => $this->client->preparedLocalActivityOperation($taskId, $owner, $epoch, 'checkpoint-group', [
                    'checkpoint_id' => $checkpointId, 'start_sequence' => $group->baseSequence, 'commands' => $group->commands,
                ]));
                if (($receipt['checkpointed'] ?? null) !== true || !is_bool($receipt['duplicate'] ?? null)
                    || ($receipt['checkpoint_id'] ?? null) !== $checkpointId
                    || ($receipt['task_id'] ?? null) !== $taskId || ($receipt['workflow_run_id'] ?? null) !== $runId
                    || ($receipt['workflow_task_attempt'] ?? null) !== $epoch || ($receipt['lease_owner'] ?? null) !== $owner
                    || ($receipt['start_sequence'] ?? null) !== $group->baseSequence
                    || ($receipt['next_sequence'] ?? null) !== $group->baseSequence + $group->size
                    || !array_key_exists('reason', $receipt) || $receipt['reason'] !== null
                    || !is_array($receipt['local_activities'] ?? null) || !array_is_list($receipt['local_activities'])
                    || count($receipt['local_activities']) !== count($group->calls)) {
                    throw new WorkflowClaimAborted('Prepared local group lacks its complete original retained-claim receipt.');
                }
                $identities = [];
                foreach ($group->calls as $index => $call) {
                    $member = $receipt['local_activities'][$index];
                    if (!is_array($member) || ($member['sequence'] ?? null) !== $call->sequence
                        || !is_string($member['activity_execution_id'] ?? null) || trim($member['activity_execution_id']) === ''
                        || isset($identities[$member['activity_execution_id']])) {
                        throw new WorkflowClaimAborted('Prepared local group receipt changes its authored local members.');
                    }
                    $identities[$member['activity_execution_id']] = true;
                }
                // Validate complete canonical history on the next replay before
                // preparing even the first application callback.
                return $this->refreshPreparedLocalHistory($task, $receipt);
            }
            foreach ($group->calls as $call) {
                if ($call->recover) {
                    return $this->executePreparedLocalActivity($task, $history, new ReplayResult([], preparedLocalActivity: $call));
                }
            }
            foreach ($group->calls as $call) {
                $members[] = $this->prepareLocalCallback($task, $call);
            }
            $executionStarted = true;
            $receipts = PreparedLocalActivityRunner::executeGroup($members);

            return $this->refreshPreparedLocalHistory($task, end($receipts));
        } catch (\DurableWorkflow\Exception\ServerException $error) {
            if ($error->reason === 'cancellation_requested') {
                if (!$this->renewWorkflowTaskLease($taskId, $owner, $epoch) || $this->claimCancellation === null) {
                    throw new WorkflowClaimRevoked('local_admission_cancelled', 'Group admission was cancelled without a current workflow observation.');
                }
                if (!$executionStarted) {
                    foreach ($members as $member) {
                        $member['runner']->acknowledgeUnstartedCancellation();
                    }
                }
                throw new CooperativeCancellationObserved('Cancellation was accepted before the whole group could start.');
            }
            throw new WorkflowClaimRevoked($error->reason ?? 'prepared_local_group_unknown',
                'Prepared group authority or outcome is unknown. Leave the claim for durable recovery.', previous: $error);
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (Throwable $error) {
            throw new WorkflowClaimRevoked('invalid_prepared_local_group_receipt',
                'Prepared group authority could not be validated. Leave the claim for durable recovery.', previous: $error);
        }
    }

    /** @param array<string, mixed> $task
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    private function checkpointPreparedLocalPrefix(
        array $task,
        array $commands,
        int $nextSequence,
        bool $scopePrefix = false,
        ?RequestBudget $budget = null,
        ?string $conditionClockConfirmation = null,
    ): array {
        $this->assertWorkflowMemoUpdatesAvailable($commands);
        foreach ($commands as $command) {
            if (!in_array($command['type'] ?? null, ['record_side_effect', 'record_version_marker', 'upsert_memo', 'upsert_search_attributes'], true)) {
                throw new WorkflowClaimAborted('Prepared local prefix contains an unsupported retained-claim command.');
            }
        }
        $taskId = (string) $task['task_id'];
        $owner = (string) ($task['lease_owner'] ?? $this->workerId);
        $epoch = (int) ($task['workflow_task_attempt'] ?? 1);
        $this->assertChildWorkflowIdsAvailable($commands);
        $start = $nextSequence - count($commands);
        $checkpointId = PreparedLocalCheckpointId::for($taskId, $owner, $epoch, $start, $commands);
        $body = ['checkpoint_id' => $checkpointId, 'start_sequence' => $start, 'commands' => $commands];
        if ($scopePrefix && $conditionClockConfirmation !== null) {
            // Native's retained scope prefix is the first write after the wait, so it
            // carries the confirmation; the refreshed history then records the wait.
            $body[ConditionWaitResolutionClock::WAIT_FIELD] = $conditionClockConfirmation;
        }
        $budget = $scopePrefix ? ($budget ?? new RequestBudget(5)) : null;
        try {
            $receipt = self::clockGuarded(fn (): array => $scopePrefix
                ? $this->client->cancellationScopeOperation($taskId, $owner, $epoch, 'checkpoint', $body, $budget)
                : $this->client->preparedLocalActivityOperation($taskId, $owner, $epoch, 'checkpoint', $body));
        } catch (ServerException $error) {
            if (!$scopePrefix || (!$error->isTransientConnectionFailure() && !$error->isTransientUpstreamFailure())) {
                throw $error;
            }
            $budget->remainingSeconds();
            $receipt = self::clockGuarded(fn (): array
                => $this->client->cancellationScopeOperation($taskId, $owner, $epoch, 'checkpoint', $body, $budget));
        }
        if (($receipt['checkpointed'] ?? null) !== true || !is_bool($receipt['duplicate'] ?? null)
            || ($receipt['checkpoint_id'] ?? null) !== $checkpointId
            || ($receipt['task_id'] ?? null) !== $taskId || ($receipt['workflow_run_id'] ?? null) !== (string) $task['run_id']
            || ($receipt['workflow_task_attempt'] ?? null) !== $epoch || ($receipt['lease_owner'] ?? null) !== $owner
            || ($receipt['start_sequence'] ?? null) !== $start || ($receipt['next_sequence'] ?? null) !== $nextSequence
            || !array_key_exists('reason', $receipt) || $receipt['reason'] !== null) {
            throw new WorkflowClaimAborted('Prepared local prefix lacks its original retained-claim receipt.');
        }

        if (!$scopePrefix) {
            return $this->refreshPreparedLocalHistory($task, $receipt);
        }
        $token = $receipt['history_refresh_page_token'] ?? null;
        if (!is_string($token) || trim($token) === '') {
            throw new WorkflowClaimAborted('Scope prefix lacks its original canonical history cursor.');
        }
        $history = $this->refreshWorkflowClaimHistory($task, $token, budget: $budget);
        $expected = [];
        foreach ($commands as $offset => $command) {
            $expected[$start + $offset] = match ($command['type']) {
                'record_side_effect' => 'SideEffectRecorded', 'record_version_marker' => 'VersionMarkerRecorded',
                'upsert_memo' => 'MemoUpserted', 'upsert_search_attributes' => 'SearchAttributesUpserted',
            };
        }
        foreach ($history as $event) {
            $sequence = $event['payload']['sequence'] ?? null;
            if (is_int($sequence) && ($expected[$sequence] ?? null) === ($event['event_type'] ?? $event['type'] ?? null)) {
                unset($expected[$sequence]);
            }
        }
        if ($expected !== []) {
            throw new WorkflowClaimAborted('Scope prefix commands are absent from the original canonical history.');
        }
        $budget->remainingSeconds();

        return $history;
    }

    /** @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private function executePreparedLocalActivity(array $task, array $history, ReplayResult $replay): array
    {
        $call = $replay->preparedLocalActivity ?? throw new \LogicException('Missing prepared local call.');
        $taskId = (string) $task['task_id'];
        $runId = (string) $task['run_id'];
        $owner = (string) ($task['lease_owner'] ?? $this->workerId);
        $epoch = (int) ($task['workflow_task_attempt'] ?? 1);
        try {
            if ($replay->commands !== []) {
                return $this->checkpointPreparedLocalPrefix($task, $replay->commands, $call->sequence);
            }
            $descriptor = $call->descriptor($this->client->payloadCodec());
            if ($call->recover) {
                $original = null;
                foreach ($history as $event) {
                    if (($event['event_type'] ?? $event['type'] ?? null) === 'ActivityStarted'
                        && ($event['payload']['sequence'] ?? null) === $call->sequence) {
                        $original = $event['payload'];
                    }
                }
                $receipt = self::clockGuarded(fn (): array => $this->client->preparedLocalActivityOperation($taskId, $owner, $epoch, 'recover', [
                    'sequence' => $call->sequence, 'descriptor' => $descriptor,
                ]));
                $kind = $receipt['event_type'] ?? null;
                if (($receipt['recovered'] ?? null) !== true || !is_bool($receipt['duplicate'] ?? null)
                    || !array_key_exists('reason', $receipt) || $receipt['reason'] !== null
                    || ($receipt['workflow_task_id'] ?? null) !== $taskId
                    || $original === null
                    || !is_string($receipt['activity_execution_id'] ?? null) || trim($receipt['activity_execution_id']) === ''
                    || !is_string($receipt['activity_attempt_id'] ?? null) || trim($receipt['activity_attempt_id']) === ''
                    || $receipt['activity_execution_id'] !== ($original['activity_execution_id'] ?? null)
                    || $receipt['activity_attempt_id'] !== ($original['activity_attempt_id'] ?? null)
                    || ($receipt['callback_stop_state'] ?? null) !== 'unknown'
                    || !in_array($kind, ['ActivityRetryScheduled', 'ActivityFailed', 'ActivityTimedOut'], true)
                    || ($receipt['claim_released'] ?? null) !== ($kind === 'ActivityRetryScheduled')
                    || !is_array($receipt['created_task_ids'] ?? null) || !array_is_list($receipt['created_task_ids'])
                    || count($receipt['created_task_ids']) !== ($kind === 'ActivityRetryScheduled' ? 1 : 0)
                    || !is_string($receipt['event_id'] ?? null) || trim($receipt['event_id']) === '') {
                    throw new WorkflowClaimAborted('Prepared local recovery lacks a canonical unknown-stop receipt.');
                }
                foreach ($receipt['created_task_ids'] as $createdTask) {
                    if (!is_string($createdTask) || trim($createdTask) === '') {
                        throw new WorkflowClaimAborted('Prepared local recovery has an invalid durable retry task identity.');
                    }
                }
                if ($receipt['claim_released']) {
                    throw new WorkflowClaimDeferred('Native scheduled the prepared local retry and released this workflow claim.');
                }
                $refreshed = $this->refreshPreparedLocalHistory($task, $receipt);
                $event = null;
                foreach ($refreshed as $candidate) {
                    if (($candidate['id'] ?? null) === $receipt['event_id']) {
                        $event = $candidate;
                        break;
                    }
                }
                if ($event === null || ($event['event_type'] ?? $event['type'] ?? null) !== $kind
                    || ($event['payload']['sequence'] ?? null) !== $call->sequence
                    || ($event['payload']['activity_execution_id'] ?? null) !== $receipt['activity_execution_id']
                    || ($event['payload']['activity_attempt_id'] ?? null) !== $receipt['activity_attempt_id']
                    || ($event['payload']['local_recovery']['workflow_task_id'] ?? null) !== $taskId
                    || ($event['payload']['local_recovery']['workflow_task_attempt'] ?? null) !== $epoch
                    || ($event['payload']['local_recovery']['lease_owner'] ?? null) !== $owner
                    || ($event['payload']['local_recovery']['callback_stop_state'] ?? null) !== 'unknown') {
                    throw new WorkflowClaimAborted('Prepared recovery is absent from this claim\'s canonical history.');
                }

                return $refreshed;
            }
            $member = $this->prepareLocalCallback($task, $call);
            $outcome = $member['runner']->execute($member['callback']);
            if ($outcome['claim_released']) {
                throw new WorkflowClaimDeferred('Native scheduled the prepared local retry and released this workflow claim.');
            }

            return $this->refreshPreparedLocalHistory($task, $outcome);
        } catch (\DurableWorkflow\Exception\ServerException $error) {
            if ($error->reason === 'cancellation_requested') {
                if (!$this->renewWorkflowTaskLease($taskId, $owner, $epoch) || $this->claimCancellation === null) {
                    throw new WorkflowClaimRevoked('local_admission_cancelled', 'Local admission was cancelled without a current workflow observation.');
                }
                throw new CooperativeCancellationObserved('Cancellation was accepted before the local callback was admitted.');
            }
            throw new WorkflowClaimRevoked($error->reason ?? 'prepared_local_outcome_unknown',
                'Prepared local operation has an unknown or refused outcome. Leave its original claim for durable recovery.', previous: $error);
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (Throwable $error) {
            throw new WorkflowClaimRevoked('invalid_prepared_local_receipt',
                'Prepared local authority could not be validated. Leave its original claim for durable recovery.', previous: $error);
        }
    }

    /** @param array<string, mixed> $task
     * @param array<string, mixed> $receipt
     * @return list<array<string, mixed>>
     */
    private function refreshPreparedLocalHistory(array $task, array $receipt): array
    {
        $token = $receipt['history_refresh_page_token'] ?? null;
        if (!is_string($token) || trim($token) === '') {
            throw new WorkflowClaimAborted('Prepared local operation lacks a Server-issued canonical history cursor.');
        }

        return $this->refreshWorkflowClaimHistory($task, $token);
    }

    /** @param array<string, mixed> $task
     * @return array{runner: PreparedLocalActivityRunner, callback: \Closure}
     */
    private function prepareLocalCallback(array $task, PreparedLocalActivityCall $call): array
    {
        $taskId = (string) $task['task_id'];
        $runId = (string) $task['run_id'];
        $owner = (string) ($task['lease_owner'] ?? $this->workerId);
        $epoch = (int) ($task['workflow_task_attempt'] ?? 1);
        $descriptor = $call->descriptor($this->client->payloadCodec());
        $nonce = hash('sha256', json_encode([$taskId, $runId, $owner, $epoch, $call->sequence], JSON_THROW_ON_ERROR));
        $started = hrtime(true) / 1e9;
        $receipt = self::clockGuarded(fn (): array => $this->client->preparedLocalActivityOperation($taskId, $owner, $epoch, 'prepare', [
            'sequence' => $call->sequence, 'worker_attempt_id' => $nonce, 'descriptor' => $descriptor,
        ]));
        $attempt = PreparedLocalActivityAttempt::fromPreparation($receipt, $taskId, $runId, $owner, $epoch, $nonce,
            $call->command->attributes['heartbeat_timeout'] ?? null, $call->cleanupSnapshot(),
            $call->command->attributes['cancellation_scope_id'] ?? 'root');
        $activityType = (string) $call->command->attributes['activity_type'];
        $handler = $this->activities[$activityType] ?? null;
        $arguments = $call->command->attributes['arguments_value'];
        $runner = new PreparedLocalActivityRunner($this->client, $attempt, $receipt, $started,
            fn (): bool => $this->shutdownRequested,
            function (array $observation): void { $this->observeClaimCancellation($observation); },
            function (int $relay, int $callback) use ($taskId, $attempt, $activityType): void {
                $this->diagnostic('worker.activity_process_started', [
                    'task_id' => $taskId, 'activity_execution_id' => $attempt->executionId,
                    'activity_attempt_id' => $attempt->attemptId, 'activity_type' => $activityType,
                    'relay_pid' => $relay, 'callback_pid' => $callback, 'local' => true, 'prepared' => true,
                ]);
            },
            function (RequestBudget $budget): void { $this->heartbeatIfDue($budget); },
        );
        $callback = function (\Closure $heartbeat) use ($handler, $attempt, $activityType, $arguments, $task): mixed {
            if ($handler === null) {
                throw new InvalidLocalActivityReport('No local activity handler is registered for '.$activityType.'.');
            }
            return $this->invokeActivity($handler, new ActivityContext($this->client, $attempt->taskId, $attempt->attemptId,
                $attempt->leaseOwner, $activityType, $attempt->attemptNumber, localHeartbeat: $heartbeat,
                taskMetadata: ['workflow_instance_id' => $task['workflow_id'] ?? null, 'workflow_run_id' => $task['run_id'] ?? null,
                    'activity_execution_id' => $attempt->executionId]), $arguments,
                ['activity_id' => $attempt->executionId] + ExecutionTelemetry::taskFields($task, $this->client->namespace, $this->taskQueue), true);
        };

        return ['runner' => $runner, 'callback' => $callback];
    }

    /** @param array<string, mixed> $task */
    private function deliverCancellationOrDeferClaim(array $task, CancellationDelivery $intent): void
    {
        $taskId = (string) $task['task_id'];
        $owner = (string) ($task['lease_owner'] ?? $this->workerId);
        $attempt = (int) ($task['workflow_task_attempt'] ?? 1);
        if ($this->shutdownRequested) {
            throw new WorkflowClaimRevoked('worker_shutdown', 'Worker stopped before cancellation delivery.');
        }
        $this->assertCancellationDeadline();
        try {
            $response = $this->client->deliverWorkflowCancellation($taskId, $owner, $attempt, $intent);
        } catch (Throwable $error) {
            if ($this->isTaskAuthorityLost('workflow', $taskId, $error, $attempt)) {
                throw new WorkflowClaimRevoked('terminal_task_fence', 'Workflow claim has closed.', previous: $error);
            }
            throw $error;
        }
        $this->assertCancellationDeadline();
        if (($response['delivered'] ?? null) === false) {
            // Client validation requires an explicit acknowledgement of claim release.
            throw new WorkflowClaimDeferred('Server released this claim until cancellation acknowledgments resolve.');
        }
    }

    /** @param array<string, mixed> $poll */
    private function rememberWorkflowMemoCapability(array $poll): void
    {
        $capabilities = $poll['server_capabilities'] ?? null;
        $memo = is_array($capabilities) ? ($capabilities['workflow_memo_updates'] ?? null) : null;
        $supportedCommands = is_array($capabilities)
            ? ($capabilities['supported_workflow_task_commands'] ?? null)
            : null;
        $this->workflowMemoCapability = [
            'supported' => is_array($memo)
                && ($memo['supported'] ?? null) === true
                && is_array($supportedCommands)
                && in_array('upsert_memo', $supportedCommands, true),
        ];
    }

    /** @param list<array<string, mixed>> $commands */
    private function assertWorkflowMemoUpdatesAvailable(array $commands): void
    {
        $usesMemo = false;
        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'upsert_memo') {
                $usesMemo = true;
                break;
            }
        }
        if (!$usesMemo || ($this->workflowMemoCapability['supported'] ?? null) === true) {
            return;
        }

        throw new \RuntimeException(
            'workflow_memo_updates_unavailable: the connected runtime did not advertise workflow memo update support.',
        );
    }

    /** @param list<array<string, mixed>> $commands */
    private function assertServiceOperationsAvailable(array $commands): void
    {
        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'start_service_operation' && !$this->serviceOperationsSupported) {
                throw new WorkflowClaimAborted(
                    'service_operations_unavailable: the connected runtime did not advertise start_service_operation support.',
                );
            }
        }
    }

    /**
     * A runtime without the capability ignores the unknown await field and
     * would start the child without the parent turn startChildWorkflow() waits
     * for, so the claim is abandoned before anything is submitted.
     *
     * @param list<array<string, mixed>> $commands
     */
    private function assertChildStartTurnAvailable(array $commands): void
    {
        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'start_child_workflow' && ($command['await'] ?? null) === 'started'
                && !$this->childStartTurnSupported) {
                throw new WorkflowClaimAborted(
                    'child_workflow_start_turn_unavailable: startChildWorkflow() needs a runtime that advertises child_workflow_start_turn.',
                );
            }
        }
    }

    /** @param list<array<string, mixed>> $commands */
    private function assertChildWorkflowIdsAvailable(array $commands): void
    {
        if ($this->childWorkflowIdSupported) {
            return;
        }

        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'start_child_workflow' && array_key_exists('workflow_id', $command)) {
                throw new WorkflowClaimAborted(
                    'child_workflow_explicit_id_unavailable: the runtime did not advertise support for a requested child workflow_id.',
                );
            }
        }
    }

    /**
     * A runtime without the capability refuses the command and fails the task,
     * so the claim is abandoned before anything is submitted. A replayed
     * signal is never sent again, so only a new signal needs the capability.
     *
     * @param list<array<string, mixed>> $commands
     */
    private function assertSignalExternalWorkflowAvailable(array $commands): void
    {
        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'signal_external_workflow' && !$this->signalExternalWorkflowSupported) {
                throw new WorkflowClaimAborted(
                    'signal_external_workflow_unavailable: signalExternalWorkflow() needs a runtime that advertises signal_external_workflow.',
                );
            }
        }
    }

    /**
     * A Server without cancellation_scopes v1 refuses a scoped child and the request command
     * (sdk-php#702). Refuse them here, before anything is recorded.
     *
     * @param list<array<string, mixed>> $commands
     */
    private function assertCancellationScopeCommandsAvailable(array $commands): void
    {
        if ($this->cancellationScopeCapability !== null) {
            return;
        }
        foreach ($commands as $command) {
            $type = $command['type'] ?? null;
            if ($type === CancellationScopeCapability::REQUEST_COMMAND
                || ($type === 'start_child_workflow' && ($command['cancellation_scope_id'] ?? 'root') !== 'root')) {
                throw new WorkflowClaimAborted('cancellation_scope_execution_not_supported: '.($type === 'start_child_workflow'
                    ? 'a child workflow joins a cancellation scope' : 'cancelling a scope works')
                    .' only on a Server that advertises cancellation_scopes version 1.');
            }
        }
    }

    /** @param list<array<string, mixed>> $commands */
    private function assertCancellationPoliciesAvailable(array $commands): void
    {
        if ($this->enableCooperativeCancellation) {
            return;
        }
        foreach ($commands as $command) {
            if (($command['type'] ?? null) === 'schedule_activity' && array_key_exists('cancellation_policy', $command)) {
                throw new WorkflowClaimAborted(
                    "activity_cancellation_policy_not_supported: PHP worker {$this->workerId} must enable cooperative cancellation with worker protocol "
                    .Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL.' and a compatible Server/Native backend.',
                );
            }
            if (($command['type'] ?? null) === 'start_child_workflow'
                && (($command['parent_close_policy'] ?? null) === 'request_cancellation'
                    || in_array($command['cancellation_policy'] ?? null, ['try_cancel', 'wait_cancellation_completed'], true))) {
                throw new WorkflowClaimAborted(
                    "child_cancellation_policy_not_supported: PHP worker {$this->workerId} must enable cooperative cancellation with worker protocol "
                    .Version::COOPERATIVE_CANCELLATION_MINIMUM_WORKER_PROTOCOL.' and a compatible Server/Native backend.',
                );
            }
        }
    }

    /** @param array<string, mixed> $response */
    private function matchesWorkflowTaskLeaseFence(
        array $response,
        string $taskId,
        string $leaseOwner,
        int $taskAttempt,
    ): bool {
        return ($response['task_id'] ?? null) === $taskId
            && ($response['lease_owner'] ?? null) === $leaseOwner
            && ($response['workflow_task_attempt'] ?? null) === $taskAttempt;
    }

    /** @param array<string, mixed> $response */
    private function isTransientWorkflowTaskLeaseRefusal(array $response): bool
    {
        if (($response['renewed'] ?? null) !== false || ($response['retryable'] ?? null) !== true) {
            return false;
        }

        $reason = $response['reason'] ?? null;
        if (!is_string($reason) || $reason === '') {
            return false;
        }

        if (array_key_exists('retry_after_seconds', $response)
            && (!is_int($response['retry_after_seconds']) || $response['retry_after_seconds'] < 0)) {
            return false;
        }

        if ($reason === 'backend_lock_pressure') {
            return isset($response['retry_after_seconds']) && $response['retry_after_seconds'] > 0;
        }

        return true;
    }

    /** @param array<string, mixed> $response */
    private function workflowTaskLeaseResponseFailure(string $fallbackMessage, array $response): ServerException
    {
        $message = $response['message'] ?? $response['error'] ?? $fallbackMessage;
        $reason = $response['reason'] ?? null;

        return new ServerException(
            is_string($message) && $message !== '' ? $message : $fallbackMessage,
            200,
            is_string($reason) && $reason !== '' ? $reason : 'invalid_workflow_task_lease_response',
            $response,
        );
    }

    /** @param array<string, mixed> $task */
    private function executeActivityTask(array $task): void
    {
        $taskId = (string) ($task['task_id'] ?? '');
        $attemptId = (string) ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? '');
        $leaseOwner = (string) ($task['lease_owner'] ?? $this->workerId);
        $activityType = (string) ($task['activity_type'] ?? '');
        $callbackStopped = false;
        $callbackStarted = false;
        $resultComputed = false;
        $this->endedActivity = null;
        $this->endedActivityRefused = $this->endedActivityReported = false;
        $this->continuationV2OutcomeUnknown = false;
        $heartbeatResume = $this->polledActivityHeartbeatResume ?? ActivityHeartbeatResume::unavailable();
        $this->polledActivityHeartbeatResume = null;
        try {
            $this->trackWorkerSessionFromTask($task);
            // A malformed negotiated checkpoint fails this attempt before its handler runs.
            $heartbeatResume = $heartbeatResume->forClaim($task);
            $handler = $this->activities[$activityType] ?? null;
            if ($handler === null) {
                throw new \RuntimeException("No activity handler is registered for {$activityType}.");
            }
            $context = new ActivityContext(
                $this->client,
                $taskId,
                $attemptId,
                $leaseOwner,
                $activityType,
                (int) ($task['attempt_number'] ?? 1),
                heartbeatRequest: fn (array $details): array => $this->retryStorageAdmission(
                    'activity_heartbeat',
                    fn (): array => $this->client->heartbeatActivityTask($taskId, $attemptId, $leaseOwner, $details),
                ),
                taskMetadata: $task,
                heartbeatResume: $heartbeatResume,
            );
            $arguments = $this->decodeArguments($task['arguments'] ?? null, 'activity_input');
            $this->activityLeaseProcess?->check();
            $callbackStarted = true;
            if ($this->enableCooperativeCancellation) {
                $nextObservation = 0.0;
                $unanswered = 0;
                $authorityUntil = null;
                $check = function (bool $force) use ($task, $taskId, $attemptId, &$nextObservation, &$unanswered, &$authorityUntil): void {
                    $this->assertActivityMayFinish();
                    $due = hrtime(true) / 1e9 >= $nextObservation;
                    if ($unanswered > 0) {
                        // The Server can't be asked, so only the lease already granted decides.
                        $this->assertActivityLeaseLasts($authorityUntil);
                    }
                    if (!$due && (!$force || $unanswered > 0)) {
                        return;
                    }
                    try {
                        $authorityUntil = $this->assertRemoteActivityClaimActive($task);
                        $nextObservation = hrtime(true) / 1e9 + 1;
                        $unanswered = 0;
                    } catch (WorkflowClaimAborted $error) {
                        $cause = $error->getPrevious();
                        if ($cause === null || !TransientFailure::is($cause)) {
                            throw $error;
                        }
                        // No answer is not a stop (sdk-php#773). The callback keeps running while its
                        // lease certainly lasts, and the Server is asked again after a delay.
                        $this->assertActivityLeaseLasts($authorityUntil);
                        $delay = TransientFailure::delay(++$unanswered, TransientFailure::retryAfterSeconds($cause, $this->now()));
                        $nextObservation = hrtime(true) / 1e9 + min($delay, self::ACTIVITY_OBSERVATION_RETRY_SECONDS);
                        if ($unanswered === 1) {
                            $this->diagnostic('worker.activity_observation_unanswered', [
                                'task_id' => $taskId, 'activity_attempt_id' => $attemptId, 'exception' => $cause], 'warning');
                        }
                    }
                };
                $result = (new CooperativeActivityExecutor($this->client->payloadCodec()))->execute(
                    function (\Closure $heartbeat) use ($handler, $taskId, $attemptId, $leaseOwner, $activityType, $task, $arguments, $heartbeatResume): mixed {
                        $callbackContext = new ActivityContext($this->client, $taskId, $attemptId, $leaseOwner,
                            $activityType, (int) ($task['attempt_number'] ?? 1), localHeartbeat: $heartbeat,
                            taskMetadata: $task, heartbeatResume: $heartbeatResume);

                        return $this->invokeActivity($handler, $callbackContext, $arguments,
                            ExecutionTelemetry::taskFields($task, $this->client->namespace, $this->taskQueue), authorizedTask: $task);
                    },
                    function (array $details) use ($taskId, $attemptId, $leaseOwner): array {
                        try {
                            // Repeated through a transient Server outage like the
                            // inline heartbeat (cloud#752). Each copy carries the
                            // original attempt and lease: the bound activity lease
                            // checks it before sending, and the retry stops on
                            // shutdown, the cancellation deadline, a definitive
                            // refusal or its bounded attempts.
                            $reply = $this->retryStorageAdmission('activity_heartbeat', fn (): array =>
                                $this->client->heartbeatActivityTask($taskId, $attemptId, $leaseOwner, $details));
                            if (($reply['task_id'] ?? null) !== $taskId
                                || ($reply['activity_attempt_id'] ?? null) !== $attemptId
                                || ($reply['lease_owner'] ?? null) !== $leaseOwner
                                || ($reply['can_continue'] ?? null) !== true
                                || ($reply['cancel_requested'] ?? null) !== false) {
                                throw new WorkflowClaimAborted('Remote activity heartbeat lost its ownership fence.');
                            }

                            return $reply;
                        } catch (Throwable $error) {
                            throw new WorkflowClaimAborted('Remote activity user heartbeat failed.', previous: $error);
                        }
                    },
                    $check,
                    function (int $relay, int $callback) use ($taskId, $attemptId, $activityType): void {
                        $this->diagnostic('worker.activity_process_started', [
                            'task_id' => $taskId, 'activity_attempt_id' => $attemptId, 'activity_type' => $activityType,
                            'relay_pid' => $relay, 'callback_pid' => $callback, 'local' => false,
                        ]);
                    },
                    static function () use (&$callbackStopped): void { $callbackStopped = true; },
                );
                $check(true);
            } else {
                $result = $this->invokeActivity($handler, $context, $arguments,
                    ExecutionTelemetry::taskFields($task, $this->client->namespace, $this->taskQueue), authorizedTask: $task);
            }
            $resultComputed = true;
            $carried = $this->reserveWorkflowPoll($leaseOwner);
            $this->speculativeWorkflowLogs = [];
            $continuation = null;
            $continuationV2 = null;
            if ($carried !== null && $this->client->payloadProtection() === null) {
                // Server #1181: v2 is preferred when negotiated. Its preconditions failing means the
                // ordinary completion, which costs nothing extra; v1 is the fallback only without v2.
                if ($this->activityContinuationV2Selected()) {
                    $continuationV2 = $this->speculateActivityContinuationV2($task, $result);
                } else {
                    $continuation = $this->speculateActivityContinuation($task, $result);
                }
            }
            // Only an accepted speculation writes its lines; nothing stays behind for another task.
            $this->replayer->takeWorkflowLogs();
            $activityCarrier = $continuationV2 === null ? null : $this->reserveContinuationActivityPoll($leaseOwner);
            $preparedPayload = $this->client->payloadProtection() === null
                ? null : $this->client->encodePayload($result, 'activity_result');
            /** @var array<string, mixed>|null $completion A committed completion found by a retry answers null. */
            $completion = $this->retryStorageAdmission(
                'activity_complete',
                function () use ($task, $taskId, $attemptId, $leaseOwner, $result, $preparedPayload, $carried, $activityCarrier, &$continuation, &$continuationV2): array {
                    try {
                        if ($carried !== null && $continuationV2 !== null) {
                            try {
                                $answer = $this->client->completeActivityTaskWithContinuation(
                                    $taskId, $attemptId, $leaseOwner, $result, $carried->request, $continuationV2, $activityCarrier?->request);
                                $this->continuationV2OutcomeUnknown = false;

                                return $answer;
                            } catch (ServerException $error) {
                                $this->continuationV2OutcomeUnknown = self::continuationV2OutcomeUnknown($error);
                                if ($this->continuationV2OutcomeUnknown) {
                                    // The Server may have committed it: resend the identical request.
                                    $activityCarrier?->uncertainCompletion();
                                    throw $error;
                                }
                                if ($error->status === 409 && in_array($error->reason, ['stale_attempt', 'conflicting_completion'], true)) {
                                    // Ordinary stale-attempt or duplicate handling; never retried.
                                    throw $error;
                                }
                                // A refusal wrote nothing, so the same carried workflow poll is safe.
                                $this->refuseActivityContinuationV2($task, $error);
                                $continuationV2 = null;
                            }
                        }
                        if ($carried !== null && $continuation !== null) {
                            try {
                                return $this->client->completeActivityTaskWithContinuation(
                                    $taskId, $attemptId, $leaseOwner, $result, $carried->request, $continuation);
                            } catch (WorkflowTaskCompletionTooLarge $tooLarge) {
                                // .github#228: the proposed commands are only speculation, and the
                                // refused request recorded nothing. Complete the activity alone;
                                // the run's own workflow task then reports the size limit.
                                $this->diagnostic('worker.activity_continuation_too_large', [
                                    'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                                    'limit_bytes' => $tooLarge->limitBytes, 'size_bytes' => $tooLarge->sizeBytes,
                                ], 'warning');
                                $continuation = null;
                            } catch (WorkflowTaskHistoryLimitExceeded $overBudget) {
                                // The same for a continuation over the history budget: its
                                // transaction rolled back, so complete the activity alone.
                                $this->diagnostic('worker.activity_continuation_history_limit_exceeded', [
                                    'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                                    'limit_kind' => $overBudget->limitKind, 'current_value' => $overBudget->currentValue,
                                    'configured_limit' => $overBudget->configuredLimit,
                                ], 'warning');
                                $continuation = null;
                            }
                        }

                        return $this->client->completeActivityTask($taskId, $attemptId, $leaseOwner, $result, $carried?->request, $preparedPayload);
                    } catch (ServerException $error) {
                        $carried?->uncertainCompletion();
                        throw $error;
                    }
                },
                activityTaskLease: [
                    'task_id' => $taskId,
                    'activity_attempt_id' => $attemptId,
                    'lease_owner' => $leaseOwner,
                ],
                uncertainOutcome: fn (): bool => $this->continuationV2OutcomeUnknown,
            );
            if ($carried !== null) {
                $carried->completion = $completion;
            }
            if ($continuationV2 !== null && $completion !== null) {
                $this->observeActivityContinuationV2($task, $continuationV2, $completion, $carried, $activityCarrier);
            }
            if ($continuation !== null) {
                $outcome = is_array($completion['continuation'] ?? null) ? $completion['continuation'] : [];
                if (($outcome['outcome'] ?? null) === 'accepted') {
                    // The accepted speculation is this run's workflow task.
                    $this->writeWorkflowLogs($this->speculativeWorkflowLogs);
                    // The accepted commands may already have scheduled this run's next
                    // activity. The server's cross-kind wake only reports work that
                    // becomes ready during a held poll, so sweep the next tick without
                    // waiting instead of holding a workflow poll first (Server #1129).
                    $this->pollSweepRequested = true;
                }
                $this->diagnostic('worker.activity_continuation', [
                    'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                    'outcome' => $outcome['outcome'] ?? null, 'reason' => $outcome['reason'] ?? null,
                    'workflow_task_id' => $outcome['workflow_task_id'] ?? null,
                ]);
            }
        } catch (Throwable $exception) {
            if (!$this->enableCooperativeCancellation || !$callbackStarted || $resultComputed || $callbackStopped) {
                // Not so for code in its own process that wasn't seen to stop.
                $this->endedActivity = [$taskId, $attemptId, $leaseOwner];
            }
            if ($this->discardUnknownActivity($task, $exception)
                || ($exception instanceof ServerException && $this->discardClosedActivityAttempt($task, $exception))) {
                return;
            }
            if ($resultComputed && ($this->continuationV2OutcomeUnknown || TransientFailure::is($exception, acknowledgement: true)
                || $this->gaveUpReportAtStop($exception))) {
                // An outage outlasted publishing a computed result. It is not
                // an activity failure: leave the attempt to the Server, which
                // re-delivers it when the lease ends (a committed completion
                // is answered as a duplicate then).
                $this->outcomeNotSent($taskId, $exception);

                return;
            }
            if ($resultComputed && $exception instanceof ServerException && ActivityResultTooLarge::matches($exception)) {
                // The Server cannot accept this result even under the payload
                // policy read again after its refusal. That is this attempt's
                // failure, not the Worker's: report it and keep running.
                $exception = new ActivityResultTooLarge($exception);
            }
            if ($this->activityLeaseProcess !== null && !$exception instanceof WorkflowClaimRevoked) {
                try {
                    $this->activityLeaseProcess->check();
                } catch (WorkflowClaimRevoked $revoked) {
                    $exception = $revoked;
                }
            }
            if ($exception instanceof WorkflowClaimRevoked
                || ($this->enableCooperativeCancellation && $exception instanceof WorkflowClaimAborted)) {
                if ($callbackStopped) {
                    $this->endedActivity = null;
                    $this->acknowledgeStoppedRemoteActivity($taskId, $attemptId, $leaseOwner);
                } elseif ($exception instanceof WorkflowClaimRevoked
                    && (!$callbackStarted || !$this->enableCooperativeCancellation)) {
                    // Execution has confirmed stopped: an inline callback has
                    // returned or thrown to reach here, or never started. An
                    // isolated callback that was not confirmed stopped is never
                    // released; the Server's lease expiry settles it. Released
                    // after the lease binding stops (dispatchPolledTask), and
                    // only before the grant's deadline.
                    $this->abandonedActivityClaim = [$task, $exception->reason,
                        $this->activityLeaseProcess?->publicationDeadline() ?? 0.0];
                    $this->endedActivityRefused = !self::activityLossByWorker($exception->reason);
                }
                $this->diagnostic('worker.claim_aborted', [
                    'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                    'reason' => $exception instanceof WorkflowClaimRevoked ? $exception->reason : null,
                    'task_kind' => 'activity', 'message' => $exception->getMessage(), 'activity_type' => $activityType,
                    'workflow_id' => $task['workflow_id'] ?? null, 'run_id' => $task['run_id'] ?? null, 'attempt_number' => (int) ($task['attempt_number'] ?? 1),
                ], 'warning');

                return;
            }
            $this->acknowledgeTaskFailure(
                'activity',
                $taskId,
                $exception,
                function (Throwable $failure) use ($taskId, $attemptId, $leaseOwner): void {
                    $classification = $failure instanceof ActivityExecutionFailure
                        || $failure instanceof ActivityCancelled || $failure instanceof ActivityResultTooLarge
                        ? null : ActivityFailureClassification::fromThrowable($failure);
                    $details = $failure instanceof ActivityExecutionFailure
                        ? $failure->details : $classification?->cause->details;
                    $protected = $this->client->payloadProtection() !== null;
                    if ($protected) {
                        $details = null;
                    } elseif ($details !== null) {
                        try {
                            $this->client->payloadCodec()->encode($details);
                        } catch (CodecException) {
                            $details = null;
                        }
                    }
                    $causes = match (true) {
                        $protected, $failure instanceof ActivityCancelled, $failure instanceof ActivityResultTooLarge => [],
                        $failure instanceof ActivityExecutionFailure => $failure->causes,
                        default => ActivityFailureCauses::chain($classification->cause ?? $failure),
                    };
                    $this->client->failActivityTask(
                        $taskId,
                        $attemptId,
                        $leaseOwner,
                        $protected
                            ? self::PROTECTED_ACTIVITY_FAILURE
                            : ($classification?->cause->getMessage() ?? $failure->getMessage()),
                        match (true) {
                            $failure instanceof ActivityExecutionFailure => $failure->originalType,
                            $classification !== null => $classification->cause->failureType,
                            $failure instanceof ActivityResultTooLarge => ActivityResultTooLarge::FAILURE_TYPE,
                            default => $failure::class,
                        },
                        $failure instanceof ActivityCancelled || $failure instanceof ActivityResultTooLarge
                            || ($classification->nonRetryable ?? false)
                            || ($failure instanceof ActivityExecutionFailure && ($failure->cancelled || $failure->nonRetryable)),
                        details: $details,
                        stackTrace: $protected ? null
                            : ($failure instanceof ActivityExecutionFailure ? $failure->originalStackTrace : $failure->getTraceAsString()),
                        diagnostics: !$protected && $failure instanceof ActivityExecutionFailure ? $failure->originalDiagnostics : null,
                        failureClass: $failure instanceof ActivityResultTooLarge ? ActivityResultTooLarge::FAILURE_TYPE : null,
                        causes: $causes,
                    );
                },
                applicationFailure: $callbackStarted && !$resultComputed,
            );
        }
    }

    /** Whether this Worker, not an answer of the Server, ended an activity's claim. */
    private static function activityLossByWorker(string $reason): bool
    {
        return str_starts_with($reason, 'activity_maintenance_')
            || in_array($reason, ['activity_supervisor_conflict', 'worker_stopped', 'worker_shutdown'], true);
    }

    /** Sends the late outcome of a cancelled attempt whose lease was gone before the activity ended. The Server refuses it, and learns of the stop. */
    private function reportStoppedActivity(string $taskId, string $attemptId, string $leaseOwner): void
    {
        try {
            $client = $this->client->supportsBoundedWorkerRequests() ? $this->client->withBoundedWorkerRequests() : $this->client;
            $budget = $client === $this->client ? null : new RequestBudget(5);
            $status = $client->activityTaskStatus($taskId, $attemptId, $leaseOwner, $budget);
            if (($status['cancel_requested'] ?? null) !== true || ($status['can_continue'] ?? null) !== false) {
                return; // the attempt was closed for another reason
            }
            $client->failActivityTask($taskId, $attemptId, $leaseOwner, 'The activity ended after its cancellation.',
                ActivityCancelled::class, true, budget: $budget);
        } catch (Throwable $error) {
            if (!$error instanceof ServerException || $error->status !== 409) {
                $this->diagnostic('worker.activity_cancellation_acknowledgement_failed', [
                    'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                    'callback_stopped' => true, 'message' => $error->getMessage(),
                ], 'warning');
            }
        }
    }

    /** This is reached only after the activity's code ended, and after its relay joined if it ran in its own process. */
    private function acknowledgeStoppedRemoteActivity(string $taskId, string $attemptId, string $leaseOwner, bool $onlyIfCancelled = false): void
    {
        try {
            // This observation grants no callback or workflow execution authority. Until it's
            // answered, the end of the cleanup time isn't known: assume the Server's default.
            $client = $this->client->supportsBoundedWorkerRequests() ? $this->client->withBoundedWorkerRequests() : $this->client;
            $status = $this->retryStoppedRemoteActivityReceiptRequest(
                static fn (RequestBudget $budget): array => $client->activityTaskStatus($taskId, $attemptId, $leaseOwner, $budget),
                hrtime(true) / 1e9 + self::DEFAULT_CLEANUP_SECONDS, $taskId,
            );
            $receipt = $status['cancellation_acknowledgement'] ?? null;
            if (($status['task_id'] ?? null) !== $taskId
                || ($status['activity_attempt_id'] ?? null) !== $attemptId
                || ($status['lease_owner'] ?? null) !== $leaseOwner) {
                throw new WorkflowClaimAborted('Remote callback-stop observation changed its original claim identity.');
            }
            if (($status['cancel_requested'] ?? null) !== true) {
                if ($onlyIfCancelled) {
                    return; // the attempt was refused for another reason
                }
                $this->diagnostic('worker.activity_cancellation_acknowledgement_skipped', [
                    'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                    'callback_stopped' => true, 'reason' => 'cancellation_not_observed',
                ]);

                return;
            }
            if (($status['can_continue'] ?? null) !== false || ($status['heartbeat_recorded'] ?? null) !== false
                || !is_array($receipt)
                || !in_array($receipt['callback_state'] ?? null, ['unknown', 'stopped'], true)) {
                throw new WorkflowClaimAborted('Remote callback stopped without canonical cancellation acknowledgement proof.');
            }
            foreach (['request_id', 'root_request_id', 'cleanup_deadline_at', 'cancellation_history_event_id'] as $field) {
                if (!is_string($receipt[$field] ?? null) || trim($receipt[$field]) === '') {
                    throw new WorkflowClaimAborted('Remote callback-stop proof omitted its original '.$field.'.');
                }
            }
            if (preg_match('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\z/', $receipt['cleanup_deadline_at']) !== 1) {
                throw new WorkflowClaimAborted('Remote stop receipt has an invalid original cleanup deadline.');
            }
            $cleanupDeadline = new \DateTimeImmutable($receipt['cleanup_deadline_at']);
            $parseErrors = \DateTimeImmutable::getLastErrors();
            if ($parseErrors !== false && ($parseErrors['warning_count'] !== 0 || $parseErrors['error_count'] !== 0)) {
                throw new WorkflowClaimAborted('Remote stop receipt has an invalid original cleanup deadline.');
            }
            // Never refresh the captured identity or deadline after an uncertain
            // response. Native's duplicate receipt retains the first history ID.
            $reply = $this->retryStoppedRemoteActivityReceiptRequest(
                static fn (RequestBudget $budget): array => $client->acknowledgeActivityCancellation($taskId, $attemptId, $leaseOwner, $receipt['request_id'], $budget),
                hrtime(true) / 1e9 + (float) $cleanupDeadline->format('U.u') - microtime(true), $taskId,
            );
            if (($reply['task_id'] ?? null) !== $taskId
                || ($reply['activity_attempt_id'] ?? null) !== $attemptId
                || ($reply['lease_owner'] ?? null) !== $leaseOwner
                || ($reply['request_id'] ?? null) !== $receipt['request_id']
                || ($reply['acknowledged'] ?? null) !== true
                || !is_bool($reply['duplicate'] ?? null)
                || ($reply['reason'] ?? null) !== null
                || ($reply['heartbeat_recorded'] ?? null) !== false
                || !is_string($reply['history_event_id'] ?? null) || $reply['history_event_id'] === '') {
                throw new WorkflowClaimAborted('Remote callback-stop acknowledgment was not proved by the Server.');
            }
            $this->diagnostic('worker.activity_cancellation_acknowledged', [
                'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                'request_id' => $receipt['request_id'], 'root_request_id' => $receipt['root_request_id'],
                'cleanup_deadline_at' => $receipt['cleanup_deadline_at'],
                'callback_stopped' => true,
                'history_event_id' => $reply['history_event_id'], 'duplicate' => $reply['duplicate'],
            ]);
        } catch (Throwable $error) {
            // Stop is complete even if storage or transport cannot retain its report.
            // Never turn a receipt refusal into publication or a fresh cleanup budget.
            $this->diagnostic('worker.activity_cancellation_acknowledgement_failed', [
                'task_id' => $taskId, 'activity_attempt_id' => $attemptId,
                'callback_stopped' => true,
                'message' => $error->getMessage(),
            ], 'warning');
        }
    }

    /**
     * Without this report, a run in a scope with wait_cancellation_completed waits until its cleanup
     * time is over. So the request is repeated for that long, and sent at least once
     * (durable-workflow/.github#924).
     *
     * @param \Closure(RequestBudget): array<string, mixed> $request
     * @param float $until end of the cleanup time, monotonic seconds
     * @return array<string, mixed>
     */
    private function retryStoppedRemoteActivityReceiptRequest(\Closure $request, float $until, string $taskId): array
    {
        $began = hrtime(true) / 1e9;
        for ($attempt = 0; ; ++$attempt) {
            try {
                return $request(new RequestBudget(5));
            } catch (ServerException $error) {
                // A protocol refusal or malformed proof is final.
                if (!$error->isTransientConnectionFailure()
                    && (($error->status < 500 && $error->status !== 429) || ($error->details['retryable'] ?? null) === false)) {
                    throw $error;
                }
                $end = $this->shutdownRequested ? min($until, max($began, $this->shutdownRequestedAt ?? $began) + 5) : $until;
                $delay = min(5.0, 0.25 * 2 ** min($attempt, 5));
                if (hrtime(true) / 1e9 + $delay >= $end) {
                    throw $error;
                }
                if ($attempt === 0) {
                    $this->diagnostic('worker.activity_cancellation_acknowledgement_retrying', [
                        'task_id' => $taskId, 'message' => $error->getMessage(),
                    ], 'warning');
                }
                if ($this->shutdownRequested) {
                    usleep((int) ($delay * 1_000_000));
                } else {
                    $this->waitForTransientRetry($delay);
                }
            }
        }
    }

    /**
     * The activity's own lease, without asking the Server. The lease helper keeps the authoritative
     * grant. A Server without lease renewal only has the bounds it last answered with.
     */
    private function assertActivityLeaseLasts(?float $until): void
    {
        if ($this->activityLeaseProcess !== null) {
            $this->activityLeaseProcess->check();
        } elseif ($until === null || $this->now() >= $until) {
            throw new WorkflowClaimAborted('Remote activity ownership or execution deadline elapsed.');
        }
    }

    /**
     * @param array<string, mixed> $task
     * @return float Unix seconds until which the Server's answer grants this attempt.
     */
    private function assertRemoteActivityClaimActive(array $task, ?RequestBudget $budget = null): float
    {
        try {
            $reply = $this->client->activityTaskStatus((string) $task['task_id'],
                (string) ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? ''),
                (string) ($task['lease_owner'] ?? $this->workerId), $budget);
            if (($reply['task_id'] ?? null) !== $task['task_id']
                || ($reply['activity_attempt_id'] ?? null) !== ($task['activity_attempt_id'] ?? $task['attempt_id'] ?? '')
                || ($reply['lease_owner'] ?? null) !== ($task['lease_owner'] ?? $this->workerId)
                || ($reply['can_continue'] ?? null) !== true
                || ($reply['cancel_requested'] ?? null) !== false
                || ($reply['heartbeat_recorded'] ?? null) !== false
                || ($reply['reason'] ?? null) !== null
                || !is_string($reply['lease_expires_at'] ?? null)) {
                throw new WorkflowClaimAborted('Remote activity observation refused its ownership fence.');
            }
            $bounds = [$reply['lease_expires_at']];
            if ((isset($reply['deadlines']) && !is_array($reply['deadlines']))
                || (isset($reply['worker_session']) && !is_array($reply['worker_session']))) {
                throw new WorkflowClaimAborted('Remote activity observation returned malformed ownership metadata.');
            }
            foreach (['heartbeat', 'start_to_close', 'schedule_to_close'] as $kind) {
                if (isset($reply['deadlines'][$kind])) {
                    $bounds[] = $reply['deadlines'][$kind];
                }
            }
            if (isset($reply['worker_session'])) {
                if (($reply['worker_session']['status'] ?? null) !== 'active'
                    || ($reply['worker_session']['lease_owner'] ?? null) !== ($task['lease_owner'] ?? $this->workerId)) {
                    throw new WorkflowClaimAborted('Remote activity observation lost its required worker session.');
                }
                $bounds[] = $reply['worker_session']['lease_expires_at'] ?? null;
                $bounds[] = $reply['worker_session']['ttl_expires_at'] ?? null;
            }
            $timestamps = [];
            foreach ($bounds as $bound) {
                if (!is_string($bound) || preg_match('/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/D', $bound) !== 1) {
                    throw new WorkflowClaimAborted('Remote activity observation returned an invalid deadline.');
                }
                $timestamps[] = (float) (new \DateTimeImmutable($bound))->format('U.u');
            }
            if ($this->now() >= min($timestamps)) {
                throw new WorkflowClaimAborted('Remote activity ownership or execution deadline elapsed.');
            }
            try {
                $this->heartbeatIfDue($budget);
            } catch (ServerException $error) {
                // The registration ended; the attempt's own status above did not (sdk-php#773).
                if (!ActivityLeaseMaintainer::registrationEnded($error)) {
                    throw $error;
                }
            }
            $this->assertActivityMayFinish();
            if ($this->now() >= min($timestamps)) {
                throw new WorkflowClaimAborted('Remote activity ownership or execution deadline elapsed.');
            }

            return min($timestamps);
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (Throwable $error) {
            throw new WorkflowClaimAborted('Remote activity ownership observation failed.', previous: $error);
        }
    }

    /**
     * Check a workflow claim's SDK behaviour flags before any workflow code runs,
     * and release the claim when an effective flag is one this SDK does not know.
     * Invalid flag evidence abandons the claim the way invalid tracked history does.
     *
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $history
     */
    private function releaseUnsupportedBehaviorFlag(array $task, string $taskId, string $leaseOwner, int $attempt, array $history): bool
    {
        $tracked = $this->trackedWorkflowHistory;
        if ($tracked === null) {
            if (SdkBehaviorFlags::hasActivation($history) || SdkBehaviorFlags::effectiveMember($task) !== []) {
                throw new WorkflowClaimAborted('SDK behaviour flag history requires a live logical workflow turn.');
            }

            return false;
        }
        try {
            $flags = SdkBehaviorFlags::read($tracked->events, $tracked->turns);
            $turn = $tracked->currentTurn['turn_sequence'];
            if (!SdkBehaviorFlags::sameSet($tracked->effectiveSdkBehaviorFlags, $flags?->effectiveAt($turn) ?? [])) {
                throw new \UnexpectedValueException('SDK behaviour flag history: the claim\'s effective set does not match its logical turn.');
            }
        } catch (\UnexpectedValueException $error) {
            throw new WorkflowClaimAborted($error->getMessage(), previous: $error);
        }
        $unsupported = $flags?->firstUnsupported($turn);
        if ($unsupported === null) {
            return false;
        }
        if ($leaseOwner !== $this->workerId || !$this->client->sdkBehaviorFlagReaderNegotiated($this->workerId, $this->taskQueue)) {
            throw new WorkflowClaimAborted('A claim with SDK behaviour flags reached a worker without an acknowledged flag reader.');
        }
        try {
            $token = $this->registrationToken ?? throw new WorkflowClaimAborted('The flag reader registration was lost.');
            $runId = is_string($task['run_id'] ?? null) ? $task['run_id'] : '';
            $this->retryStorageAdmission('workflow_flag_release', fn (): array => $this->client->releaseUnsupportedSdkBehaviorFlag(
                $taskId, $runId, $leaseOwner, $attempt, $token, $unsupported->flagId, $turn,
            ), fencedTaskId: $taskId);
            $this->diagnostic('worker.sdk_behavior_flag_released', [
                'task_id' => $taskId, 'workflow_task_attempt' => $attempt, 'run_id' => $runId,
                'flag_id' => $unsupported->flagId, 'turn_sequence' => $turn, 'reason' => $unsupported->reason,
            ], 'info');
            $this->taskObservation?->outcome('released');
        } catch (ServerException|TransportException|WorkflowClaimAborted|\InvalidArgumentException $error) {
            // An unconfirmed release must never turn into a normal task failure.
            $this->diagnostic('worker.sdk_behavior_flag_release_unconfirmed', [
                'task_id' => $taskId, 'workflow_task_attempt' => $attempt, 'flag_id' => $unsupported->flagId,
                'message' => $error->getMessage(),
            ], 'warning');
            $this->taskObservation?->outcome('aborted');
        }

        return true;
    }

    /**
     * An observation (query or update validation) whose snapshot makes an
     * unknown flag effective is refused before any handler runs.
     *
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     * @throws \UnexpectedValueException when the flag evidence is invalid
     */
    private static function unsupportedObservedBehaviorFlag(array $history, array $task): ?UnsupportedSdkBehaviorFlag
    {
        if (!SdkBehaviorFlags::hasActivation($history)) {
            return null;
        }
        $projection = WorkflowTaskTurnProjection::read($history, $task['workflow_task_turns'] ?? null,
            $task['workflow_task_turn_inputs'] ?? null);
        $tail = $projection->turns[array_key_last($projection->turns)];

        return SdkBehaviorFlags::read($projection->events, $projection->turns)?->firstUnsupported($tail['turn_sequence']);
    }

    /** @param list<array<string, mixed>> $history A complete, validated replay snapshot. */
    private function releaseUnsupportedTrackedPatch(string $taskKind, string $taskId, string $leaseOwner, int $attempt, array $history): bool
    {
        if ($this->supportedPatchIds === null || $leaseOwner !== $this->workerId || !$this->negotiatedStagedPatches()) {
            return false;
        }
        foreach ($history as $event) {
            $marker = WorkflowPatchReplay::stagedMarker($event);
            if ($marker === null || in_array($marker['change_id'], $this->supportedPatchIds, true)) {
                continue;
            }
            try {
                $token = $this->registrationToken ?? throw new WorkflowClaimAborted('The staged worker registration was lost.');
                $this->retryStorageAdmission($taskKind.'_patch_release', fn (): array => $this->client->releaseUnsupportedStagedPatch(
                    $taskKind, $taskId, $leaseOwner, $attempt, $token, $marker['change_id'], $marker['version'],
                    $taskKind === 'query' ? $this->queryRequestBudget($this->queryTaskAuthority) : null,
                ), fencedTaskId: $taskId);
                $this->taskObservation?->outcome('released');
            } catch (ServerException|TransportException|WorkflowClaimAborted $error) {
                // An unconfirmed release must never turn into a normal task failure.
                $this->diagnostic('worker.staged_patch_release_unconfirmed', [
                    'task_kind' => $taskKind, 'task_id' => $taskId, 'message' => $error->getMessage(),
                ], 'warning');
                $this->taskObservation?->outcome('aborted');
            }

            return true;
        }

        return false;
    }

    /** @param array<string, mixed> $task */
    private function executeQueryTask(array $task): void
    {
        $traceScope = null;
        $taskId = (string) ($task['query_task_id'] ?? $task['task_id'] ?? '');
        $attempt = (int) ($task['query_task_attempt'] ?? 1);
        $leaseOwner = (string) ($task['lease_owner'] ?? $this->workerId);
        $authority = $this->queryTaskAuthority;
        $handlerRunning = false;
        try {
            if ($authority === null) {
                $this->queryTaskAuthority = $authority = $this->queryAuthorityForTask($task);
            } elseif (!$authority->matches($task)) {
                throw new WorkflowClaimRevoked('query_claim_changed', 'Loaded query identity differs from its original claim.');
            }
            $authority?->confirm();
            if ($this->client->observabilityContextAvailable()) {
                $traceScope = $this->telemetry?->enterTask('query', $task, $this->client->namespace, $this->taskQueue);
            }
            $workflowType = (string) ($task['workflow_type'] ?? '');
            $queryName = (string) ($task['query_name'] ?? '');
            $handler = $this->queries[$workflowType][$queryName] ?? null;
            if ($handler === null) {
                throw new \RuntimeException("No query handler is registered for {$workflowType}.{$queryName}.");
            }
            $history = $this->historyFromTask($task);
            $context = new QueryContext(
                (string) ($task['workflow_id'] ?? ''),
                (string) ($task['run_id'] ?? ''),
                $history,
                $task,
            );
            if ($context->workflowTaskTurns !== null
                && $this->releaseUnsupportedTrackedPatch('query', $taskId, $leaseOwner, $attempt, $history)) {
                return;
            }
            $unsupportedFlag = self::unsupportedObservedBehaviorFlag($history, $task);
            if ($unsupportedFlag !== null) {
                throw $unsupportedFlag;
            }
            $rawArguments = $task['query_arguments'] ?? $task['arguments'] ?? null;
            $protected = $task['protected_query'] ?? null;
            $arguments = is_array($protected)
                ? $this->protectedCommandArguments($handler, $queryName, $protected['contract'] ?? null, $rawArguments, 'query_input')
                : $this->decodeArguments($rawArguments, 'query_input');
            if ($this->shutdownRequested) {
                throw new WorkflowClaimRevoked('worker_stopped', 'Worker stopped before query dispatch.');
            }
            $authority?->confirm();
            $handlerRunning = true;
            $result = $this->interceptors->queryTask(
                new QueryTaskInterceptorContext($this->workerId, $this->taskQueue, $this->client->namespace, $task, $taskId,
                    $workflowType, $queryName, $context->workflowId, $context->runId, $arguments, $context,
                    $this->client->observabilityContextAvailable()),
                static fn (QueryTaskInterceptorContext $ctx): mixed => $handler($ctx->queryContext, ...$ctx->arguments),
            );
            $handlerRunning = false;
            $authority?->confirm();
            $preparedPayload = $this->client->payloadProtection() === null
                ? null : $this->client->encodePayload($result, 'query_result');
            $this->retryStorageAdmission('query_complete', fn (): array =>
                $this->client->completeQueryTask(
                    $taskId, $leaseOwner, $attempt, $result, $this->queryRequestBudget($authority), $preparedPayload,
                ),
                fencedTaskId: $taskId);
        } catch (WorkflowClaimRevoked $exception) {
            $this->diagnostic('worker.claim_aborted', ['task_kind' => 'query', 'task_id' => $taskId,
                'reason' => $exception->reason, 'message' => $exception->getMessage()], 'warning');
        } catch (Throwable $exception) {
            try {
                $authority?->confirm();
            } catch (WorkflowClaimRevoked $lost) {
                $this->diagnostic('worker.claim_aborted', ['task_kind' => 'query', 'task_id' => $taskId,
                    'reason' => $lost->reason, 'message' => $lost->getMessage()], 'warning');
                return;
            }
            $this->acknowledgeTaskFailure(
                'query',
                $taskId,
                $exception,
                function (Throwable $failure) use ($taskId, $leaseOwner, $attempt, $authority): void {
                    $this->client->failQueryTask(
                        $taskId, $leaseOwner, $attempt,
                        $this->client->payloadProtection() === null ? $failure->getMessage() : 'Protected query failed.',
                        reason: match (true) {
                            $failure instanceof UnsupportedSdkBehaviorFlag => $failure->reason,
                            $this->client->payloadProtection() !== null && $failure instanceof WorkflowEntryArgumentsMismatch
                                => 'invalid_query_arguments',
                            default => 'query_rejected',
                        },
                        budget: $this->queryRequestBudget($authority),
                    );
                },
                applicationFailure: $handlerRunning,
            );
        } finally {
            $traceScope?->__invoke();
            $this->queryTaskAuthority = null;
        }
    }

    /**
     * A poll request id is bound to its task-kind set, so a carried or retried
     * poll keeps the kinds it was created with. Only a fresh poll on a
     * validator worker asks for update validation tasks too.
     *
     * @return list<string>|null
     */
    private function workflowPollTaskKinds(?CarriedPoll $carried): ?array
    {
        if ($carried !== null) {
            $kinds = $carried->request['task_kinds'] ?? null;

            // Workflow-only is the Server default; keep the original wire shape.
            return isset($kinds[0]) && $kinds !== ['workflow'] ? $kinds : null;
        }

        return $this->updateValidationTasksEnabled ? ['workflow', 'update_validation'] : null;
    }

    /** @param array<string, mixed> $task */
    private function polledWorkflowTaskKind(array $task): string
    {
        $kind = $task['task_kind'] ?? null;
        if ($kind === null || $kind === 'workflow' || !$this->updateValidationTasksEnabled) {
            return 'workflow';
        }
        if ($kind === 'update_validation') {
            return 'update_validation';
        }

        throw new ServerException(
            'The multiplexed workflow poll returned a task with an unsupported task_kind.',
            200,
            'invalid_task_kind',
        );
    }

    /**
     * Run only the declared validator against the run's committed history and
     * approve or reject the update. Nothing here records workflow commands.
     *
     * @param array<string, mixed> $task
     */
    private function executeUpdateValidationTask(array $task): void
    {
        $taskId = (string) ($task['update_validation_task_id'] ?? '');
        $attempt = $task['update_validation_attempt'] ?? 1;
        $leaseOwner = (string) ($task['lease_owner'] ?? $this->workerId);
        if ($taskId === '' || !is_int($attempt) || $attempt < 1) {
            $this->diagnostic('worker.update_validation_malformed', ['task_id' => $taskId], 'warning');
            $this->taskObservation?->outcome('failed');

            return;
        }
        $context = null;
        $history = $this->historyFromTask($task);
        if (($this->negotiatedStagedPatches() && array_key_exists('workflow_task_turns', $task))
            || SdkBehaviorFlags::hasActivation($history)) {
            try {
                $context = new QueryContext((string) ($task['workflow_id'] ?? ''), (string) ($task['run_id'] ?? ''), $history, $task);
                if ($this->releaseUnsupportedTrackedPatch('update_validation', $taskId, $leaseOwner, $attempt, $history)) {
                    return;
                }
                $unsupportedFlag = self::unsupportedObservedBehaviorFlag($history, $task);
                if ($unsupportedFlag !== null) {
                    // Refused before the validator runs. The update fails as a worker refusal, not a rejection.
                    $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, false, $unsupportedFlag->getMessage(),
                        $unsupportedFlag->reason, UnsupportedSdkBehaviorFlag::class);

                    return;
                }
            } catch (\UnexpectedValueException|NonDeterministicWorkflow $error) {
                $this->diagnostic('worker.claim_aborted', ['task_kind' => 'update_validation', 'task_id' => $taskId,
                    'reason' => 'invalid_tracked_history', 'message' => $error->getMessage()], 'warning');
                $this->taskObservation?->outcome('aborted');

                return;
            }
        }
        if (array_key_exists('protected_signal', $task)) {
            $this->executeProtectedSignalValidation($task, $taskId, $attempt);

            return;
        }
        $workflowType = (string) ($task['workflow_type'] ?? '');
        $updateName = (string) ($task['update_name'] ?? '');
        $validator = $this->updateValidators[$workflowType][$updateName] ?? null;
        $protected = $task['protected_update'] ?? null;
        if ($validator === null && ! is_array($protected)) {
            $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, false,
                "No update validator is registered for {$workflowType}.{$updateName}.",
                'update_validation_worker_failed', 'UnknownUpdateValidator');

            return;
        }

        try {
            $rawArguments = $task['update_arguments'] ?? $task['arguments'] ?? null;
            if (is_array($protected)) {
                $handler = $this->updates[$workflowType][$updateName] ?? null;
                if ($handler === null || ($protected['require_validator'] ?? null) !== ($validator !== null)) {
                    throw new PayloadProtectionException('payload_envelope_unsupported');
                }
                $arguments = $this->protectedCommandArguments(
                    $handler, $updateName, $protected['contract'] ?? null, $rawArguments, 'update_input',
                );
                if ($validator === null) {
                    $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, true);

                    return;
                }
            } else {
                $arguments = $this->decodeArguments($rawArguments, 'update_input');
            }
            $context ??= new QueryContext(
                (string) ($task['workflow_id'] ?? ''),
                (string) ($task['run_id'] ?? ''),
                $this->historyFromTask($task),
                $task,
            );
        } catch (WorkflowEntryArgumentsMismatch $exception) {
            $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, false,
                'Protected update argument validation failed.', 'invalid_update_arguments');

            return;
        } catch (Throwable $exception) {
            $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, false,
                'The update validation task could not be decoded: '.$exception->getMessage(),
                'update_validation_worker_failed', $exception::class);

            return;
        }

        $core = function () use ($validator, $workflowType, $updateName, $context, $arguments): UpdateValidationOutcome {
            try {
                $result = $this->runUpdateValidator($validator, $workflowType, $updateName, $context, $arguments);
            } catch (Throwable $exception) {
                return new UpdateValidationOutcome(false, 'update_validator_rejected',
                    $exception->getMessage() !== '' ? $exception->getMessage()
                        : "Update validator for {$workflowType}.{$updateName} rejected the update.",
                    $exception::class, self::validatorErrors($exception));
            }
            if ($result === false) {
                return new UpdateValidationOutcome(false, 'update_validator_rejected',
                    "Update validator for {$workflowType}.{$updateName} returned false.", 'false');
            }

            return new UpdateValidationOutcome(true);
        };
        try {
            $outcome = $this->interceptors->updateValidation(
                fn (): UpdateValidationInterceptorContext => new UpdateValidationInterceptorContext(
                    $this->workerId, $this->taskQueue, $this->client->namespace, $task, $taskId, $workflowType,
                    $updateName, $context->workflowId, $context->runId, $arguments, $context,
                    $this->client->observabilityContextAvailable()),
                $core,
            );
        } catch (Throwable $exception) {
            // An interceptor failure is not the validator's decision; nothing is accepted.
            $this->handlerFailure('update_validation', "{$workflowType}.{$updateName}", $exception);
            $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, false,
                'An update validation interceptor failed: '.$exception->getMessage(),
                'update_validation_worker_failed', $exception::class);

            return;
        }

        $this->finishUpdateValidation($taskId, $leaseOwner, $attempt, $outcome->approved,
            (string) $outcome->message, $outcome->reason ?? 'update_validator_rejected', $outcome->failureType,
            $outcome->validationErrors);
    }

    /** @param array<string, mixed> $task */
    private function executeProtectedSignalValidation(array $task, string $taskId, int $attempt): void
    {
        try {
            $workflowType = $task['workflow_type'] ?? null;
            $name = $task['signal_name'] ?? null;
            $signal = $task['protected_signal'];
            if ($this->client->payloadProtection() === null
                || ($task['namespace'] ?? null) !== $this->client->namespace
                || ($task['lease_owner'] ?? null) !== $this->workerId
                || array_key_exists('protected_update', $task) || array_key_exists('update_arguments', $task)
                || !is_string($workflowType) || !is_string($name) || !is_array($signal)
                || !is_array($signal['contract'] ?? null)
                || !isset($this->signals[$workflowType][$name])) {
                throw new PayloadProtectionException('payload_authentication_failed');
            }
            $this->protectedCommandArguments(
                $this->signals[$workflowType][$name], $name, $signal['contract'], $task['signal_arguments'] ?? null,
                'signal_input',
            );
        } catch (WorkflowEntryArgumentsMismatch) {
            $this->finishUpdateValidation($taskId, $this->workerId, $attempt, false,
                reason: 'invalid_signal_arguments');

            return;
        } catch (Throwable) {
            $this->finishUpdateValidation($taskId, $this->workerId, $attempt, false,
                reason: 'protected_signal_validation_failed');

            return;
        }

        $this->finishUpdateValidation($taskId, $this->workerId, $attempt, true);
    }

    /**
     * Invoke a validator in its own Fiber. Workflow operations suspend the
     * current Fiber to emit a command, so any suspension here is an attempt to
     * schedule durable work, and is refused.
     *
     * @param list<mixed> $arguments
     */
    private function runUpdateValidator(
        callable $validator,
        string $workflowType,
        string $updateName,
        QueryContext $context,
        array $arguments,
    ): mixed {
        $fiber = new \Fiber(static fn (): mixed => $validator($context, ...$arguments));
        $suspended = WorkflowFiberSuspension::command($fiber->start());
        if (!$fiber->isTerminated()) {
            throw new UpdateValidatorCommandRefused($workflowType, $updateName, get_debug_type($suspended));
        }
        $result = $fiber->getReturn();
        if ($result instanceof DeferredWorkflowOperation) {
            throw new UpdateValidatorCommandRefused($workflowType, $updateName, DeferredWorkflowOperation::class);
        }

        return $result;
    }

    /** @return array<string, list<string>> */
    private static function validatorErrors(Throwable $exception): array
    {
        if (!method_exists($exception, 'errors')) {
            return [];
        }
        $errors = $exception->errors();
        if (!is_array($errors)) {
            return [];
        }
        $normalized = [];
        foreach ($errors as $field => $messages) {
            $kept = array_values(array_filter(
                is_array($messages) ? $messages : [$messages],
                static fn (mixed $message): bool => is_string($message) && $message !== '',
            ));
            if (is_string($field) && $kept !== []) {
                $normalized[$field] = $kept;
            }
        }

        return $normalized;
    }

    /** @param array<string, list<string>> $validationErrors */
    private function finishUpdateValidation(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        bool $approved,
        string $message = '',
        string $reason = 'update_validator_rejected',
        ?string $type = null,
        array $validationErrors = [],
    ): void {
        if (!$approved && $this->client->payloadProtection() !== null) {
            $message = match ($reason) {
                'invalid_signal_arguments' => 'Protected signal argument validation failed.',
                'protected_signal_validation_failed' => 'Protected signal validation failed.',
                default => 'Protected update validation failed.',
            };
            $type = null;
            $validationErrors = [];
        }
        try {
            if ($approved) {
                $this->retryStorageAdmission('update_validation_approve', fn (): array =>
                    $this->client->approveUpdateValidationTask($taskId, $leaseOwner, $attempt));
            } else {
                $this->retryStorageAdmission('update_validation_reject', fn (): array =>
                    $this->client->rejectUpdateValidationTask($taskId, $leaseOwner, $attempt, $message, $reason,
                        $type, $validationErrors));
            }
            $this->taskObservation?->outcome(match (true) {
                $approved => 'approved',
                in_array($reason, ['update_validator_rejected', 'invalid_signal_arguments'], true) => 'rejected',
                default => 'failed',
            });
        } catch (ServerException $exception) {
            if (in_array($exception->reason, self::UPDATE_VALIDATION_FENCES, true)) {
                // Another completion or a lease change already settled this validation.
                $this->diagnostic('worker.update_validation_fenced', ['task_id' => $taskId,
                    'reason' => $exception->reason], 'info');
                $this->taskObservation?->outcome('expired');

                return;
            }
            // As sdk-python does, a lost answer is logged, not fatal: the Server
            // times the validation out and the caller can retry its request id.
            $this->diagnostic('worker.update_validation_completion_failed', ['task_id' => $taskId,
                'reason' => $exception->reason, 'status' => $exception->status,
                'message' => $exception->getMessage()], 'warning');
            $this->taskObservation?->outcome('failed');
        }
    }

    /** @param array<string, mixed> $task */
    private function queryAuthorityForTask(array $task): ?QueryTaskAuthority
    {
        if ($this->requireQueryTaskAuthority && !$this->queryTaskAuthoritySupported) {
            throw new WorkflowClaimRevoked('query_authority_unavailable', 'This Worker requires runtime query authority.');
        }
        if (!$this->queryTaskAuthoritySupported && !array_key_exists('lease_expires_at', $task)
            && !array_key_exists('query_deadline_at', $task) && !array_key_exists('query_admitted_at', $task)) {
            // Older deliveries disclose no original timing. They retain legacy
            // behavior and cannot provide the strong query-authority guarantee.
            return null;
        }

        return new QueryTaskAuthority($this->client, $task, $this->workerId, $this->taskQueue,
            $this->queryTaskAuthoritySupported);
    }

    private function queryRequestBudget(?QueryTaskAuthority $authority): ?RequestBudget
    {
        return $authority !== null && $this->client->supportsBoundedWorkerRequests() ? $authority->budget() : null;
    }

    /** @param callable(Throwable): void $failureAcknowledgement */
    private function acknowledgeTaskFailure(
        string $taskKind,
        string $taskId,
        Throwable $taskFailure,
        callable $failureAcknowledgement,
        ?int $workflowTaskAttempt = null,
        bool $applicationFailure = false,
    ): void {
        $this->completionPipeline?->join();
        if ($this->completionPipeline?->authorityLost() ?? false) {
            $this->taskObservation?->outcome('aborted');
            $this->haltPolling();
            return;
        }
        if ($taskFailure instanceof FailureReportRefused) {
            throw $taskFailure;
        }
        if ($this->isTaskAuthorityLost($taskKind, $taskId, $taskFailure, $workflowTaskAttempt)) {
            if ($this->settleRunClosedActivityRefusal($taskKind, $taskId, $taskFailure)) {
                return;
            }
            $this->taskObservation?->outcome('aborted');
            if ($this->isTaskHandedOn($taskKind, $taskFailure)) {
                $this->forgetCachedRun($this->currentTask);
                $this->diagnostic('worker.claim_aborted', ['task_id' => $taskId, 'task_kind' => $taskKind,
                    'workflow_task_attempt' => $workflowTaskAttempt, 'reason' => $taskFailure instanceof ServerException ? $taskFailure->reason : null,
                    'message' => 'The Server had already handed this task out again. The run goes on there, and nothing is lost.'], 'info');
            } elseif ($taskKind === 'workflow' && $taskFailure instanceof ServerException
                && ($taskFailure->details['task_status'] ?? null) === 'ready') {
                $this->diagnostic('worker.claim_aborted', ['task_id' => $taskId, 'task_kind' => $taskKind,
                    'workflow_task_attempt' => $workflowTaskAttempt, 'reason' => $taskFailure->reason], 'warning');
            }
            return;
        }
        if ($this->managedRun && $taskKind === 'activity' && !$applicationFailure && TaskFaults::attemptSettled($taskFailure)) {
            // The Server has this attempt's outcome, so there is nothing left to report.
            $this->taskObservation?->outcome('aborted');
            $this->handlerFailure($taskKind, $taskId, $taskFailure, $taskFailure->reason === TaskFaults::CONFLICT
                ? 'The Server already has a different result for this activity attempt and kept it. '
                    .'Check whether two workers use the same worker ID, or whether the attempt ran twice.'
                : 'This activity attempt is already closed on the Server, so its result was not recorded.');

            return;
        }
        if ($this->managedRun && !$applicationFailure && $this->recoversFromLostRegistration($taskFailure)) {
            // Nothing is wrong with the task. run() registers again, and the Server hands the task out again.
            $this->taskObservation?->outcome('aborted');
            throw $taskFailure;
        }
        if ($this->managedRun && $taskKind === 'workflow' && !$applicationFailure && TransientFailure::is($taskFailure)) {
            // The workflow didn't fail: the connection did. `worker.task_unfinished` names the run.
            $this->taskObservation?->outcome('aborted');
            throw $taskFailure;
        }
        $this->taskObservation?->outcome('failed');
        $this->handlerFailure($taskKind, $taskId, $taskFailure);
        // The handler's own exception is its outcome, even when it is a refusal
        // that its own client received. Any other refusal about this task fails
        // the task. An outage, or a refusal of the Worker itself, isn't reported.
        if ($taskFailure instanceof ServerException && !($this->managedRun
            && ($applicationFailure || (!TaskFaults::stopsWorker($taskFailure) && !TransientFailure::is($taskFailure))))) {
            throw $taskFailure;
        }
        if ($taskKind === 'workflow' && $taskFailure instanceof ServerException) {
            $this->forgetCachedRun($this->currentTask);
        }

        try {
            $this->retryStorageAdmission("{$taskKind}_fail", static function () use ($failureAcknowledgement, $taskFailure): void {
                $failureAcknowledgement($taskFailure);
            }, fencedTaskId: $taskId);
        } catch (Throwable $acknowledgementFailure) {
            if ($taskKind === 'activity' && $this->gaveUpReportAtStop($acknowledgementFailure)) {
                $this->outcomeNotSent($taskId, $acknowledgementFailure);

                return;
            }
            if (!$this->isTaskAuthorityLost($taskKind, $taskId, $acknowledgementFailure, $workflowTaskAttempt)) {
                throw $acknowledgementFailure;
            }
            if ($this->settleRunClosedActivityRefusal($taskKind, $taskId, $acknowledgementFailure)) {
                return;
            }
            $this->taskObservation?->outcome('aborted');
        }
    }

    /** The 409 activity_failure_causes_reader_required history refusal behind a task failure, if any. */
    private static function causeReaderRefusal(Throwable $exception): ?ServerException
    {
        for ($current = $exception; $current !== null; $current = $current->getPrevious()) {
            if ($current instanceof ServerException && $current->status === 409
                && $current->reason === ActivityFailureCauses::READER_REQUIRED) {
                return $current;
            }
        }

        return null;
    }

    /** The condition_wait_resolution_clock_* refusal behind a task failure, if any (.github#525). */
    private static function conditionClockRefusal(Throwable $exception): ?ServerException
    {
        for ($current = $exception; $current !== null; $current = $current->getPrevious()) {
            if ($current instanceof ServerException && is_string($current->reason)
                && str_starts_with($current->reason, 'condition_wait_resolution_clock_')) {
                return $current;
            }
        }

        return null;
    }

    /**
     * Run one retained-claim checkpoint or local preparation. Core refuses it
     * while a signal task has an open marked wait; the replay then completes
     * with the confirmation instead (.github#525).
     *
     * @param callable(): array<string, mixed> $operation
     * @return array<string, mixed>
     */
    private static function clockGuarded(callable $operation): array
    {
        try {
            $receipt = $operation();
        } catch (ServerException $error) {
            if ($error->reason === ConditionClockCompletionRequired::REASON) {
                throw new ConditionClockCompletionRequired($error->getMessage(), previous: $error);
            }
            throw $error;
        }
        if (($receipt['reason'] ?? null) === ConditionClockCompletionRequired::REASON) {
            throw new ConditionClockCompletionRequired('The Server requires the workflow task completion before this retained-claim operation.');
        }

        return $receipt;
    }

    /**
     * Another claim of this workflow task is open. That happens after a lost answer: the Server had
     * refused or released the first copy of a completion, and by the time the second copy arrives
     * another worker has the task. A failure report would be refused in the same way.
     */
    private function isTaskHandedOn(string $taskKind, Throwable $exception): bool
    {
        return $this->managedRun && $taskKind === 'workflow' && $exception instanceof ServerException && $exception->status === 409
            && in_array($exception->reason, ['lease_owner_mismatch', 'workflow_task_attempt_mismatch'], true);
    }

    private function isTaskAuthorityLost(string $taskKind, string $taskId, Throwable $exception, ?int $workflowTaskAttempt = null): bool
    {
        if (!$exception instanceof ServerException || $exception->status !== 409) {
            return false;
        }

        $details = $exception->details;
        if ($details === null || array_is_list($details)) {
            return false;
        }

        $taskIdField = $taskKind === 'query' ? 'query_task_id' : 'task_id';
        if (($details[$taskIdField] ?? null) !== $taskId) {
            return false;
        }

        $reason = $exception->reason;

        return match ($taskKind) {
            'workflow' => ($reason === 'run_closed'
                    && ($details['can_continue'] ?? null) === false
                    && in_array($details['task_status'] ?? null, ['cancelled', 'completed'], true))
                || ($reason === 'task_not_leased'
                    && in_array($details['task_status'] ?? null, ['cancelled', 'completed'], true))
                // The Server recorded nothing and already offers this task again: it was not leased any
                // more, or its history moved on (update_queued_behind_wake, signal_queued_behind_selection).
                || (($reason === 'task_not_leased' || ($details['recorded'] ?? null) === false)
                    && ($details['task_status'] ?? null) === 'ready' && $workflowTaskAttempt !== null
                    && ($details['workflow_task_attempt'] ?? null) === $workflowTaskAttempt)
                || ($this->isTaskHandedOn($taskKind, $exception) && $workflowTaskAttempt !== null
                    && ($details['workflow_task_attempt'] ?? null) === $workflowTaskAttempt)
                || ($reason === 'lease_expired' && $workflowTaskAttempt !== null
                    && ($details['workflow_task_attempt'] ?? null) === $workflowTaskAttempt
                    && ($details['task_status'] ?? null) === 'leased'
                    && ($details['lease_owner'] ?? null) === $this->workerId),
            'activity' => (in_array($reason, ['run_cancelled', 'run_terminated'], true)
                    && ($details['can_continue'] ?? null) === false
                    && ($details['task_status'] ?? null) === 'cancelled')
                || $this->isRunClosedActivityRefusal($exception),
            'query' => $reason === 'query_task_timed_out'
                && ($details['outcome'] ?? null) === 'rejected',
            default => false,
        };
    }

    /**
     * The run closed (complete, fail or continue-as-new) after this activity
     * was claimed, so its outcome or failure report is refused with run_closed
     * and nothing is recorded on the closed run (Workflow #1117, Server #1193).
     * The refusal is final: the outcome is never retried or re-reported.
     */
    private function isRunClosedActivityRefusal(ServerException $exception): bool
    {
        $details = $exception->details;

        return $exception->status === 409
            && $exception->reason === 'run_closed'
            && $details !== null && !array_is_list($details)
            && ($details['reason'] ?? null) === 'run_closed'
            && ($details['recorded'] ?? null) === false;
    }

    /**
     * An abandon-policy activity its run left running at close still closes
     * with its own outcome; the Server answers run_closed because nothing is
     * appended to the closed run. That is success for this Worker. Any other
     * run_closed refusal means the close cancelled the activity.
     */
    private function settleRunClosedActivityRefusal(string $taskKind, string $taskId, Throwable $failure): bool
    {
        if ($taskKind !== 'activity' || !$failure instanceof ServerException || !$this->isRunClosedActivityRefusal($failure)) {
            return false;
        }
        $activityStatus = $failure->details['activity_status'] ?? null;
        $kept = in_array($activityStatus, ['completed', 'failed'], true);
        if (!$kept) {
            $this->taskObservation?->outcome('aborted');
        }
        $this->diagnostic('worker.activity_run_closed', [
            'task_id' => $taskId,
            'activity_attempt_id' => $failure->details['activity_attempt_id'] ?? null,
            'reason' => 'run_closed',
            'activity_status' => $activityStatus,
            'message' => $kept
                ? 'The workflow run closed and left this activity running; its outcome closed the activity and is not recorded on the closed run.'
                : 'The workflow run closed and cancelled this activity; its outcome was not recorded and will not be retried.',
        ], $kept ? 'info' : 'warning');

        return true;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>> The update's scope requests, then its outcome.
     */
    private function executeUpdate(string $workflowType, string $updateId, array $history, array $task): array
    {
        $accepted = [];
        foreach (array_reverse($history) as $event) {
            if (($event['event_type'] ?? $event['type'] ?? null) !== 'UpdateAccepted') {
                continue;
            }
            $payload = isset($event['payload']) && is_array($event['payload']) ? $event['payload'] : [];
            if (($payload['update_id'] ?? null) === $updateId) {
                $accepted = $payload;
                break;
            }
        }
        $updateName = (string) ($accepted['update_name'] ?? $task['update_name'] ?? '');
        $handler = $this->updates[$workflowType][$updateName] ?? null;
        if ($handler === null) {
            return [[
                'type' => 'fail_update',
                'update_id' => $updateId,
                'message' => "No update handler is registered for {$workflowType}.{$updateName}.",
                'exception_type' => 'UnknownUpdate',
                'non_retryable' => true,
            ]];
        }
        $context = new QueryContext(
            (string) ($task['workflow_id'] ?? ''),
            (string) ($task['run_id'] ?? ''),
            $history,
            $task,
        );
        // sdk-php#704: an update handler may cancel a scope in its completion.
        $context->allowScopeRequests($this->cancellationScopesEnabled() && $this->cancellationScopeCapability !== null);
        $bound = false;
        try {
            $arguments = $this->bindUpdateArguments(
                $handler, $workflowType, $updateName, $accepted['arguments'] ?? $task['arguments'] ?? null,
            );
            $bound = true;

            $outcome = [
                'type' => 'complete_update',
                'update_id' => $updateId,
                'result' => $this->client->payloadCodec()->envelope($handler($context, ...$arguments)),
            ];
            // Scope requests precede the outcome: the Server records each at
            // the next authored sequence and the update outcome after them.
            $requests = array_map(
                fn (WorkflowCommand $request): array => $request->toWire($this->client->payloadCodec(), $this->taskQueue),
                $context->scopeRequests(),
            );

            return [...$requests, $outcome];
        } catch (Throwable $exception) {
            if (!$bound) {
                // Caller input, not a worker fault: settle the update with fixed text and keep the run moving.
                $exception = self::updateArgumentRefusal($exception, $workflowType, $updateName);
            }
            $this->handlerFailure('update', "{$workflowType}.{$updateName}", $exception);

            return [[
                'type' => 'fail_update',
                'update_id' => $updateId,
                'message' => match (true) {
                    $exception instanceof UpdateArgumentDecodeFailed => UpdateArgumentDecodeFailed::MESSAGE,
                    $this->client->payloadProtection() === null => $exception->getMessage(),
                    default => 'Protected update failed.',
                },
                'exception_type' => $exception instanceof UpdateArgumentDecodeFailed
                    ? UpdateArgumentDecodeFailed::REASON : $exception::class,
                'non_retryable' => true,
            ]];
        }
    }

    /**
     * Turn an undecodable or unbindable claimed update input into its fixed refusal.
     * Anything else, including a missing payload key, stays a workflow-task fault.
     */
    private static function updateArgumentRefusal(Throwable $exception, string $workflowType, string $updateName): UpdateArgumentDecodeFailed
    {
        if (!($exception instanceof CodecException || $exception instanceof PayloadProtectionException
            || $exception instanceof WorkflowEntryArgumentsMismatch) || self::isPayloadProtectionUnavailable($exception)) {
            throw $exception;
        }

        return new UpdateArgumentDecodeFailed($workflowType, $updateName);
    }

    /**
     * Decode an update's argument envelope and bind it to the handler's declared parameters.
     *
     * @return list<mixed>
     */
    private function bindUpdateArguments(callable $handler, string $workflowType, string $updateName, mixed $raw): array
    {
        return WorkflowEntryArguments::validate(
            $handler, $this->decodeArguments($raw, 'update_input'), "{$workflowType}.{$updateName}",
        );
    }

    /** Key or protection outages belong to this worker, not to the recorded payload. */
    private static function isPayloadProtectionUnavailable(Throwable $exception): bool
    {
        return $exception instanceof PayloadProtectionException
            && in_array($exception->getMessage(), ['payload_key_unavailable', 'payload_protection_unavailable'], true);
    }

    /**
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    private function completeHistory(array $task, string $leaseOwner, int $attempt): array
    {
        if (isset($task['workflow_task_turn'])) {
            return $this->readTrackedWorkflowHistory($task);
        }
        $history = $this->historyFromTask($task);
        $next = isset($task['next_history_page_token']) ? (string) $task['next_history_page_token'] : '';
        while ($next !== '') {
            $page = $this->readAgainAfterOutage((string) $task['task_id'],
                fn (): array => $this->client->workflowTaskHistory((string) $task['task_id'], $leaseOwner, $attempt, $next));
            foreach (($page['history_events'] ?? []) as $event) {
                if (is_array($event)) {
                    $history[] = $event;
                }
            }
            $newNext = isset($page['next_history_page_token']) ? (string) $page['next_history_page_token'] : '';
            if ($newNext === $next) {
                throw new \RuntimeException('Workflow history pagination returned the same page token twice.');
            }
            $next = $newNext;
        }

        $workflowId = (string) ($task['workflow_id'] ?? '');
        $runId = (string) ($task['run_id'] ?? '');
        if ($workflowId === '' || $runId === '') {
            return $history;
        }

        $history = $this->stickyCache->history(
            $workflowId,
            $runId,
            $this->effectiveBuildId(),
            $history,
            is_string($task['sticky_replay_mode'] ?? null) ? $task['sticky_replay_mode'] : null,
            is_int($task['history_after_sequence'] ?? null) ? $task['history_after_sequence'] : null,
            is_int($task['history_last_sequence'] ?? null) ? $task['history_last_sequence'] : null,
        );
        if ($history === null) {
            $history = $this->authoritativeWorkflowTaskHistory($task, $leaseOwner, $attempt);
        }
        $this->stickyCache->remember($workflowId, $runId, $this->effectiveBuildId(), $history, $task);

        return $history;
    }

    /**
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    private function readTrackedWorkflowHistory(array $task, ?string $refreshToken = null, ?RequestBudget $budget = null): array
    {
        $workflowId = (string) ($task['workflow_id'] ?? '');
        $runId = (string) ($task['run_id'] ?? '');
        $build = $this->effectiveBuildId();
        $prefix = [];
        $after = $task['history_after_sequence'] ?? 0;
        if ($refreshToken === null && is_int($after) && $after > 0) {
            $cached = $this->stickyCache->cachedHistory($workflowId, $runId, $build) ?? [];
            if (count($cached) >= $after) {
                $prefix = array_slice($cached, 0, $after);
            } else {
                $refreshToken = base64_encode('0');
            }
        }
        try {
            $tracked = $this->readAgainAfterOutage((string) ($task['task_id'] ?? ''),
                fn (): TrackedWorkflowTaskHistory => $this->client->trackedWorkflowTaskHistory($task, $prefix, $refreshToken, $budget));
        } catch (Throwable $error) {
            throw new WorkflowClaimAborted('The tracked history could not be loaded for this claim.', previous: $error);
        }
        if ($this->supportedPatchIds !== null && $this->negotiatedStagedPatches()) {
            foreach ($tracked->patchStates ?? [] as $id => $state) {
                if ($state !== 'unready' && !in_array((string) $id, $this->supportedPatchIds, true)) {
                    throw new WorkflowClaimAborted('Tracked workflow claim supplied readiness for an undeclared patch.');
                }
            }
        }
        $events = $this->historyFromTask(['history_events' => $tracked->events]);
        if ($prefix !== []) {
            // The pages after the cached prefix never resend its receipts (Server #1878).
            $pages = array_slice($events, count($prefix));
            $events = [...StickyWorkflowCache::withAppliedSignalSequences(array_slice($events, 0, count($prefix)), $pages), ...$pages];
        }
        if (!StickyWorkflowCache::startsWithWorkflowStart($events)) {
            throw new WorkflowClaimAborted('Tracked workflow history must contain its original start.');
        }
        $this->trackedWorkflowHistory = $tracked;
        if ($workflowId !== '' && $runId !== '') {
            $this->stickyCache->remember($workflowId, $runId, $build, $events);
        }

        return $events;
    }

    /** @param array<string, mixed> $task
     * @return array<string, mixed>
     */
    private function taskWithTrackedWorkflowHistory(array $task): array
    {
        $history = $this->trackedWorkflowHistory;
        if ($history === null || ($task['task_id'] ?? null) !== $history->taskId
            || ($task['workflow_task_attempt'] ?? null) !== $history->attempt) {
            return $task;
        }

        return array_replace($task, [
            'last_history_sequence' => $history->lastHistorySequence,
            'workflow_task_turns' => $history->turns,
            'workflow_task_turn_inputs' => $history->applications,
            'workflow_task_pending_input' => $history->pendingInput,
            SdkBehaviorFlags::EFFECTIVE_MEMBER => $history->effectiveSdkBehaviorFlags,
        ]);
    }

    /**
     * Fetch complete durable history after a sticky cache miss.
     *
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    private function authoritativeWorkflowTaskHistory(array $task, string $leaseOwner, int $attempt): array
    {
        $history = [];
        $next = base64_encode('0');
        $seenTokens = [];
        do {
            if (isset($seenTokens[$next])) {
                throw new \RuntimeException('Authoritative workflow history pagination repeated a page token.');
            }
            $seenTokens[$next] = true;
            $page = $this->readAgainAfterOutage((string) $task['task_id'],
                fn (): array => $this->client->workflowTaskHistory((string) $task['task_id'], $leaseOwner, $attempt, $next));
            foreach (($page['history_events'] ?? []) as $event) {
                if (is_array($event)) {
                    $history[] = $event;
                }
            }
            $next = isset($page['next_history_page_token'])
                ? (string) $page['next_history_page_token']
                : '';
        } while ($next !== '');

        if (!StickyWorkflowCache::startsWithWorkflowStart($history)) {
            throw new \RuntimeException(
                'Authoritative workflow history must contain its start prefix after a sticky cache miss.',
            );
        }

        return $history;
    }

    /**
     * @param array<string, mixed> $task
     * @param list<mixed> $arguments
     * @param array<string, mixed> $options
     * @return array<string, mixed>
     */
    private function executeLocalActivity(
        array $task,
        string $activityType,
        array $arguments,
        array $options,
    ): array {
        if ($this->client->payloadProtection() !== null) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        $failureDetailsMaxBytes = $this->localActivityFailureDetailsMaxBytes;
        $this->workflowExecutedLocalActivity = true;
        $options = WorkflowCommand::canonicalLocalActivityOptions($options);
        $handler = $this->activities[$activityType] ?? null;
        if ($handler === null) {
            $message = "No local activity handler is registered for {$activityType}.";

            return [
                'outcome' => 'failed',
                'message' => $message,
                'exception_type' => \RuntimeException::class,
                'non_retryable' => true,
                'attempts' => [[
                    'attempt_id' => $this->localActivityAttemptId($task, $activityType, $arguments, 1),
                    'attempt_number' => 1,
                    'outcome' => 'failed',
                    'duration_ms' => 0,
                    'message' => $message,
                    'exception_type' => \RuntimeException::class,
                    'non_retryable' => true,
                    'heartbeats' => [],
                ]],
            ];
        }

        $retryPolicy = $options['retry_policy'] ?? [];
        $maxAttempts = $retryPolicy['max_attempts'] ?? 1;
        $backoff = $retryPolicy['backoff_seconds'] ?? [];
        $nonRetryable = $retryPolicy['non_retryable_error_types'] ?? [];
        $startToClose = $options['start_to_close_timeout'] ?? null;
        $scheduleToClose = $options['schedule_to_close_timeout'] ?? null;
        $heartbeatTimeout = $options['heartbeat_timeout'] ?? null;
        $executionStartedAt = $this->now();
        $attempts = [];
        $localFailureSizes = [];
        $totalHeartbeatCount = 0;

        for ($attemptNumber = 1; $attemptNumber <= $maxAttempts; ++$attemptNumber) {
            $attemptId = $this->localActivityAttemptId($task, $activityType, $arguments, $attemptNumber);
            if ($scheduleToClose !== null && $this->now() - $executionStartedAt >= $scheduleToClose) {
                $message = 'Local activity schedule-to-close timeout elapsed.';
                $attempts[] = [
                    'attempt_id' => $attemptId,
                    'attempt_number' => $attemptNumber,
                    'outcome' => 'timed_out',
                    'duration_ms' => 0,
                    'message' => $message,
                    'exception_type' => LocalActivityTimedOut::class,
                    'non_retryable' => false,
                    'timeout_kind' => 'schedule_to_close',
                    'heartbeats' => [],
                ];

                return [
                    'outcome' => 'timed_out',
                    'message' => $message,
                    'exception_type' => LocalActivityTimedOut::class,
                    'non_retryable' => false,
                    'timeout_kind' => 'schedule_to_close',
                    'attempts' => $attempts,
                ];
            }
            $attemptStartedAt = $this->now();
            $lastHeartbeatAt = $attemptStartedAt;
            $heartbeats = [];
            $heartbeatCount = 0;
            try {
                if ($this->enableCooperativeCancellation) {
                    $this->assertLocalWorkflowClaimActive($task);
                }
                if ($this->shutdownRequested || ($this->claimCancellation === null && (bool) ($task['cancel_requested'] ?? false))) {
                    throw new ActivityCancelled('The workflow requested local activity cancellation.');
                }
                $localHeartbeat = function (array $details) use (
                    $task,
                    $attemptStartedAt,
                    $executionStartedAt,
                    $startToClose,
                    $scheduleToClose,
                    $heartbeatTimeout,
                    &$lastHeartbeatAt,
                    &$heartbeats,
                    &$heartbeatCount,
                    &$totalHeartbeatCount,
                ): void {
                    $now = $this->now();
                    if ($this->shutdownRequested) {
                        throw new ActivityCancelled('Worker shutdown cancelled the local activity.');
                    }
                    if ($heartbeatTimeout !== null && $now - $lastHeartbeatAt > $heartbeatTimeout) {
                        throw new LocalActivityTimedOut(
                            'heartbeat',
                            'Local activity heartbeat timeout elapsed.',
                        );
                    }
                    if ($startToClose !== null && $now - $attemptStartedAt > $startToClose) {
                        throw new LocalActivityTimedOut(
                            'start_to_close',
                            'Local activity start-to-close timeout elapsed.',
                        );
                    }
                    if ($scheduleToClose !== null && $now - $executionStartedAt > $scheduleToClose) {
                        throw new LocalActivityTimedOut(
                            'schedule_to_close',
                            'Local activity schedule-to-close timeout elapsed.',
                        );
                    }
                    if ($heartbeatCount >= self::MAX_LOCAL_ACTIVITY_HEARTBEATS_PER_ATTEMPT) {
                        throw new InvalidLocalActivityReport(sprintf(
                            'Local activity attempts may contain at most %d heartbeats.',
                            self::MAX_LOCAL_ACTIVITY_HEARTBEATS_PER_ATTEMPT,
                        ));
                    }
                    if ($totalHeartbeatCount >= self::MAX_LOCAL_ACTIVITY_HEARTBEATS) {
                        throw new InvalidLocalActivityReport(sprintf(
                            'Local activity reports may contain at most %d heartbeats.',
                            self::MAX_LOCAL_ACTIVITY_HEARTBEATS,
                        ));
                    }
                    try {
                        $this->client->payloadCodec()->encode($details);
                    } catch (Throwable $exception) {
                        throw new InvalidLocalActivityReport(sprintf(
                            'Local activity heartbeat details could not be encoded with the %s payload codec.',
                            $this->client->payloadCodec()->name(),
                        ), previous: $exception);
                    }
                    try {
                        json_encode($details, JSON_THROW_ON_ERROR);
                    } catch (Throwable $exception) {
                        throw new InvalidLocalActivityReport(
                            'Local activity heartbeat details could not be encoded for the HTTP JSON wire boundary.',
                            previous: $exception,
                        );
                    }
                    $this->renewWorkflowTaskLease(
                        (string) ($task['task_id'] ?? ''),
                        (string) ($task['lease_owner'] ?? $this->workerId),
                        (int) ($task['workflow_task_attempt'] ?? 1),
                    );
                    if ($this->enableCooperativeCancellation) {
                        $this->assertLocalWorkflowClaimActive($task, renew: false);
                    }
                    $lastHeartbeatAt = $now;
                    ++$heartbeatCount;
                    ++$totalHeartbeatCount;
                    $previousElapsed = $heartbeats === []
                        ? 0
                        : (int) $heartbeats[array_key_last($heartbeats)]['elapsed_ms'];
                    $heartbeats[] = [
                        'details' => $details,
                        'elapsed_ms' => max(
                            $previousElapsed,
                            max(0, (int) round(($now - $attemptStartedAt) * 1000)),
                        ),
                    ];
                };
                $callback = fn (\Closure $heartbeat): mixed => $this->invokeActivity($handler, new ActivityContext(
                    $this->client, (string) ($task['task_id'] ?? ''), $attemptId,
                    (string) ($task['lease_owner'] ?? $this->workerId), $activityType, $attemptNumber,
                    localHeartbeat: $heartbeat,
                    taskMetadata: ['workflow_instance_id' => $task['workflow_id'] ?? null, 'workflow_run_id' => $task['run_id'] ?? null],
                ), $arguments, ['activity_id' => null] + ExecutionTelemetry::taskFields($task, $this->client->namespace, $this->taskQueue), true);
                if ($this->enableCooperativeCancellation) {
                    $nextRenewal = 0.0;
                    $check = function (bool $force) use ($task, &$nextRenewal, $attemptStartedAt,
                        $executionStartedAt, $startToClose, $scheduleToClose, $heartbeatTimeout, &$lastHeartbeatAt): void {
                        $renew = $force || hrtime(true) / 1e9 >= $nextRenewal;
                        $this->assertLocalWorkflowClaimActive($task, renew: $renew);
                        if ($renew) {
                            $nextRenewal = hrtime(true) / 1e9 + 1;
                        }
                        $now = $this->now();
                        if ($heartbeatTimeout !== null && $now - $lastHeartbeatAt > $heartbeatTimeout) {
                            throw new LocalActivityTimedOut('heartbeat', 'Local activity heartbeat timeout elapsed.');
                        }
                        if ($startToClose !== null && $now - $attemptStartedAt > $startToClose) {
                            throw new LocalActivityTimedOut('start_to_close', 'Local activity start-to-close timeout elapsed.');
                        }
                        if ($scheduleToClose !== null && $now - $executionStartedAt > $scheduleToClose) {
                            throw new LocalActivityTimedOut('schedule_to_close', 'Local activity schedule-to-close timeout elapsed.');
                        }
                        try {
                            $this->heartbeatIfDue();
                        } catch (Throwable $error) {
                            throw new WorkflowClaimAborted('Worker registration heartbeat failed during local execution.', previous: $error);
                        }
                    };
                    $result = (new CooperativeActivityExecutor(
                        $this->client->payloadCodec(), localFailureDetailsMaxBytes: $failureDetailsMaxBytes,
                    ))->execute(
                        $callback,
                        static function (array $details) use ($localHeartbeat): mixed {
                            $localHeartbeat($details);
                            return null;
                        },
                        $check,
                        function (int $relay, int $callback) use ($task, $attemptId, $activityType): void {
                            $this->diagnostic('worker.activity_process_started', [
                                'task_id' => $task['task_id'] ?? '', 'activity_attempt_id' => $attemptId,
                                'activity_type' => $activityType,
                                'relay_pid' => $relay, 'callback_pid' => $callback, 'local' => true,
                            ]);
                        },
                    );
                } else {
                    $result = $callback($localHeartbeat);
                }
                if ($this->enableCooperativeCancellation) {
                    // Check the lease and request before the result can be encoded or reported.
                    $this->assertLocalWorkflowClaimActive($task);
                }
                $elapsed = $this->now() - $attemptStartedAt;
                if ($heartbeatTimeout !== null && $this->now() - $lastHeartbeatAt > $heartbeatTimeout) {
                    throw new LocalActivityTimedOut('heartbeat', 'Local activity heartbeat timeout elapsed.');
                }
                if ($startToClose !== null && $elapsed > $startToClose) {
                    throw new LocalActivityTimedOut(
                        'start_to_close',
                        'Local activity start-to-close timeout elapsed.',
                    );
                }
                if ($scheduleToClose !== null && $this->now() - $executionStartedAt > $scheduleToClose) {
                    throw new LocalActivityTimedOut(
                        'schedule_to_close',
                        'Local activity schedule-to-close timeout elapsed.',
                    );
                }
                $attempts[] = [
                    'attempt_id' => $attemptId,
                    'attempt_number' => $attemptNumber,
                    'outcome' => 'completed',
                    'duration_ms' => max(0, (int) round($elapsed * 1000)),
                    'heartbeats' => $heartbeats,
                ];

                return $this->client->normalizeLocalFailure(['outcome' => 'completed', 'result' => $result, 'attempts' => $attempts], $localFailureSizes);
            } catch (Throwable $exception) {
                if ($exception instanceof WorkflowClaimAborted || $exception instanceof FailureReportRefused) {
                    throw $exception;
                }
                if ($exception instanceof ServerException && $exception->isStorageAdmissionFailure()) {
                    throw $exception;
                }
                if ($exception instanceof ActivityExecutionFailure && $exception->storageAdmissionFailure) {
                    throw new WorkflowClaimAborted('Activity callback received a storage admission refusal.', previous: $exception);
                }
                $timeoutKind = $exception instanceof LocalActivityTimedOut ? $exception->timeoutKind
                    : ($exception instanceof ActivityExecutionFailure ? $exception->timeoutKind : null);
                $timedOut = $timeoutKind !== null;
                $cancelled = $exception instanceof ActivityCancelled
                    || ($exception instanceof ActivityExecutionFailure && $exception->cancelled);
                $invalidExecutionReport = $exception instanceof ActivityExecutionFailure
                    && ($exception->invalidReport || $exception->duringEncoding);
                $classification = $exception instanceof ActivityExecutionFailure || $exception instanceof InvalidLocalActivityReport
                    || $timedOut || $cancelled ? null : ActivityFailureClassification::fromThrowable($exception);
                $type = match (true) {
                    $invalidExecutionReport => InvalidLocalActivityReport::class,
                    $exception instanceof ActivityExecutionFailure => $exception->originalType,
                    $classification !== null => $classification->cause->failureType,
                    default => $exception::class,
                };
                $message = trim($classification?->cause->getMessage() ?? $exception->getMessage());
                $invalidFailureMetadata = false;
                try {
                    json_encode([
                        'message' => $message,
                        'exception_type' => $type,
                    ], JSON_THROW_ON_ERROR);
                } catch (Throwable) {
                    $invalidFailureMetadata = true;
                    $message = 'Local activity failure metadata could not be encoded for the HTTP JSON wire boundary.';
                    $type = InvalidLocalActivityReport::class;
                    $timedOut = false;
                    $cancelled = false;
                    $timeoutKind = null;
                }
                if (strlen($type) > self::MAX_LOCAL_ACTIVITY_EXCEPTION_TYPE_BYTES) {
                    $invalidFailureMetadata = true;
                    $message = 'Local activity failure metadata exceeded the published exception type limit.';
                    $type = InvalidLocalActivityReport::class;
                    $timedOut = false;
                    $cancelled = false;
                    $timeoutKind = null;
                }
                $invalidReport = $exception instanceof InvalidLocalActivityReport || $invalidFailureMetadata || $invalidExecutionReport;
                $applicationNonRetryable = $exception instanceof ActivityExecutionFailure
                    ? $exception->nonRetryable : ($classification->nonRetryable ?? false);
                $isNonRetryable = $cancelled || $invalidReport || $applicationNonRetryable || in_array($type, $nonRetryable, true);
                $retry = ! $cancelled && ! $isNonRetryable && $attemptNumber < $maxAttempts;
                // Past the end of the list, repeat its final entry, as server-scheduled activities do.
                $backoffSeconds = $retry && $backoff !== []
                    ? max(0, (int) ($backoff[min($attemptNumber, count($backoff)) - 1])) : 0;
                if ($retry
                    && $scheduleToClose !== null
                    && $this->now() - $executionStartedAt + $backoffSeconds >= $scheduleToClose
                ) {
                    $retry = false;
                    $backoffSeconds = 0;
                }
                if ($message === '') {
                    $message = "Local activity failed with {$type}.";
                }
                $sourceBytes = $exception instanceof ActivityExecutionFailure
                    ? ($exception->originalDiagnostics['truncation']['fields']['message']['original_bytes'] ?? null) : null;
                $localFailureSizes['attempts'][$attemptNumber - 1] = is_int($sourceBytes)
                    ? max($sourceBytes, strlen($message)) : strlen($message);
                $attempt = [
                    'attempt_id' => $attemptId,
                    'attempt_number' => $attemptNumber,
                    'outcome' => $cancelled ? 'cancelled' : ($timedOut ? 'timed_out' : 'failed'),
                    'duration_ms' => max(0, (int) round(($this->now() - $attemptStartedAt) * 1000)),
                    'message' => $message,
                    'exception_type' => $type,
                    'non_retryable' => $isNonRetryable,
                    'heartbeats' => $heartbeats,
                ];
                if ($timeoutKind !== null) {
                    $attempt['timeout_kind'] = $timeoutKind;
                }
                if ($retry) {
                    $attempt['retry_reason'] = $timedOut ? 'timeout' : 'failure';
                    $attempt['backoff_seconds'] = $backoffSeconds;
                }
                $attempts[] = $attempt;
                if ($retry) {
                    if ($backoffSeconds > 0) {
                        if ($this->enableCooperativeCancellation) {
                            $until = hrtime(true) / 1e9 + $backoffSeconds;
                            while (hrtime(true) / 1e9 < $until) {
                                $this->assertLocalWorkflowClaimActive($task);
                                usleep((int) min(1_000_000, max(1, ($until - hrtime(true) / 1e9) * 1_000_000)));
                            }
                        } else {
                            ($this->sleeper)($backoffSeconds * 1_000_000);
                        }
                    }
                    continue;
                }

                $localFailureSizes['message'] = $localFailureSizes['attempts'][$attemptNumber - 1];
                $failureDetails = match (true) {
                    $failureDetailsMaxBytes === null || $timedOut || $cancelled || $invalidReport => null,
                    $exception instanceof ActivityExecutionFailure => $exception->localFailureDetails,
                    $classification !== null => LocalActivityFailureDetails::encode(
                        $this->client->payloadCodec(), $classification->cause->details, $failureDetailsMaxBytes,
                    ),
                    default => null,
                };
                return $this->client->normalizeLocalFailure([
                    'outcome' => $cancelled ? 'cancelled' : ($timedOut ? 'timed_out' : 'failed'),
                    'message' => $message,
                    'exception_type' => $type,
                    'non_retryable' => $isNonRetryable,
                    ...($timeoutKind === null ? [] : ['timeout_kind' => $timeoutKind]),
                    ...($failureDetails === null ? [] : ['failure_details' => $failureDetails]),
                    'attempts' => $attempts,
                ], $localFailureSizes);
            }
        }

        throw new \LogicException('Local activity retry loop exhausted without a terminal outcome.');
    }

    /** @param array<string, mixed> $task */
    private function assertLocalWorkflowClaimActive(array $task, bool $renew = true): void
    {
        if ($this->shutdownRequested) {
            throw new WorkflowClaimRevoked('worker_shutdown', 'Worker shutdown abandoned its local workflow claim.');
        }
        $this->assertCancellationDeadline();
        if ($renew) {
            try {
                if (!$this->renewWorkflowTaskLease((string) $task['task_id'],
                    (string) ($task['lease_owner'] ?? $this->workerId), (int) ($task['workflow_task_attempt'] ?? 1))) {
                    throw new WorkflowClaimRevoked('worker_shutdown', 'Local workflow claim was not renewed.');
                }
            } catch (WorkflowClaimAborted $error) {
                throw $error;
            } catch (Throwable $error) {
                if ($this->isTaskAuthorityLost('workflow', (string) $task['task_id'], $error, (int) ($task['workflow_task_attempt'] ?? 1))) {
                    throw new WorkflowClaimRevoked('terminal_task_fence', 'Local workflow claim has closed.', previous: $error);
                }
                throw new WorkflowClaimAborted('Local workflow claim renewal failed.', previous: $error);
            }
        }
        $this->assertCancellationDeadline();
        if ($this->claimCancellation !== null
            && $this->claimDeliveredCancellationId !== $this->claimCancellation->requestId) {
            throw new CooperativeCancellationObserved('Cooperative request observed on the actual task heartbeat.');
        }
    }

    private function assertCancellationDeadline(): void
    {
        if ($this->claimCancellation !== null
            && $this->now() >= (float) (new \DateTimeImmutable($this->claimCancellation->cleanupDeadlineAt))->format('U.u')) {
            throw new WorkflowClaimRevoked('cleanup_deadline_expired', 'The original cooperative cleanup deadline elapsed.');
        }
    }

    /**
     * @param array<string, mixed> $task
     * @param list<mixed> $arguments
     */
    private function localActivityAttemptId(
        array $task,
        string $activityType,
        array $arguments,
        int $attemptNumber,
    ): string {
        $this->lastLocalActivity = $activityType;
        return hash('sha256', implode("\0", [
            (string) ($task['task_id'] ?? ''),
            $activityType,
            (string) $attemptNumber,
            $this->client->payloadCodec()->encode($arguments),
        ]));
    }

    /**
     * @param array<string, mixed> $task
     * @return array{
     *     worker_id: string,
     *     workflow_id: string,
     *     run_id: string,
     *     build_id: string,
     *     ttl_seconds: int,
     *     metrics: array{hit: int, miss: int, eviction: int, forced_cold_replay: int},
     *     history_last_sequence?: int
     * }|null
     */
    private function stickyCacheClaim(array $task): ?array
    {
        if ((string) ($task['workflow_id'] ?? '') === '' || (string) ($task['run_id'] ?? '') === '') {
            return null;
        }

        $claim = [
            'worker_id' => $this->workerId,
            'workflow_id' => (string) $task['workflow_id'],
            'run_id' => (string) $task['run_id'],
            'build_id' => $this->effectiveBuildId(),
            'ttl_seconds' => $this->stickyCache->ttlSeconds(),
            'metrics' => $this->stickyCache->metrics(),
        ];
        // sticky_history_suffix v1 (server#1017): the Server sends the next suffix after exactly this sequence.
        $last = $this->stickyHistorySuffixSupported
            ? $this->stickyCache->lastSequence($claim['workflow_id'], $claim['run_id'], $claim['build_id']) : null;
        if ($last !== null) {
            $claim['history_last_sequence'] = $last;
        }

        return $claim;
    }

    private function effectiveBuildId(): string
    {
        return $this->buildId !== null && trim($this->buildId) !== ''
            ? trim($this->buildId)
            : SdkIdentity::registration();
    }

    /** @param array<string, mixed> $task */
    private function trackWorkerSessionFromTask(array $task): void
    {
        $session = $task['worker_session'] ?? null;
        if (! is_array($session) || ! is_string($session['session_id'] ?? null)) {
            return;
        }
        try {
            $options = new WorkerSessionOptions(
                sessionId: $session['session_id'],
                queue: is_string($session['queue'] ?? null) ? $session['queue'] : null,
                requirements: is_array($session['requirements'] ?? null) ? $session['requirements'] : [],
                leaseSeconds: is_int($session['lease_seconds'] ?? null) ? $session['lease_seconds'] : 120,
                ttlSeconds: is_int($session['ttl_seconds'] ?? null) ? $session['ttl_seconds'] : 1800,
                maxConcurrentActivities: is_int($session['max_concurrent_activities'] ?? null)
                    ? $session['max_concurrent_activities']
                    : 1,
            );
            $this->activeWorkerSessions[$options->sessionId] = $options;
        } catch (\InvalidArgumentException $exception) {
            $this->diagnostic('worker.session_invalid', ['exception' => $exception], 'warning');
        }
    }

    private function closeWorkerSessions(): void
    {
        foreach ($this->activeWorkerSessions as $options) {
            try {
                $this->client->closeWorkerSession($this->workerId, $options->sessionId, 'worker_shutdown');
            } catch (Throwable $exception) {
                $this->diagnostic('worker.session_close_failed', [
                    'session_id' => $options->sessionId,
                    'exception' => $exception,
                ], 'warning');
            }
        }
        $this->activeWorkerSessions = [];
    }

    /**
     * Hand the qualification observer a copy of one attempt's replay input or
     * completion commands. Inert without an observer; observer failures never
     * change the task's outcome.
     *
     * @param list<array<string, mixed>> $items
     */
    private function notifyDeliveredWorkflowHistory(string $kind, string $taskId, int $attempt, array $items): void
    {
        if ($this->deliveredWorkflowHistoryObserver === null) {
            return;
        }
        try {
            ($this->deliveredWorkflowHistoryObserver)($kind, $taskId, $attempt, $items);
        } catch (Throwable) {
            // Evidence capture is best effort; the qualifier refuses an incomplete witness.
        }
    }

    /**
     * @param array<string, mixed> $task
     * @return list<array<string, mixed>>
     */
    private function historyFromTask(array $task): array
    {
        $raw = $task['history_events'] ?? $task['history'] ?? [];
        $history = [];
        if (is_array($raw)) {
            foreach ($raw as $event) {
                if (is_array($event)) {
                    $history[] = $event;
                }
            }
        }

        return $history;
    }

    /** @return list<mixed> */
    private function protectedCommandArguments(
        callable $handler, string $name, mixed $recorded, mixed $raw, string $boundary,
    ): array {
        if ($this->client->payloadProtection() === null || ! is_array($raw) || ! is_string($raw['blob'] ?? null)) {
            throw new PayloadProtectionException('payload_protection_required');
        }
        PayloadProtection::assertFrame($raw['blob']);
        $hasContext = $boundary !== 'signal_input';
        $local = $this->commandHandlerContracts([$name => $handler], $hasContext ? QueryContext::class : null)[0];
        $values = $this->client->decodePayload($raw, $boundary);
        if (! is_array($values) || ! array_is_list($values)
            || ($recorded !== null && self::canonicalCommandContract($recorded) !== self::canonicalCommandContract($local))) {
            throw new WorkflowEntryArgumentsMismatch($name, 'argument_type_mismatch', 'arguments');
        }
        $parameters = $local['parameters'];
        $variadic = $parameters !== [] && $parameters[count($parameters) - 1]['variadic'];
        if (!$variadic && count($values) > count($parameters)) {
            throw new WorkflowEntryArgumentsMismatch($name, 'argument_count_mismatch', 'arguments');
        }
        WorkflowEntryArguments::validate($handler, $values, $name, $hasContext);

        return $values;
    }

    private static function canonicalCommandContract(mixed $value): mixed
    {
        if (! is_array($value)) {
            return $value;
        }
        if (! array_is_list($value)) {
            ksort($value);
        }

        return array_map(self::canonicalCommandContract(...), $value);
    }

    /** @return list<mixed> */
    private function decodeArguments(mixed $raw, string $boundary = 'update_input'): array
    {
        if ($this->client->payloadProtection() !== null) {
            $decoded = $this->client->decodePayload($raw, $boundary);
        } else {
            if ($raw === null) {
                return [];
            }
            $decoded = (is_array($raw) || is_string($raw))
                ? $this->client->payloadCodec()->decodeEnvelope($raw)
                : $raw;
        }

        return is_array($decoded) && array_is_list($decoded) ? $decoded : [$decoded];
    }

    /** @param array<string, mixed> $task */
    private function assertSupportedTaskPayloadCodec(array $task): void
    {
        $this->client->assertPayloadNamespace($task);
        $codec = $task['payload_codec'] ?? null;
        if ($codec === 'avro') {
            return;
        }

        $rendered = !array_key_exists('payload_codec', $task)
            ? 'missing'
            : (is_string($codec) ? sprintf('"%s"', $codec) : get_debug_type($codec));

        throw new CodecException(sprintf(
            'unsupported_payload_codec: worker task payload_codec %s is not supported by Durable Workflow 2.0; use payload_codec="avro" with the fixed Avro Value schema and single-object framing. JSON remains the HTTP document transport, not a workflow payload codec.',
            $rendered,
        ));
    }

    /** @phpstan-impure */
    private function preparePoll(int $requestedTimeoutSeconds): int
    {
        $timeoutSeconds = max(0, min(60, $requestedTimeoutSeconds));
        if (!$this->registered) {
            return $timeoutSeconds;
        }

        // A synchronous worker cannot heartbeat while a long poll is blocked.
        // Leave a one-second reserve when possible, then refresh early when
        // the next request would otherwise carry the worker to its cadence.
        $maxPollTimeoutSeconds = max(1, $this->heartbeatIntervalSeconds - 1);
        $timeoutSeconds = min($timeoutSeconds, $maxPollTimeoutSeconds);
        $elapsed = $this->elapsedSinceHeartbeat();
        if ($this->heartbeatIntervalSeconds > 1
            && $timeoutSeconds > 0
            && $elapsed + $timeoutSeconds >= $this->heartbeatIntervalSeconds) {
            $this->heartbeat();
        } else {
            $this->heartbeatIfDue();
        }

        // An idle worker must refresh its existing registration before another
        // acquisition can race ahead of a failed heartbeat's retry deadline.
        // This does not run while a task is already being executed, and the
        // heartbeat API retains the Server's fencing and rollout decisions.
        while ($this->heartbeatRetryAttempt > 0 && !$this->shutdownRequested) {
            $this->waitForTransientRetry(max(0.0, $this->heartbeatRetryAt - $this->now()));
            if ($this->heartbeatRetryAttempt > 0 && !$this->shutdownRequested) {
                $this->heartbeat();
            }
        }

        return min($timeoutSeconds, max(1, $this->heartbeatIntervalSeconds - 1));
    }

    private function heartbeatIfDue(?RequestBudget $budget = null): void
    {
        if (!$this->registered || $this->shutdownRequested || $this->activityLeaseProcess !== null) {
            return;
        }

        if ($this->elapsedSinceHeartbeat() < $this->heartbeatIntervalSeconds) {
            return;
        }

        $this->heartbeat($budget);
    }

    private function prepareActivityLeaseMaintenance(): void
    {
        if (!$this->activityLeaseRenewalSupported || $this->activities === []) {
            return;
        }
        if (!ActivityLeaseProcess::available()) {
            throw new ActivityLeaseMaintenanceException('Automatic activity lease maintenance requires PHP CLI proc_open.');
        }
        $this->client->activityLeaseProcessConfiguration();
    }

    /**
     * An activity claim delivered after shutdown began is never started, so its
     * callback count stays zero. Its lease binding stops now; run() then
     * deregisters, and the Server settles the attempt through its retry policy
     * as `worker_deregistered` (or as `lease_expired` if the Worker is stopped
     * first). The replacement attempt keeps the activity's identity.
     *
     * @param array<string, mixed> $task
     */
    private function leaveActivityClaimForShutdown(array $task): void
    {
        $this->stopActivityLease();
        $this->claimingActivityTask = null;
        $this->diagnostic('worker.shutdown_claim_unstarted', [
            'worker_id' => $this->workerId,
            'task_kind' => 'activity',
            'task_id' => $task['task_id'] ?? null,
            'activity_attempt_id' => $task['activity_attempt_id'] ?? $task['attempt_id'] ?? null,
        ], 'warning');
    }

    /**
     * Release an activity claim this Worker can no longer maintain, so the
     * Server retries it under the activity's retry policy or records a typed
     * `worker_lost` failure now, instead of holding the attempt until its
     * lease expires. The Server fences the attempt: if the lease already
     * moved on, it refuses and nothing changes. Never throws.
     *
     * Only a stopped execution is released, and only before $deadline (the
     * claim's conservative grant, less a margin): past it the Server's lease
     * expiry settles the attempt, and two executions can never overlap.
     *
     * @param array<string, mixed> $task
     */
    private function releaseAbandonedActivityClaim(array $task, string $reason, float $deadline): void
    {
        if (hrtime(true) / 1e9 >= $deadline - self::RELEASE_MARGIN_SECONDS) {
            return;
        }
        // Only a loss this Worker caused. When the Server answered (refused,
        // cancelled, expired or timed out the attempt) it already owns the
        // outcome, and a Worker failure could misstate it.
        if (!self::activityLossByWorker($reason)) {
            return;
        }
        $taskId = $task['task_id'] ?? null;
        $attemptId = $task['activity_attempt_id'] ?? $task['attempt_id'] ?? null;
        $leaseOwner = $task['lease_owner'] ?? $this->workerId;
        if (!is_string($taskId) || $taskId === '' || !is_string($attemptId) || $attemptId === ''
            || !is_string($leaseOwner) || $leaseOwner === '') {
            return;
        }
        $outcome = 'released';
        $cause = null;
        try {
            $client = $this->client->supportsBoundedWorkerRequests() ? $this->client->withBoundedWorkerRequests() : $this->client;
            $client->failActivityTask($taskId, $attemptId, $leaseOwner,
                'The Worker could not maintain this activity attempt\'s lease ('.$reason.') and released it.',
                ActivityFailed::WORKER_LOST_TYPE, details: ['reason' => ActivityFailed::WORKER_LOST_TYPE, 'cause' => $reason],
                budget: $client === $this->client ? null : new RequestBudget(10), failureClass: ActivityFailed::WORKER_LOST_CLASS);
        } catch (Throwable $error) {
            $outcome = 'release_refused';
            $cause = $error instanceof ServerException ? $error->reason : $error::class;
        }
        try {
            $this->diagnostic('worker.claim_released', ['task_kind' => 'activity', 'task_id' => $taskId,
                'activity_attempt_id' => $attemptId, 'reason' => $reason, 'outcome' => $outcome,
                'cause_reason' => $cause], 'warning');
        } catch (Throwable) {
            // A diagnostic failure cannot change the released claim.
        }
    }

    /**
     * Start lease maintenance for a leased activity attempt: one delivered as
     * an ordinary claim, or a provisional delivery once admitted.
     *
     * @param array<string, mixed> $task
     */
    private function startActivityLeaseMaintenance(array $task, mixed $serverTime, ?float $startedAt): ActivityLeaseProcess
    {
        // Recorded before anything can refuse it, so no refusal drops it silently.
        $this->claimingActivityTask = $task;
        $this->claimingActivityDeadline = $this->conservativeActivityDeadline($task, $serverTime, $startedAt);
        if ($this->activityLeaseProcess !== null) {
            throw new WorkflowClaimRevoked('activity_supervisor_conflict', 'A previous activity supervisor is still active.');
        }
        $presence = ['registered' => $this->registered, 'heartbeat_interval' => $this->heartbeatIntervalSeconds,
            'presence_due_in' => max(0.0, $this->heartbeatIntervalSeconds - $this->elapsedSinceHeartbeat()),
            'poll_started_at' => $startedAt];
        if ($this->activityLeaseHelper === null) {
            $this->activityLeaseHelper = new ActivityLeaseProcess($this->client, $task, $this->workerId,
                $this->taskQueue, $serverTime, hrtime(true) / 1e9, $presence);
        } else {
            $this->activityLeaseHelper->start($this->client, $task, $this->workerId,
                $this->taskQueue, $serverTime, hrtime(true) / 1e9, $presence);
        }
        $this->activityLeaseProcess = $this->activityLeaseHelper;
        $this->unbindActivityLease = $this->client->bindActivityLease($this->activityLeaseProcess);

        return $this->activityLeaseProcess;
    }

    /**
     * Settle a provisional activity delivery (`admission_required: true`,
     * server#1598) before its activity can run.
     *
     * A draining Worker releases it, so it returns to its queue without a
     * failure or retry. Otherwise the Worker admits it, which records
     * `ActivityStarted`, and continues with the grant's lease and deadlines,
     * whose maintenance is anchored at admission.
     * The request is bounded by the provisional lease, and one ambiguous
     * failure is retried with the same fence. A refusal (409: expired,
     * released, cancelled or stale) or an expired reservation abandons the
     * delivery without running it; the Server returns an unadmitted
     * reservation to its queue when its provisional lease expires.
     *
     * @param array<string, mixed> $poll
     * @param array<string, mixed> $task
     * @return array<string, mixed>|null the admitted task, or null when nothing may run
     */
    private function settleProvisionalActivity(array $poll, array $task): ?array
    {
        $requested = $this->activityPollStartedAt;
        $pollReceived = hrtime(true) / 1e9;
        $this->activityPollStartedAt = null;
        $context = ['worker_id' => $this->workerId, 'task_id' => $task['task_id'] ?? null,
            'activity_attempt_id' => $task['activity_attempt_id'] ?? null];
        $token = $this->client->activityDeliveryRegistrationToken($this->workerId);
        $deadline = $requested === null ? null
            : ActivityDelivery::reservationDeadline($poll['server_time'] ?? null, $task['lease_expires_at'] ?? null, $requested);
        try {
            [$taskId, $attemptId, $owner, $attempt] = ActivityDelivery::fence($task, $this->workerId);
        } catch (ServerException $error) {
            $this->diagnostic('worker.activity_delivery_invalid', $context + ['exception' => $error], 'error');

            return null;
        }
        if ($token === null || $deadline === null) {
            // Nothing can admit it; the reservation expires and returns to the queue.
            $reason = $token === null ? 'unacknowledged_registration' : 'invalid_reservation_time';
            $this->diagnostic('worker.activity_delivery_invalid', $context + ['reason' => $reason], 'error');

            return null;
        }
        $release = $this->shutdownRequested || $this->drainingCarriedLease;
        $receipt = $this->settleReservation([$taskId, $attemptId, $owner], $token, $deadline, $release, $context);
        if ($receipt === null) {
            return null;
        }
        $arrived = hrtime(true) / 1e9;
        if ($release) {
            $this->diagnostic('worker.activity_delivery_released', $context);

            return null;
        }
        $anchor = ActivityDelivery::admissionAnchor($poll['server_time'] ?? null, $pollReceived, $arrived, $receipt, $task);
        if (!ActivityDelivery::validGrant($receipt, $attempt) || $anchor === null) {
            throw new ServerException('The activity admission grant is invalid.', 200, 'invalid_activity_admission_grant', $receipt);
        }
        unset($task['admission_required']);
        $task['lease_expires_at'] = $receipt['lease_expires_at'];
        $task['deadlines'] = $receipt['deadlines'];

        // Admission starts a fresh heartbeat interval: anchor maintenance at admission, not at the poll.
        // The grant is charged from the poll's request advanced by the local wait since its reply, so it
        // never outlasts the Server's lease, and a prompt poll and admission need no confirming renewal.
        return $this->maintainAdmittedActivity($task, $anchor, $requested + ($arrived - $pollReceived));
    }

    /**
     * Start lease maintenance for an admitted attempt, or give it up as an
     * ordinary claim when maintenance cannot start.
     * @param array<string, mixed> $task
     * @return array<string, mixed>|null
     */
    private function maintainAdmittedActivity(array $task, string $anchor, float $charged): ?array
    {
        if ($this->activityLeaseRenewalSupported) {
            try {
                $this->startActivityLeaseMaintenance($task, $anchor, $charged);
            } catch (WorkflowClaimRevoked $revoked) {
                $this->stopActivityLease();
                $this->claimingActivityTask = null;
                $this->diagnostic('worker.claim_aborted', ['task_kind' => 'activity', 'task_id' => $task['task_id'],
                    'reason' => $revoked->reason, 'message' => $revoked->getMessage()], 'warning');
                $this->releaseAbandonedActivityClaim($task, $revoked->reason, $this->claimingActivityDeadline);

                return null;
            }
        }

        return $task;
    }

    /**
     * Admit or release a reservation within its provisional lease: one
     * ambiguous failure is resent with the same fence, and a refusal or the
     * lease's end gives the delivery up.
     * @param array{string, string, string} $fence task id, attempt id and lease owner
     * @param array<string, mixed> $context
     * @return array<string, mixed>|null the receipt, or null when the delivery was given up
     */
    private function settleReservation(array $fence, string $token, float $deadline, bool $release, array $context): ?array
    {
        [$taskId, $attemptId, $owner] = $fence;
        $bounded = $this->client->supportsBoundedWorkerRequests();
        for ($try = 0; ; ++$try) {
            $remaining = $deadline - hrtime(true) / 1e9;
            if ($remaining < ($bounded ? 1 : 0)) {
                $this->diagnostic('worker.activity_delivery_expired', $context, 'warning');

                return null;
            }
            $budget = $bounded ? new RequestBudget(max(1, min(3, (int) floor($remaining))), $deadline) : null;
            try {
                return $release
                    ? $this->client->releaseActivityTask($taskId, $attemptId, $owner, $token, $budget)
                    : $this->client->admitActivityTask($taskId, $attemptId, $owner, $token, $budget);
            } catch (Throwable $error) {
                if (self::failureStatus($error) === 409) {
                    $this->diagnostic('worker.activity_delivery_abandoned', $context + [
                        'operation' => $release ? 'release' : 'admit',
                        'reason' => $error instanceof ServerException ? $error->reason : null], 'warning');

                    return null;
                }
                if ($try < self::TASK_REQUEST_TRIES - 1 && TransientFailure::is($error)) {
                    // The Server answers a repeated admission of the same attempt with the same grant.
                    if ($try > 0) {
                        $this->waitForTransientRetry(TransientFailure::delay($try));
                    }
                    continue;
                }
                if (hrtime(true) / 1e9 < $deadline) {
                    throw $error;
                }
                $this->diagnostic('worker.activity_delivery_expired', $context + ['exception' => $error], 'warning');

                return null;
            }
        }
    }

    private static function failureStatus(Throwable $error): ?int
    {
        if ($error instanceof ServerException) {
            return $error->status;
        }

        return $error instanceof TransportException ? $error->status : null;
    }

    /**
     * A new claim's conservative grant end, or 0 when it cannot be read (never released then).
     * @param array<string, mixed> $task
     */
    private function conservativeActivityDeadline(array $task, mixed $serverTime, ?float $startedAt = null): float
    {
        try {
            $received = hrtime(true) / 1e9;
            [$authority] = ActivityLeaseAuthority::capturePollGrant($task, $this->client->namespace, $this->workerId,
                $this->taskQueue, $serverTime, $received, $startedAt ?? $this->activityPollStartedAt);

            return $received + $authority->remaining();
        } catch (Throwable) {
            return 0.0;
        }
    }

    private function stopActivityLease(): void
    {
        if ($this->unbindActivityLease !== null) {
            ($this->unbindActivityLease)();
            $this->unbindActivityLease = null;
        }
        $this->activityLeaseProcess?->finish();
        $this->activityLeaseProcess = null;
        if ($this->shutdownRequested) {
            $this->activityLeaseHelper?->stop();
        }
    }

    private function heartbeat(?RequestBudget $budget = null): void
    {
        if ($this->shutdownRequested || $this->now() < $this->heartbeatRetryAt) {
            return;
        }

        try {
            $heartbeatClient = $budget === null ? $this->client : $this->client->withBoundedWorkerRequests();
            $acknowledgement = $heartbeatClient->heartbeatWorker($this->workerId, [
                'workflow_available' => $this->carriedWorkflowPoll === null && !($this->completionPipeline?->hasAhead() ?? false) ? 1 : 0,
                'activity_available' => $this->carriedActivityPoll === null ? 1 : 0,
            ], $budget);
        } catch (ServerException $exception) {
            if ($this->managedRun && $this->refusedTokens->refusal($exception) !== null) {
                $this->heartbeatRetryAt = $this->now() + $this->goOnAfterRefusedToken($exception);

                return;
            }
            $untypedOutage = !$exception->isTransientConnectionFailure()
                && !$exception->isTransientUpstreamFailure()
                && !$this->isTransientDatabaseFailure($exception, 'heartbeat_worker')
                && !$exception->isStorageAdmissionFailure()
                && TransientFailure::is($exception);
            if (!$untypedOutage
                && !$exception->isTransientConnectionFailure()
                && !$exception->isTransientUpstreamFailure()
                && !$this->isTransientDatabaseFailure($exception, 'heartbeat_worker')
                && !$exception->isStorageAdmissionFailure()) {
                throw $exception;
            }

            // Do not enter the heartbeat-aware wait recursively or delay an
            // already leased task. The next poll/wait services this deadline.
            // An outage during a retry wait therefore never ends run() (#448).
            $attempt = ++$this->heartbeatRetryAttempt;
            $delaySeconds = $untypedOutage
                ? TransientFailure::delay($attempt, TransientFailure::retryAfterSeconds($exception, $this->now()))
                : $this->transientRetryDelay($attempt, $exception->details['retry_after_seconds'] ?? null);
            $this->heartbeatRetryAt = $this->now() + $delaySeconds;
            if ($this->transientPollRetryObserver !== null) {
                ($this->transientPollRetryObserver)('heartbeat', $attempt, $delaySeconds, $exception);
            }
            $this->diagnostic('worker.retrying', [
                'worker_id' => $this->workerId,
                'operation' => 'heartbeat',
                'attempt' => $attempt,
                'delay_seconds' => $delaySeconds,
                'exception' => $exception,
            ], 'warning');

            return;
        }

        $this->applyHeartbeatInterval($acknowledgement);
        $this->lastHeartbeatAt = $this->now();
        $this->heartbeatRetryAt = 0.0;
        $this->heartbeatRetryAttempt = 0;
        if ($this->lastHeartbeatAt - $this->lastStaleRegistrationRecoveryAt >= $this->heartbeatIntervalSeconds) {
            $this->staleRegistrationRecoveries = 0;
        }
    }

    /** @param array<string, mixed> $response */
    private function applyHeartbeatInterval(array $response): void
    {
        $interval = $this->validHeartbeatInterval($response['heartbeat_interval_seconds'] ?? null);
        if ($interval !== null) {
            $this->heartbeatIntervalSeconds = $interval;
        }
    }

    private function validHeartbeatInterval(mixed $interval): ?int
    {
        if (!is_int($interval) || $interval < 1 || $interval > self::MAX_HEARTBEAT_INTERVAL_SECONDS) {
            return null;
        }

        return $interval;
    }

    private function elapsedSinceHeartbeat(): float
    {
        return max(0.0, $this->now() - $this->lastHeartbeatAt);
    }

    private function now(): float
    {
        return ($this->clock)();
    }

    private function installSignalHandlers(): void
    {
        if (!function_exists('pcntl_async_signals') || !function_exists('pcntl_signal')) {
            return;
        }
        pcntl_async_signals(true);
        foreach ([SIGINT, SIGTERM] as $signal) {
            pcntl_signal($signal, function (): void {
                $now = hrtime(true) / 1e9;
                // A terminal or a supervisor can deliver one stop twice, so a second signal counts after a second.
                $this->shutdownForced = $this->shutdownForced || ($this->shutdownRequestedAt !== null && $now - $this->shutdownRequestedAt >= 1);
                $this->shutdownRequestedAt ??= $now;
                $this->shutdownByRequest = true;
                $announced = $this->shutdownRequested;
                $this->shutdownRequested = true;
                $this->completionPipeline?->requestStop();
                if (!$announced) {
                    // Another logger may be in the middle of a write here, so it hears of the stop only at its end.
                    $context = ['worker_id' => $this->workerId];
                    $this->console !== null ? ($this->console)('worker.shutdown_requested', $context, 'info')
                        : ($this->logger instanceof ConsoleLogger ? $this->logger->info('worker.shutdown_requested', $context) : null);
                }
            });
        }
    }

    /**
     * Restore string declaration names after PHP coerces numeric dictionary keys.
     *
     * @param array<array-key, mixed> $declarations
     * @return list<string>
     */
    private function declarationNames(array $declarations): array
    {
        return array_map('strval', array_keys($declarations));
    }

    /**
     * @return array<array-key, array{
     *     queries: list<string>,
     *     query_contracts: list<array{name: string, parameters: list<array{
     *         name: string,
     *         position: int,
     *         required: bool,
     *         variadic: bool,
     *         default_available: bool,
     *         default: mixed,
     *         type: string|null,
     *         allows_null: bool
     *     }>}>,
     *     signals: list<string>,
     *     signal_contracts: list<array{name: string, parameters: list<array{
     *         name: string,
     *         position: int,
     *         required: bool,
     *         variadic: bool,
     *         default_available: bool,
     *         default: mixed,
     *         type: string|null,
     *         allows_null: bool
     *     }>}>,
     *     updates: list<string>,
     *     update_validators: list<string>,
     *     update_contracts: list<array{name: string, parameters: list<array{
     *         name: string,
     *         position: int,
     *         required: bool,
     *         variadic: bool,
     *         default_available: bool,
     *         default: mixed,
     *         type: string|null,
     *         allows_null: bool
     *     }>}>
     * }>
     */
    private function workflowCommandContracts(): array
    {
        $contracts = [];
        foreach ($this->declarationNames($this->workflows) as $workflowType) {
            $queries = $this->queries[$workflowType] ?? [];
            $signals = $this->signals[$workflowType] ?? [];
            $updates = $this->updates[$workflowType] ?? [];

            $contracts[$workflowType] = [
                'queries' => $this->declarationNames($queries),
                'query_contracts' => $this->commandHandlerContracts($queries, QueryContext::class),
                'signals' => $this->declarationNames($signals),
                'signal_contracts' => $this->commandHandlerContracts($signals),
                'updates' => $this->declarationNames($updates),
                'update_contracts' => $this->commandHandlerContracts($updates, QueryContext::class),
                'update_validators' => $this->declarationNames($this->updateValidators[$workflowType] ?? []),
            ];
        }

        return $contracts;
    }

    /** @return array<array-key, string> */
    private function workflowDefinitionFingerprints(): array
    {
        $fingerprints = [];

        foreach ($this->workflows as $workflowType => $handler) {
            $fingerprint = WorkflowDefinitionFingerprint::forHandler((string) $workflowType, $handler);

            if ($fingerprint !== null) {
                $fingerprints[$workflowType] = $fingerprint;
            }
        }

        return $fingerprints;
    }

    /**
     * @param array<array-key, HandlerDefinition|callable> $handlers
     * @param class-string|null $contextClass
     * @return list<array{name: string, parameters: list<array{
     *     name: string,
     *     position: int,
     *     required: bool,
     *     variadic: bool,
     *     default_available: bool,
     *     default: mixed,
     *     type: string|null,
     *     allows_null: bool
     * }>}>
     */
    private function commandHandlerContracts(array $handlers, ?string $contextClass = null): array
    {
        $contracts = [];

        foreach ($handlers as $name => $handler) {
            $parameters = [];
            $position = 0;
            $contract = $handler instanceof HandlerDefinition ? $handler->contract() : $handler;
            $reflection = new \ReflectionFunction(\Closure::fromCallable($contract));

            foreach ($reflection->getParameters() as $parameter) {
                $type = $parameter->getType();

                if ($type instanceof \ReflectionNamedType
                    && !$type->isBuiltin()
                    && $type->getName() === $contextClass
                ) {
                    continue;
                }

                $defaultAvailable = $parameter->isDefaultValueAvailable();
                $parameters[] = [
                    'name' => $parameter->getName(),
                    'position' => $position,
                    'required' => !$defaultAvailable && !$parameter->isVariadic(),
                    'variadic' => $parameter->isVariadic(),
                    'default_available' => $defaultAvailable,
                    'default' => $defaultAvailable ? $parameter->getDefaultValue() : null,
                    'type' => $type === null ? null : (string) $type,
                    'allows_null' => $type?->allowsNull() ?? true,
                ];
                $position++;
            }

            $contracts[] = [
                'name' => (string) $name,
                'parameters' => $parameters,
            ];
        }

        return $contracts;
    }

    /** @param list<DiscoveredHandlers> $discoveries */
    private function assertDiscoveriesCanRegister(array $discoveries): void
    {
        $workflows = $this->workflows;
        $activities = $this->activities;
        $queries = $this->queries;
        $signals = $this->signals;
        $updates = $this->updates;
        $updateValidators = $this->updateValidators;

        foreach ($discoveries as $discovery) {
            try {
                foreach ($discovery->workflows as $name => $handler) {
                    $this->assertUniqueHandlerService($workflows, (string) $name, 'workflow');
                    $workflows[$name] = $handler;
                }
                foreach ($discovery->activities as $name => $handler) {
                    $this->assertUniqueHandlerService($activities, (string) $name, 'activity');
                    $activities[$name] = $handler;
                }
                foreach ($discovery->queries as $workflowType => $handlers) {
                    $queries[$workflowType] ??= [];
                    foreach ($handlers as $name => $handler) {
                        $this->assertUnique($queries[$workflowType], (string) $name, 'query');
                        $queries[$workflowType][$name] = $handler;
                    }
                }
                foreach ($discovery->signals as $workflowType => $handlers) {
                    $signals[$workflowType] ??= [];
                    foreach ($handlers as $name => $handler) {
                        $this->assertSignalNameIsNotRuntimeReserved((string) $name);
                        $this->assertUnique($signals[$workflowType], (string) $name, 'signal');
                        $signals[$workflowType][$name] = $handler;
                    }
                }
                foreach ($discovery->updates as $workflowType => $handlers) {
                    $updates[$workflowType] ??= [];
                    foreach ($handlers as $name => $handler) {
                        $this->assertUnique($updates[$workflowType], (string) $name, 'update');
                        $updates[$workflowType][$name] = $handler;
                    }
                }
                foreach ($discovery->updateValidators as $workflowType => $handlers) {
                    $updateValidators[$workflowType] ??= [];
                    foreach ($handlers as $name => $handler) {
                        $this->assertUnique($updateValidators[$workflowType], (string) $name, 'update validator');
                        $updateValidators[$workflowType][$name] = $handler;
                    }
                }
            } catch (\InvalidArgumentException $exception) {
                throw new InvalidWorkerDefinition(
                    $discovery->class,
                    $exception->getMessage().' Rename the attributed contract or remove the duplicate service.',
                );
            }
        }
    }

    /** @param array<array-key, HandlerDefinition> $registry */
    private function assertUniqueHandlerService(array $registry, string $name, string $kind): void
    {
        if (!isset($registry[$name])) {
            return;
        }

        $owner = (new \ReflectionFunction($registry[$name]->contract()))->getClosureThis();
        $registered = $owner === null ? '' : ' Already registered by '.$owner::class.'.';
        throw new \InvalidArgumentException("Duplicate {$kind} registration: {$name}.".$registered);
    }

    private function hasUpdateValidators(): bool
    {
        foreach ($this->updateValidators as $validators) {
            if ($validators !== []) {
                return true;
            }
        }

        return false;
    }

    /**
     * The Server's synchronous update validation contract, as sdk-python checks it.
     */
    private static function serverSupportsUpdateValidationTasks(mixed $protocol): bool
    {
        $capabilities = is_array($protocol) ? ($protocol['server_capabilities'] ?? null) : null;
        if (!is_array($capabilities) || ($capabilities[self::UPDATE_VALIDATION_TASKS_CAPABILITY] ?? null) !== true) {
            return false;
        }
        $semantics = $capabilities['synchronous_update_validation'] ?? null;
        $poll = is_array($semantics) ? ($semantics['task_poll'] ?? null) : null;
        $kinds = is_array($poll) ? ($poll['task_kinds'] ?? null) : null;

        return is_array($semantics)
            && ($semantics['supported'] ?? null) === true
            && ($semantics['acceptance_boundary'] ?? null) === 'validator_approved'
            && ($semantics['worker_capability'] ?? null) === self::UPDATE_VALIDATION_TASKS_CAPABILITY
            && ($semantics['workflow_contract_field'] ?? null) === 'update_validators'
            && is_array($poll)
            && ($poll['strategy'] ?? null) === 'multiplexed'
            && ($poll['endpoint'] ?? null) === '/worker/workflow-tasks/poll'
            && ($poll['request_field'] ?? null) === 'task_kinds'
            && ($poll['response_discriminator'] ?? null) === 'task.task_kind'
            && is_array($kinds)
            && in_array('workflow', $kinds, true)
            && in_array('update_validation', $kinds, true);
    }

    private function assertSignalNameIsNotRuntimeReserved(string $signalName): void
    {
        if ($signalName === WorkflowContext::MESSAGE_STREAM_SIGNAL) {
            throw new \InvalidArgumentException(
                "Signal name {$signalName} is reserved by the workflow runtime.",
            );
        }
    }

    /** @param callable $handler */
    private function assertHandlerContext(callable $handler, string $contextClass, string $contract): void
    {
        $reflection = new \ReflectionFunction(\Closure::fromCallable($handler));
        $parameter = $reflection->getParameters()[0] ?? null;
        $type = $parameter?->getType();
        if ($type instanceof \ReflectionNamedType
            && !$type->isBuiltin()
            && $type->getName() === $contextClass
        ) {
            return;
        }

        throw new InvalidWorkerDefinition(
            $contract,
            "Make the first handler parameter {$contextClass}.",
        );
    }

    private function workflowEndedWithError(string $workflowType, Throwable $exception): void
    {
        $this->handlerFailure('workflow', $workflowType, $exception);
        $steps = $this->replayer->takeStepsNotStarted();
        if ($steps !== []) {
            $this->diagnostic('worker.steps_not_started', ['worker_id' => $this->workerId, 'handler' => $workflowType, 'steps' => $steps]
                + ($this->currentTask === [] ? [] : $this->taskContext('workflow', $this->currentTask)), 'warning');
        }
    }

    private function handlerFailure(string $kind, string $identity, Throwable $exception, ?string $message = null): void
    {
        ExecutionTelemetry::failure($exception);
        $context = [
            'worker_id' => $this->workerId,
            'handler_kind' => $kind,
            'handler' => $identity,
            'exception' => $exception,
        ];
        if ($this->currentTask !== []) {
            $context += $this->taskContext($kind, $this->currentTask);
        }
        if ($exception instanceof ServerException) {
            $context += ['status' => $exception->status, 'reason' => $exception->reason];
        }
        if ($message !== null) {
            $context['message'] = $message;
        }
        if ($exception instanceof SagaCompensationFailed) {
            $context['saga_failure'] = $exception->diagnosticContext();
        }

        // The run was cancelled and its workflow passed that on, as it should. That's no error.
        $cancelled = $kind === 'workflow' && $exception instanceof WorkflowCancelled && $this->claimDeliveredCancellationId !== null;
        $this->diagnostic('worker.handler_failed', $context, $cancelled ? 'info' : 'error');
    }

    /** @param callable(ActivityContext, mixed ...$arguments): mixed $handler
     *  @param list<mixed> $arguments
     *  @param array<string, mixed> $fields
     *  @param array<string, mixed>|null $authorizedTask
     */
    private function invokeActivity(callable $handler, ActivityContext $context, array $arguments, array $fields, bool $local = false, ?array $authorizedTask = null): mixed
    {
        if (CooperativeActivityExecutor::isActivityProcess()) {
            $this->activityProcessStarted?->__invoke();
        }
        $invoke = static function (ActivityContext $activityContext, array $values) use ($handler): mixed {
            $activityType = $activityContext->activityType;
            try {
                $values = WorkflowEntryArguments::validate($handler, $values, $activityType);
            } catch (WorkflowEntryArgumentsMismatch $failure) {
                throw ActivityFailure::nonRetryable(
                    'ActivityArgumentsMismatch',
                    sprintf(
                        'Activity %s argument $%s expects %s, received %s.',
                        $activityType,
                        $failure->parameter,
                        $failure->expectedType,
                        $failure->actualType,
                    ),
                );
            }

            return $handler($activityContext, ...$values);
        };
        $run = static fn (): mixed => $invoke($context, $arguments);
        if (!$this->interceptors->isEmpty()) {
            $intercepted = new ActivityInterceptorContext($this->workerId, $this->taskQueue, $this->client->namespace,
                $local ? [] : ($authorizedTask ?? []), $context->activityType, $arguments, $context->attemptNumber,
                $context->taskId, $context->activityAttemptId, $context->workflowId, $context->runId, $local, $context,
                $this->client->observabilityContextAvailable());
            $run = fn (): mixed => $this->interceptors->activity(
                $intercepted, static fn (ActivityInterceptorContext $ctx): mixed => $invoke($ctx->activityContext, $ctx->arguments));
        }
        if ($this->telemetry === null) {
            return $run();
        }
        $fields['activity_type'] = $context->activityType;
        $fields['activity_attempt_id'] = $context->activityAttemptId;
        $fields['activity_attempt_number'] = $context->attemptNumber;

        $scope = !$local && $authorizedTask !== null && $this->client->observabilityContextAvailable()
            ? $this->telemetry->enterTask('activity', $authorizedTask, $this->client->namespace, $this->taskQueue) : null;
        try {
            return $this->telemetry->activity($fields, $run, $local);
        } finally {
            $scope?->__invoke();
        }
    }

    private static function workflowTaskFailureReason(Throwable $failure): ?string
    {
        return match (true) {
            $failure instanceof NonDeterministicWorkflow, $failure instanceof WorkflowEntryArgumentsMismatch, $failure instanceof StepNeverStarted => $failure->reason,
            $failure instanceof ActivityResultTypeMismatch => ActivityResultTypeMismatch::REASON,
            $failure instanceof HistoryPayloadTypeMismatch => HistoryPayloadTypeMismatch::REASON,
            $failure instanceof PromotedBuildUnavailable => PromotedBuildUnavailable::REASON,
            $failure instanceof ServerException => TaskFaults::REFUSED,
            default => null,
        };
    }

    private function workflowTaskFailureMessage(Throwable $failure): string
    {
        if ($this->client->payloadProtection() === null) {
            return 'PHP workflow task execution failed: '
                .($failure instanceof ServerException ? TaskFaults::describe($failure) : $failure->getMessage());
        }
        if ($failure instanceof ActivityResultTypeMismatch && ActivityResultKind::tryFrom($failure->expected) !== null) {
            return "Protected activity result could not be bound to declared kind {$failure->expected}.";
        }
        if ($failure instanceof WorkflowEntryArgumentsMismatch && $failure->parameter !== null) {
            return "Protected workflow input could not be bound at parameter {$failure->parameter}.";
        }

        return 'Protected PHP workflow task execution failed.';
    }

    /** @return array<string, mixed> */
    private function workflowFailureCommand(
        Throwable $exception,
        ?int $failedActivitySequence = null,
        ?string $failedActivityExecutionId = null,
        ?string $runId = null,
    ): array
    {
        if ($exception instanceof FailureReportRefused) {
            throw $exception;
        }
        // A converter can throw any Throwable and PHP traces can contain decoded arguments.
        $protected = $this->client->payloadProtection() !== null;
        $command = [
            'type' => 'fail_workflow',
            'message' => $protected ? 'Protected workflow failed.' : $exception->getMessage(),
            'exception_type' => $exception::class,
        ];
        if (!$protected) {
            $command['exception'] = ['stack_trace' => $exception->getTraceAsString()];
        }
        if ($failedActivitySequence !== null && $failedActivityExecutionId !== null) {
            $command['failed_step_sequence'] = $failedActivitySequence;
            $command['failed_activity_execution_id'] = $failedActivityExecutionId;
        }
        // Only a worker that advertised timeout_cleanup may send the marker.
        $marker = $this->enableCooperativeCancellation ? TimeoutCleanup::failureMarker($exception, $runId) : null;
        if ($marker !== null) {
            $command['failure'] = $marker;
        }

        return $command;
    }

    /**
     * @param array<string, mixed> $task
     * @param list<array<string, mixed>> $commands
     */
    private function diagnoseWorkflowWait(array $task, array $commands): void
    {
        foreach ($commands as $command) {
            if (($command['type'] ?? null) !== 'open_condition_wait') {
                continue;
            }

            $this->diagnostic('worker.workflow_waiting', [
                'worker_id' => $this->workerId,
                'workflow_id' => $task['workflow_id'] ?? null,
                'run_id' => $task['run_id'] ?? null,
                'task_id' => $task['task_id'] ?? null,
                'wait_kind' => 'condition',
                'condition_key' => $command['condition_key'] ?? null,
                'condition_definition_fingerprint' => $command['condition_definition_fingerprint'] ?? null,
                'timeout_seconds' => $command['timeout_seconds'] ?? null,
            ]);

            return;
        }
    }

    /** @param array<string, mixed> $context */
    private function diagnostic(string $event, array $context = [], string $level = 'info'): void
    {
        $outcome = match ($event) {
            'worker.claim_aborted' => 'aborted',
            'worker.claim_deferred' => 'deferred',
            'worker.activity_cancellation_acknowledged' => 'cancelled',
            default => null,
        };
        if ($outcome !== null) {
            $this->taskObservation?->outcome($outcome);
        }
        $this->logger->log($level, $event, $context);
        if ($this->console !== null) {
            ($this->console)($event, $context, $level);
        }
        if ($this->diagnosticListener !== null) {
            ($this->diagnosticListener)($event, $context);
        }
    }

    /** @param array<array-key, mixed> $registry */
    private function assertUnique(array $registry, string $name, string $kind): void
    {
        if (isset($registry[$name])) {
            throw new \InvalidArgumentException("Duplicate {$kind} registration: {$name}.");
        }
    }

    private function assertValidDeclarationName(string $name, string $kind, bool $signalDeclaration = false): void
    {
        if ($name === '' || trim($name) !== $name) {
            if ($signalDeclaration) {
                throw new \InvalidArgumentException(
                    "Signal declaration {$kind} must be non-empty without surrounding whitespace.",
                );
            }
            throw new InvalidWorkerDefinition(
                $kind,
                "Give the {$kind} contract a non-empty name without surrounding whitespace.",
            );
        }
    }
}
