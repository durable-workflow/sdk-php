<?php

declare(strict_types=1);

namespace DurableWorkflow;

use DurableWorkflow\Auth\Authentication;
use DurableWorkflow\Auth\StaticCredential;
use DurableWorkflow\Auth\TokenAuthentication;
use DurableWorkflow\Codec\AvroJsonException;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Exception\FailureReportRefused;
use DurableWorkflow\Failure\FailureReportLimiter;
use DurableWorkflow\Failure\FailureText;
use DurableWorkflow\Failure\FailureReportLimits;
use DurableWorkflow\Failure\LocalFailureReports;
use DurableWorkflow\Exception\QueryFailed;
use DurableWorkflow\Exception\ScheduleAlreadyExists;
use DurableWorkflow\Exception\ServerCapabilityUnavailable;
use DurableWorkflow\Exception\ResponseTooLarge;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\SignalFailed;
use DurableWorkflow\Exception\SignalWithStartFailed;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\UpdateFailed;
use DurableWorkflow\Exception\UpdateStillPending;
use DurableWorkflow\Exception\UnsupportedSdkBehaviorFlag;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Exception\WorkflowFailed;
use DurableWorkflow\Exception\WorkflowTerminated;
use DurableWorkflow\Exception\WorkflowTaskCompletionTooLarge;
use DurableWorkflow\Exception\WorkflowTaskHistoryLimitExceeded;
use DurableWorkflow\Exception\WorkflowStillRunning;
use DurableWorkflow\Exception\WorkflowTimedOut;
use DurableWorkflow\Exception\TimeoutCleanupNotSupported;
use DurableWorkflow\Model\ClusterInfo;
use DurableWorkflow\Model\NamespaceDescription;
use DurableWorkflow\Model\ScheduleAction;
use DurableWorkflow\Model\ScheduleDescription;
use DurableWorkflow\Model\SchedulePage;
use DurableWorkflow\Model\ScheduleSpec;
use DurableWorkflow\Model\SearchAttributeCollection;
use DurableWorkflow\Model\SearchAttributeDefinition;
use DurableWorkflow\Model\ServiceOperationDescription;
use DurableWorkflow\Model\ServiceOperationOptions;
use DurableWorkflow\Model\WaitReason;
use DurableWorkflow\Model\WorkflowExecution;
use DurableWorkflow\Model\WorkflowPage;
use DurableWorkflow\Model\WorkflowVersionUsagePage;
use DurableWorkflow\Model\WorkflowRun;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\Model\WorkflowStreamAppendResult;
use DurableWorkflow\Model\WorkflowStreamDescription;
use DurableWorkflow\Model\WorkflowStreamItem;
use DurableWorkflow\Model\WorkflowStreamPage;
use DurableWorkflow\Metrics\ClientRequestObservation;
use DurableWorkflow\Metrics\MetricsObserver;
use DurableWorkflow\Metrics\MetricsRecorder;
use DurableWorkflow\Metrics\MetricsRoutes;
use DurableWorkflow\Metrics\NoopMetricsRecorder;
use DurableWorkflow\Failure\ActivityFailureCauses;
use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Transport\FailureMessage;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Transport\RawJsonTransport;
use DurableWorkflow\Worker\PortableReplayHistory;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Transport\AvroJsonPayloads;
use DurableWorkflow\Transport\AvroJsonState;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Transport\BoundedPayloadTransport;
use DurableWorkflow\Transport\BoundedPayloadUploadTransport;
use DurableWorkflow\Transport\PayloadTransport;
use DurableWorkflow\Transport\PayloadUploadTransport;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Transport\RuntimePayloads;
use DurableWorkflow\Transport\RuntimePayloadUploads;
use DurableWorkflow\Transport\RequestBudget;
use DurableWorkflow\Telemetry\ExecutionTelemetry;
use DurableWorkflow\Telemetry\TraceCarrier;
use DurableWorkflow\Worker\PollResponse;
use DurableWorkflow\Worker\CapabilityManifest;
use DurableWorkflow\Worker\CancellationRequest;
use DurableWorkflow\Worker\CancellationDelivery;
use DurableWorkflow\Worker\CancellationScopeOpenReceipt;
use DurableWorkflow\Worker\CancellationScopeChildCompletionPending;
use DurableWorkflow\Worker\CancellationScopeDeliveryReceipt;
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;
use DurableWorkflow\Worker\PromotedBuildUnavailable;
use DurableWorkflow\Worker\ScopeRefusal;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowClaimDeferred;
use DurableWorkflow\Worker\WorkerSessionOptions;
use DurableWorkflow\Worker\ActivityDelivery;
use DurableWorkflow\Worker\ActivityLeaseBinding;
use DurableWorkflow\Worker\ActivityLeaseProcess;
use DurableWorkflow\Worker\TaskDelivery;
use DurableWorkflow\Worker\TaskDeliveryAttempt;
use DurableWorkflow\Worker\TrackedWorkflowTaskHistory;
use DurableWorkflow\Worker\SdkBehaviorFlags;
use DurableWorkflow\Transport\PollTransport;
use DurableWorkflow\Exception\PaginationException;
use DurableWorkflow\Worker\TransientFailure;
use InvalidArgumentException;
use Psr\Log\LoggerInterface;

/** Synchronous control-plane and worker-plane client for the standalone server. */
final class Client implements WorkflowClientWithOptionalTimeouts
{
    /** Worker lease requests that carry the lease owner's registration token. */
    private const LEASE_REQUEST_PATH = '~\A/worker/(?:workflow|activity|query|update-validation)-tasks/[^/]+/'
        .'(?:complete|fail|heartbeat|history|deliver-cancellation|cancellation-scopes/(?:open|prepare|deliver|checkpoint)'
        .'|renew-lease|acknowledge-cancellation|continuation/(?:history|complete)|approve|reject'
        .'|local-activities/(?:prepare|recover|checkpoint|checkpoint-group|[^/]+/(?:control|heartbeat|outcome|acknowledge-cancellation)))\z~';


    /** Default request bound for listAllWorkers(): 5,000 registrations at the native page size. */
    public const LIST_ALL_WORKERS_MAX_PAGES = 50;
    /** The Server's largest timeout_cleanup_seconds (Native `timeout_cleanup::MAX_ALLOWANCE_SECONDS`). */
    public const MAX_TIMEOUT_CLEANUP_SECONDS = 86_400;

    private const PROTECTED_COMMANDS = [
        'complete_workflow' => ['result', 'workflow_result'],
        'schedule_activity' => ['arguments', 'activity_input'],
        'start_child_workflow' => ['arguments', 'workflow_input'],
        'continue_as_new' => ['arguments', 'workflow_input'],
        'complete_update' => ['result', 'update_result'],
        'record_side_effect' => ['result', 'side_effect_result'],
    ];

    private const EXTERNAL_PAYLOAD_REFERENCE_SCHEMA = 'durable-workflow.v2.external-payload-reference.v1';
    private const WORKFLOW_TASK_WAITING_FOR_HISTORY_MESSAGE = 'Workflow task waiting for scheduled history.';
    private const WORKFLOW_TASK_WAITING_FOR_HISTORY_TYPE = 'WorkflowTaskWaitingForHistory';
    private const ACTIVITY_TASK_PATH = '/worker/activity-tasks/';
    private const CLUSTER_INFO_PATH = '/cluster/info';
    private const TASK_COMPLETION_SUFFIX = '/complete';

    private readonly string $baseUri;
    private readonly LoggerInterface $logger;
    private readonly ?Authentication $authentication;
    private readonly Transport $transport;
    private readonly PayloadCodec $codec;
    private readonly ?PayloadProtection $payloadProtection;
    private readonly RuntimePayloadUploads $payloadUploads;
    private FailureReportLimiter $failureReports;
    private bool $boundedWorkerRequests = false;
    private ?int $workerRequestLimit = null;
    private ActivityLeaseBinding $activityLeaseBinding;
    private TaskDelivery $taskDelivery;
    private ?string $activityLeaseBootstrap = null;
    private ?ExecutionTelemetry $executionTelemetry = null;
    private bool $observabilityContextSupported = false;
    private bool $claimedTaskReadyAgeSupported = false;
    /** @var \ArrayObject<string, true> */
    private readonly \ArrayObject $continueAsNewTargetWorkers;
    /** @var \ArrayObject<string, string> Worker ID to its negotiated task queue. */
    private readonly \ArrayObject $stagedWorkflowWorkers;
    /** @var \ArrayObject<string, string> Worker ID to the task queue whose registration acknowledged the flag reader. */
    private readonly \ArrayObject $sdkBehaviorFlagReaders;
    /**
     * Registration tokens by worker ID, attached to that worker's lease requests once its
     * registration acknowledged server support for lease_registration_token.
     *
     * @var \ArrayObject<string, string>
     */
    private readonly \ArrayObject $leaseRegistrationTokens;

    /** @var (\Closure(string, string, int): void)|null */
    private ?\Closure $workerAnswers = null;
    /**
     * Registration tokens by worker ID of registrations that acknowledged
     * provisional activity delivery (`activity_delivery_release_v1`).
     *
     * @var \ArrayObject<string, string>
     */
    private readonly \ArrayObject $activityDeliveryTokens;
    private bool $continueAsNewTargetProtocol = false;
    /** Explicit activity_lease_renewal discovery, kept for this Client's lifetime. */
    private bool $activityLeaseRenewalDiscovered = false;
    /** Cached once a Server has advertised update_outcome_reads (server#1131). */
    private ?bool $updateOutcomeReadsSupported = null;
    /** Cached once a Server has advertised signal_with_start (server#1133). */
    private ?bool $signalWithStartSupported = null;

    /** Read from each cluster info response; refreshed while false, so an upgraded Server is discovered. */
    private bool $workflowStreamDirectivesSupported = false;
    private MetricsObserver $metricsObserver;
    private ?ClientRequestObservation $metricsRequest = null;
    /** @var (\Closure(string, array<string, mixed>|null, array<string, mixed>, RequestBudget|null): (?\Closure))|null */
    private ?\Closure $workerPayloadObserver = null;
    /** @var (\Closure(array<string, mixed>): void)|null */
    private ?\Closure $workerPollCutoffObserver = null;
    /** @var (\Closure(int): ?string)|null */
    private ?\Closure $transportFailureMessage = null;
    /**
     * Bounds from the last worker registration's `activity_failure_cause_chain`
     * version-1 descriptor; null sends no cause list.
     *
     * @var array{max_causes: int, max_encoded_bytes: int, max_type_bytes: int, max_message_bytes: int}|null
     */
    private ?array $activityFailureCauseBounds = null;
    /** @var (\Closure(ServerException): void)|null */
    private ?\Closure $activityFailureCauseObserver = null;
    /** Avro JSON discovery, refused members and response tokens, shared with this Client's clones. */
    private readonly AvroJsonState $avroJsonState;

    /**
     * `$avroJson` opts in to Avro JSON payloads (server#1598); the default
     * false keeps every payload binary Avro. When enabled, the client sends a
     * payload as `{"codec": "avro-json", "value": ...}` only in the members a
     * route admits and only while `GET /api/cluster/info` advertises that
     * route's switch: keyed signals (current or selected run), the
     * `signal_input` of signal-with-start, keyed updates, message-stream
     * appends, activity results, failure details and binary heartbeat-details
     * envelopes, and workflow-task, continuation and query-task completions
     * (except side-effect and local-activity results and the continuation
     * result, whose value workflow code already read in PHP key order).
     * Everything else stays binary: start input (including signal-with-start's
     * `input`), query arguments, run-scoped stream items, schedules, protected
     * payloads, external references and any payload that is not one plain
     * inline Value. Payload protection turns the option off. If the answering
     * Server refuses the codec with `422 unsupported_payload_codec` (a rolling
     * deploy or rollback), the client resends the same request once as binary
     * under the same key or lease, and that route stays binary until discovery
     * is read again (at most a minute later). A Worker on this client with
     * workflows also asks for Avro JSON workflow-task responses, but only
     * where discovery advertises `avro_json_workflow_task_responses_v2` with
     * version 2 (Native 3.57.0 and later), which keeps maps in stored order
     * (server#1794). It never lists the v1 flag. Every Avro JSON payload in an
     * answer is converted back to binary, each map in the order its members
     * arrived, before the SDK reads it, so history and replay stay binary and
     * see the stored map order. Strict JSON-only mode is not exposed: SDK
     * workers use the negotiated mode with binary fallback. A custom Transport
     * must encode floats with round-trip precision, as JsonDocument does.
     */
    public function __construct(
        string $baseUri,
        ?Authentication $authentication = null,
        public readonly string $namespace = 'default',
        ?Transport $transport = null,
        ?PayloadCodec $codec = null,
        ?string $token = null,
        ?string $controlToken = null,
        ?string $workerToken = null,
        public readonly int $maxExternalPayloadBytes = 67108864,
        public readonly string $workerProtocolVersion = Version::WORKER_PROTOCOL,
        ?float $requestTimeoutSeconds = null,
        ?float $workerRequestTimeoutSeconds = null,
        ?MetricsRecorder $metrics = null,
        ?PayloadProtection $payloadProtection = null,
        public readonly bool $avroJson = false,
        ?LoggerInterface $logger = null,
    ) {
        $this->logger = $logger ?? ConsoleLogger::fallback();
        foreach (['token' => $token, 'controlToken' => $controlToken, 'workerToken' => $workerToken] as $setting => $value) {
            StaticCredential::assertValid($value, $setting);
        }
        if (trim($baseUri) === '') {
            throw new InvalidArgumentException('The Durable Workflow server URI cannot be empty.');
        }
        if ($maxExternalPayloadBytes < 1) {
            throw new InvalidArgumentException('External payload response limit must be positive.');
        }
        if (!in_array($workerProtocolVersion, [Version::MINIMUM_WORKER_PROTOCOL, Version::WORKER_PROTOCOL], true)) {
            throw new InvalidArgumentException('Worker protocol must be 1.19 or 1.20.');
        }
        $normalizedBaseUri = rtrim($baseUri, '/');
        $basePath = parse_url($normalizedBaseUri, PHP_URL_PATH);
        $hasSdkApiSuffix = is_string($basePath) && str_ends_with(rtrim($basePath, '/'), '/api');
        if ($hasSdkApiSuffix) {
            throw new InvalidArgumentException(
                'Invalid Durable Workflow base URI: omit the SDK-owned /api suffix and pass the base URL of the Server; the SDK appends /api automatically.',
            );
        }
        if ($authentication !== null && ($token !== null || $controlToken !== null || $workerToken !== null)) {
            throw new InvalidArgumentException('Pass either an Authentication implementation or token arguments, not both.');
        }
        if (trim($this->namespace) === '') {
            throw new InvalidArgumentException('The Durable Workflow namespace cannot be empty.');
        }
        if ($codec !== null && ! $codec instanceof AvroPayloadCodec) {
            throw new InvalidArgumentException(
                'unsupported_payload_codec: Durable Workflow 2.0 accepts only AvroPayloadCodec with the fixed Avro Value schema and single-object framing. JSON remains the HTTP document transport, not a workflow payload codec.',
            );
        }
        $this->baseUri = $normalizedBaseUri;
        $this->authentication = $authentication
            ?? (($token !== null || $controlToken !== null || $workerToken !== null)
                ? new TokenAuthentication($token, $controlToken, $workerToken)
                : null);
        if ($transport !== null && $requestTimeoutSeconds !== null) {
            throw new InvalidArgumentException('Configure request timeouts on the injected transport instead of passing requestTimeoutSeconds.');
        }
        if ($transport !== null && $workerRequestTimeoutSeconds !== null) {
            throw new InvalidArgumentException('Configure request timeouts on the injected transport instead of passing workerRequestTimeoutSeconds.');
        }
        $this->transport = $transport ?? new Psr18Transport(requestTimeoutSeconds: $requestTimeoutSeconds,
            workerRequestTimeoutSeconds: $workerRequestTimeoutSeconds);
        $this->codec = $codec ?? new AvroPayloadCodec();
        // Protected payloads open within the same decode limits as plain ones.
        $this->payloadProtection = $codec instanceof AvroPayloadCodec
            ? $payloadProtection?->withCodec($codec)
            : $payloadProtection;
        $this->payloadUploads = new RuntimePayloadUploads($this->transport, $this->baseUri);
        $this->failureReports = new FailureReportLimiter(new FailureReportLimits(), $this->transport);
        $this->activityLeaseBinding = new ActivityLeaseBinding();
        $this->taskDelivery = new TaskDelivery();
        /** @var \ArrayObject<string, true> $continueAsNewTargetWorkers */
        $continueAsNewTargetWorkers = new \ArrayObject();
        $this->continueAsNewTargetWorkers = $continueAsNewTargetWorkers;
        /** @var \ArrayObject<string, string> $stagedWorkflowWorkers */
        $stagedWorkflowWorkers = new \ArrayObject();
        $this->stagedWorkflowWorkers = $stagedWorkflowWorkers;
        /** @var \ArrayObject<string, string> $sdkBehaviorFlagReaders */
        $sdkBehaviorFlagReaders = new \ArrayObject();
        $this->sdkBehaviorFlagReaders = $sdkBehaviorFlagReaders;
        /** @var \ArrayObject<string, string> $leaseRegistrationTokens */
        $leaseRegistrationTokens = new \ArrayObject();
        $this->leaseRegistrationTokens = $leaseRegistrationTokens;
        /** @var \ArrayObject<string, string> $activityDeliveryTokens */
        $activityDeliveryTokens = new \ArrayObject();
        $this->activityDeliveryTokens = $activityDeliveryTokens;
        $this->avroJsonState = new AvroJsonState();
        $this->metricsObserver = new MetricsObserver($metrics ?? new NoopMetricsRecorder());
    }

    /** Narrow the encoded failure-report request budget for an application transport. */
    public function withFailureReportLimit(int $requestBytes): self
    {
        $copy = clone $this;
        $copy->failureReports = new FailureReportLimiter(new FailureReportLimits($requestBytes), $this->transport);

        return $copy;
    }

    /** @internal Freeze local diagnostic values before workflow code branches on them.
     * @param array<string, mixed> $outcome
     * @param array{message?: int, attempts?: array<int, int>} $originalSizes
     * @return array<string, mixed>
     */
    public function normalizeLocalFailure(array $outcome, array $originalSizes = []): array
    {
        $limit = $this->failureReports->effectiveLimit();
        try {
            return LocalFailureReports::bound($outcome, $limit, $originalSizes);
        } catch (FailureReportRefused $error) {
            if (!isset($outcome['failure_details'])) {
                throw $error;
            }
            // Workflow code has not seen the failure yet. Try admitting it without optional details.
            unset($outcome['failure_details']);

            return LocalFailureReports::bound($outcome, $limit, $originalSizes);
        }
    }

    public function payloadCodec(): PayloadCodec
    {
        return $this->codec;
    }

    public function metricsRecorder(): MetricsRecorder
    {
        return $this->metricsObserver->recorder;
    }

    public function withMetrics(MetricsRecorder $metrics): self
    {
        $copy = clone $this;
        $copy->metricsObserver = new MetricsObserver($metrics);
        $copy->metricsRequest = null;

        return $copy;
    }

    /**
     * Recreate custom authentication and HTTP configuration in the independent
     * lease-maintenance process. The trusted PHP file must return a Client with
     * this same runtime URI, namespace and protocol. It never runs user activity code.
     */
    public function withActivityLeaseBootstrap(string $path): self
    {
        $resolved = realpath($path);
        if ($resolved === false || !is_file($resolved) || !is_readable($resolved)) {
            throw new InvalidArgumentException('Activity lease bootstrap must be a readable PHP file.');
        }
        $copy = clone $this;
        $copy->activityLeaseBootstrap = $resolved;

        return $copy;
    }

    /** @internal Completion pipelining never replaces custom HTTP, tracing or metrics policy. */
    public function supportsCompletionPipelining(): bool
    {
        return $this->transport instanceof Psr18Transport && $this->transport->supportsCompletionSuspension()
            && !$this->metricsObserver->enabled() && $this->executionTelemetry === null;
    }

    /**
     * @internal
     * @param \Fiber<mixed, mixed, mixed, mixed> $owner
     */
    public function armWorkflowCompletion(\Fiber $owner, string $taskId): bool
    {
        return $this->supportsCompletionPipelining() && $this->transport instanceof Psr18Transport
            && $this->transport->armCompletionSuspension($owner,
                $this->baseUri.'/api/worker/workflow-tasks/'.$this->segment($taskId).self::TASK_COMPLETION_SUFFIX);
    }

    /**
     * @internal
     * @param \Fiber<mixed, mixed, mixed, mixed> $owner
     */
    public function disarmWorkflowCompletion(\Fiber $owner): void
    {
        if ($this->transport instanceof Psr18Transport) {
            $this->transport->disarmCompletionSuspension($owner);
        }
    }

    /** @internal Credentials travel only over the private helper input pipe.
     * @return array<string, mixed>
     */
    public function activityLeaseProcessConfiguration(): array
    {
        $configuration = ['base_uri' => $this->baseUri, 'namespace' => $this->namespace,
            'worker_protocol' => $this->workerProtocolVersion, 'bootstrap' => $this->activityLeaseBootstrap,
            // The helper renews and heartbeats as the lease owner, so it proves
            // those requests with the same registration tokens (sent over stdin).
            'lease_registration_tokens' => $this->leaseRegistrationTokens->getArrayCopy()];
        if ($this->activityLeaseBootstrap !== null) {
            return $configuration;
        }
        if (!$this->transport instanceof Psr18Transport || !$this->transport->supportsDefaultActivityLeaseProcess()
            || ($this->authentication !== null && !$this->authentication instanceof TokenAuthentication
                && !$this->authentication instanceof \DurableWorkflow\Auth\StaticHeadersAuthentication)) {
            throw new InvalidArgumentException('Independent activity maintenance requires withActivityLeaseBootstrap() for custom authentication or HTTP clients; their TLS and transport settings cannot be discarded.');
        }

        return $configuration + ['worker_headers' => $this->authentication?->headers(true) ?? [],
            'request_timeout_seconds' => $this->transport->defaultRequestTimeoutSeconds(),
            'worker_request_timeout_seconds' => $this->transport->defaultWorkerRequestTimeoutSeconds()];
    }

    /** @internal Bootstrap validation never makes a control-plane request. */
    public function activityLeaseEndpoint(): string
    {
        return $this->baseUri;
    }

    /** @internal Bind only the current execution context, including cloned Clients. */
    public function bindActivityLease(ActivityLeaseProcess $process): \Closure
    {
        return $this->activityLeaseBinding->enter($process);
    }

    /** Configure tracing before explicit cluster discovery and business I/O. */
    public function withTelemetry(ExecutionTelemetry $telemetry): self
    {
        $copy = clone $this;
        $copy->executionTelemetry = $telemetry;

        return $copy;
    }

    /** @internal Uses actual cached discovery; never performs optional I/O in a business command. */
    public function observabilityContextAvailable(): bool
    {
        return $this->observabilityContextSupported;
    }

    /**
     * @internal Keep Worker payload-transfer coordination on its own Client.
     * @param \Closure(string, array<string, mixed>|null, array<string, mixed>, RequestBudget|null): (?\Closure) $observer
     */
    public function withWorkerPayloadObserver(\Closure $observer): self
    {
        $copy = clone $this;
        $copy->workerPayloadObserver = $observer;

        return $copy;
    }

    /** @internal Isolate the cooperative worker's I/O policy from its caller's Client. */
    public function withBoundedWorkerRequests(): self
    {
        if (!$this->transport instanceof BoundedTransport || !$this->transport->supportsBoundedRequests()) {
            throw new InvalidArgumentException('Cooperative workers require a transport that honors bounded requests.');
        }
        if (($this->transport instanceof PayloadTransport && !$this->transport instanceof BoundedPayloadTransport)
            || ($this->transport instanceof PayloadUploadTransport && !$this->transport instanceof BoundedPayloadUploadTransport)) {
            throw new InvalidArgumentException('Cooperative workers require bounded payload transfer capabilities.');
        }
        $copy = clone $this;
        $copy->boundedWorkerRequests = true;

        return $copy;
    }

    /**
     * @internal The original Worker's registration already discovered
     * activity_lease_renewal; renewals then skip the per-renewal discovery read.
     */
    public function confirmActivityLeaseRenewalDiscovered(): void
    {
        $this->activityLeaseRenewalDiscovered = true;
    }

    /** @internal The longest time in seconds for each of the Worker's requests, while it stops; null for the usual one. */
    public function limitWorkerRequests(?int $seconds): void
    {
        $this->workerRequestLimit = $seconds;
    }

    /** @internal Whether lifecycle requests can enforce their complete I/O budget. */
    public function supportsBoundedWorkerRequests(): bool
    {
        return $this->transport instanceof BoundedTransport && $this->transport->supportsBoundedRequests();
    }

    /** @internal Query payload loading must keep observing the original claim. */
    public function supportsSupervisedQueryRequests(): bool
    {
        return $this->supportsBoundedWorkerRequests()
            && (!$this->transport instanceof PayloadTransport
                || $this->transport instanceof \DurableWorkflow\Transport\BoundedProgressPayloadTransport)
            && (!$this->transport instanceof PayloadUploadTransport
                || $this->transport instanceof BoundedPayloadUploadTransport);
    }

    /** Return a new client with the same transport, authentication, and codec for another namespace. */
    public function withNamespace(string $namespace): self
    {
        $copy = new self(
            $this->baseUri,
            $this->authentication,
            $namespace,
            $this->transport,
            $this->codec,
            maxExternalPayloadBytes: $this->maxExternalPayloadBytes,
            workerProtocolVersion: $this->workerProtocolVersion,
            payloadProtection: $this->payloadProtection,
            avroJson: $this->avroJson,
        );
        $copy->activityLeaseBootstrap = $this->activityLeaseBootstrap;
        if ($namespace === $this->namespace) {
            $copy->activityLeaseBinding = $this->activityLeaseBinding;
        }

        return $copy;
    }

    /** @return array<string, mixed> */
    public function health(): array
    {
        return $this->control('GET', '/health');
    }

    public function clusterInfo(bool $includeDiagnostics = false): ClusterInfo
    {
        $this->observabilityContextSupported = false;
        $this->claimedTaskReadyAgeSupported = false;
        $path = $includeDiagnostics ? self::CLUSTER_INFO_PATH.'?include=diagnostics' : self::CLUSTER_INFO_PATH;

        $info = $this->control('GET', $path);
        $this->avroJsonState->observe($info);
        $this->observabilityContextSupported = TraceCarrier::supported($info);
        $this->rememberClaimedTaskReadyAge($info['worker_protocol']['server_capabilities'] ?? null);
        $clusterInfo = ClusterInfo::fromArray($info);
        $this->workflowStreamDirectivesSupported = $clusterInfo->supportsWorkflowStreamDirectives();

        return $clusterInfo;
    }

    /**
     * Read one page of open-run version decisions for a proposed minimum supported version.
     *
     * Uses the existing control credential, namespace and control-request timeout policy.
     * Cursors are opaque and query-bound: pass the returned nextCursor unchanged with the
     * same filters. Counts precede state filtering and each page is a live observation,
     * not a durable snapshot or authorization to remove a version branch.
     *
     * @throws ServerCapabilityUnavailable when workflow_version_usage is not advertised
     * @throws \UnexpectedValueException when the v1 response or query identity is invalid
     */
    public function workflowVersionUsage(
        string $workflowType,
        string $changeId,
        int $minVersion,
        ?string $state = null,
        int $limit = 50,
        ?string $cursor = null,
    ): WorkflowVersionUsagePage {
        foreach ([[$workflowType, 255], [$changeId, 1024]] as [$identity, $maximum]) {
            if (strlen($identity) > $maximum || preg_match('/[^\s\p{Z}]/u', $identity) !== 1) {
                throw new InvalidArgumentException('Version usage needs nonblank UTF-8 workflow type and change ID within their byte limits.');
            }
        }
        if ($minVersion < -2147483648 || $minVersion > 2147483647
            || !in_array($state, [null, 'legacy', 'current', 'unknown'], true) || $limit < 1 || $limit > 200
            || ($cursor !== null && ($cursor === '' || preg_match('//u', $cursor) !== 1))) {
            throw new InvalidArgumentException('Invalid version-usage minimum, state, limit or opaque cursor.');
        }
        $info = ClusterInfo::fromArray($this->request('GET', self::CLUSTER_INFO_PATH, false,
            payloadPaths: static fn (array $metadata): array => []));
        if (!$info->supportsWorkflowVersionUsage()) {
            throw new ServerCapabilityUnavailable(ClusterInfo::WORKFLOW_VERSION_USAGE,
                'This Server does not advertise workflow_version_usage.');
        }
        $query = $this->withoutNulls([
            'workflow_type' => $workflowType, 'change_id' => $changeId, 'min_version' => $minVersion,
            'state' => $state, 'limit' => $limit, 'cursor' => $cursor,
        ]);
        $response = $this->request('GET', '/workflow-version-usage?'.http_build_query($query, '', '&', PHP_QUERY_RFC3986),
            false, payloadPaths: static fn (array $metadata): array => []);
        $page = WorkflowVersionUsagePage::fromArray($response, $cursor);
        if ($page->namespace !== $this->namespace || $page->workflowType !== $workflowType
            || $page->changeId !== $changeId || $page->minVersion !== $minVersion
            || $page->state !== $state || $page->limit !== $limit) {
            throw new \UnexpectedValueException('Version-usage response does not match the authenticated namespace and exact query.');
        }

        return $page;
    }

    /**
     * @param array<string, int|string> $filters
     * @return array<string, mixed>
     */
    public function listServiceCatalogEndpoints(array $filters = []): array
    {
        return $this->serviceCatalogRead('/service-catalog/endpoints', $filters);
    }

    /** @return array<string, mixed> */
    public function describeServiceCatalogEndpoint(string $endpointId): array
    {
        return $this->serviceCatalogRead('/service-catalog/endpoints', id: $endpointId);
    }

    /**
     * @param array<string, int|string> $filters
     * @return array<string, mixed>
     */
    public function listServiceCatalogServices(array $filters = []): array
    {
        return $this->serviceCatalogRead('/service-catalog/services', $filters);
    }

    /** @return array<string, mixed> */
    public function describeServiceCatalogService(string $serviceId): array
    {
        return $this->serviceCatalogRead('/service-catalog/services', id: $serviceId);
    }

    /**
     * @param array<string, int|string> $filters
     * @return array<string, mixed>
     */
    public function listServiceCatalogOperations(array $filters = []): array
    {
        return $this->serviceCatalogRead('/service-catalog/operations', $filters);
    }

    /** @return array<string, mixed> */
    public function describeServiceCatalogOperation(string $operationId): array
    {
        return $this->serviceCatalogRead('/service-catalog/operations', id: $operationId);
    }

    /**
     * @param array<string, int|string> $filters
     * @return array<string, mixed>
     */
    public function listServiceCatalogCalls(array $filters = []): array
    {
        return $this->serviceCatalogRead('/service-catalog/calls', $filters);
    }

    /** @return array<string, mixed> */
    public function describeServiceCatalogCall(string $callId): array
    {
        $response = $this->serviceCatalogRead('/service-catalog/calls', id: $callId);
        if (($response['payloads_in_observer_namespace'] ?? null) === true) {
            $response['output_available'] = is_array($response['result_envelope'] ?? null);
            $response['output'] = $response['output_available']
                ? $this->decodedResponsePayload($response, 'result')
                : null;
        }

        return $response;
    }

    /**
     * @param array<string, int|string> $filters
     * @return array<string, mixed>
     */
    private function serviceCatalogRead(string $path, array $filters = [], ?string $id = null): array
    {
        if ($id !== null) {
            if (trim($id) === '') {
                throw new InvalidArgumentException('Catalog detail requires a non-empty ID.');
            }
            $path .= '/'.$this->segment($id);
        }
        $schema = 'durable-workflow.v2.service-catalog-read.contract';
        $contract = $this->clusterInfo()->raw['service_catalog_read_contract'] ?? null;
        if (!is_array($contract) || ($contract['schema'] ?? null) !== $schema || ($contract['version'] ?? null) !== 1) {
            throw new ServerException(
                'The connected backend does not advertise service catalog operator reads with contract version 1.',
                501,
                'backend_capability_unavailable',
                [
                    'capability' => 'service_catalog_reads',
                    'required_contract' => $schema,
                    'required_contract_version' => 1,
                    'advertised_contract' => $contract,
                ],
            );
        }
        if ($filters !== []) {
            $path .= '?'.http_build_query($filters, '', '&', PHP_QUERY_RFC3986);
        }

        return $this->control('GET', $path);
    }

    /** Discover ordinary runtime capabilities using the worker credential. */
    public function workerClusterInfo(): ClusterInfo
    {
        $this->observabilityContextSupported = false;
        $this->claimedTaskReadyAgeSupported = false;
        $info = $this->worker('GET', self::CLUSTER_INFO_PATH);
        $this->avroJsonState->observe($info);
        $this->observabilityContextSupported = TraceCarrier::supported($info);
        $this->rememberClaimedTaskReadyAge($info['worker_protocol']['server_capabilities'] ?? null);
        $clusterInfo = ClusterInfo::fromArray($info);
        $this->workflowStreamDirectivesSupported = $clusterInfo->supportsWorkflowStreamDirectives();

        return $clusterInfo;
    }

    /** @internal Read cached discovery without adding I/O to task dispatch. */
    public function claimedTaskReadyAgeAvailable(): bool
    {
        return $this->claimedTaskReadyAgeSupported;
    }

    private function rememberClaimedTaskReadyAge(mixed $capabilities): void
    {
        $this->claimedTaskReadyAgeSupported = is_array($capabilities)
            && ($capabilities['claimed_task_ready_age'] ?? null) === true;
    }

    /**
     * `$timeoutCleanupSeconds` reserves that many seconds at the end of the run's execution or run
     * timeout for workflow-authored cleanup (Native 3.30.0 and later). It is sent only when set, must be
     * 1 to 86,400 and shorter than each timeout, and needs one of them. Native admits it only while a
     * live worker on the task queue advertises timeout cleanup, which a PHP worker does with
     * cooperative cancellation enabled; otherwise nothing starts and TimeoutCleanupNotSupported is
     * thrown. At the work deadline the run receives a cooperative cancellation request whose context
     * cause is `timeout`, and it always closes timed out.
     *
     * @param list<mixed> $input
     * @param array<string, mixed>|null $memo
     * @param array<string, mixed>|null $searchAttributes
     * @throws TimeoutCleanupNotSupported
     */
    public function startWorkflow(
        string $workflowType,
        string $workflowId,
        string $taskQueue,
        array $input = [],
        ?int $executionTimeoutSeconds = null,
        ?int $runTimeoutSeconds = null,
        ?string $duplicatePolicy = null,
        ?array $memo = null,
        ?array $searchAttributes = null,
        ?int $priority = null,
        ?string $fairnessKey = null,
        ?int $fairnessWeight = null,
        ?string $buildId = null,
        ?int $timeoutCleanupSeconds = null,
    ): WorkflowHandle {
        self::assertTimeoutCleanup($timeoutCleanupSeconds, $executionTimeoutSeconds, $runTimeoutSeconds);
        $body = $this->withoutNulls([
            'workflow_id' => $workflowId,
            'workflow_type' => $workflowType,
            'task_queue' => $taskQueue,
            'input' => $this->encodePayload($input, 'workflow_input'),
            'execution_timeout_seconds' => $executionTimeoutSeconds,
            'run_timeout_seconds' => $runTimeoutSeconds,
            'duplicate_policy' => $duplicatePolicy,
            'memo' => $memo,
            'search_attributes' => $searchAttributes,
            'priority' => $priority,
            'fairness_key' => $fairnessKey,
            'fairness_weight' => $fairnessWeight,
            'build_id' => $buildId,
            'timeout_cleanup_seconds' => $timeoutCleanupSeconds,
        ]);
        try {
            $response = $this->control('POST', '/workflows', $this->withObservabilityContext($body));
        } catch (ServerException $exception) {
            if ($timeoutCleanupSeconds !== null && TimeoutCleanupNotSupported::matches($exception)) {
                throw TimeoutCleanupNotSupported::fromServerException($exception, $taskQueue);
            }

            throw $exception;
        }

        return new WorkflowHandle(
            $this,
            (string) ($response['workflow_id'] ?? $workflowId),
            isset($response['run_id']) ? (string) $response['run_id'] : null,
            (string) ($response['workflow_type'] ?? $workflowType),
        );
    }

    public function workflowHandle(string $workflowId, ?string $selectedRunId = null): WorkflowHandle
    {
        return new WorkflowHandle($this, $workflowId, $selectedRunId);
    }

    public function describeWorkflow(string $workflowId, ?string $runId = null): WorkflowExecution
    {
        return $this->describeWorkflowExecution($workflowId, $runId, false);
    }

    /**
     * Returns workflow metadata with keyless previews for protected inputs and outputs.
     *
     * Protected envelopes are represented as ['$type' => 'protected', 'version' => 1].
     */
    public function describeWorkflowForObservation(string $workflowId, ?string $runId = null): WorkflowExecution
    {
        return $this->describeWorkflowExecution($workflowId, $runId, true);
    }

    private function describeWorkflowExecution(string $workflowId, ?string $runId, bool $observe): WorkflowExecution
    {
        $path = '/workflows/'.$this->segment($workflowId);
        if ($runId !== null) {
            $path .= '/runs/'.$this->segment($runId);
        }
        $response = $this->control('GET', $path);
        $this->assertPayloadNamespace($response);
        if ($observe) {
            $input = $this->observedResponsePayload($response, 'input');
            $output = $this->observedResponsePayload($response, 'output');

            return WorkflowExecution::fromArray($response, $workflowId, $runId, $input, $output);
        }
        $input = $this->decodedResponsePayload($response, 'input');
        $output = $this->decodedResponsePayload($response, 'output');
        if ($this->payloadProtection !== null) {
            unset($response['input'], $response['output']);
        }

        return WorkflowExecution::fromArray($response, $workflowId, $runId, $input, $output);
    }

    /** The task attention filter requires the Server's task_attention_workflow_list capability. */
    public function listWorkflows(
        ?string $workflowType = null,
        ?string $status = null,
        ?string $query = null,
        ?int $pageSize = null,
        ?string $nextPageToken = null,
        ?bool $taskAttention = null,
    ): WorkflowPage {
        $path = $this->pathWithQuery('/workflows', [
            'workflow_type' => $workflowType,
            'status' => $status,
            'query' => $query,
            'page_size' => $pageSize,
            'next_page_token' => $nextPageToken,
            'task_attention' => $taskAttention,
        ]);
        $response = $this->control('GET', $path);
        if ($taskAttention !== null && ($response['task_attention_filter'] ?? null) !== $taskAttention) {
            throw new ServerCapabilityUnavailable(ClusterInfo::WORKFLOW_TASK_ATTENTION_FILTER,
                'The Server did not apply the workflow task attention filter.');
        }
        $executions = [];
        foreach ((is_array($response['workflows'] ?? null) ? $response['workflows'] : []) as $value) {
            if (is_array($value)) {
                $executions[] = WorkflowExecution::fromArray($value);
            }
        }

        return new WorkflowPage(
            $executions,
            isset($response['next_page_token']) ? (string) $response['next_page_token'] : null,
            isset($response['workflow_count']) ? (int) $response['workflow_count'] : count($executions),
            $response,
        );
    }

    /**
     * Lazily enumerate workflow visibility results in the Server's order.
     * This is not a snapshot across concurrent changes.
     * The task attention filter requires the Server's task_attention_workflow_list capability.
     *
     * @return \Generator<int, WorkflowExecution>
     */
    public function iterateWorkflows(
        ?string $workflowType = null,
        ?string $status = null,
        ?string $query = null,
        ?int $pageSize = null,
        ?string $nextPageToken = null,
        ?bool $taskAttention = null,
    ): \Generator {
        return $this->iteratePages(function (?string $token) use ($workflowType, $status, $query, $pageSize, $taskAttention): array {
            $page = $this->listWorkflows($workflowType, $status, $query, $pageSize, $token, $taskAttention);
            $this->paginationItems($page->raw, 'workflows');

            return [$page->executions, $page->raw];
        }, $nextPageToken);
    }

    /** @return list<WorkflowRun> */
    public function listWorkflowRuns(string $workflowId): array
    {
        $response = $this->control('GET', '/workflows/'.$this->segment($workflowId).'/runs');
        $runs = [];
        foreach (($response['runs'] ?? []) as $value) {
            if (!is_array($value)) {
                continue;
            }
            $runs[] = new WorkflowRun(
                (string) ($value['workflow_id'] ?? $workflowId),
                (string) ($value['run_id'] ?? ''),
                (string) ($value['workflow_type'] ?? ''),
                isset($value['status']) ? (string) $value['status'] : null,
                (bool) ($value['is_current_run'] ?? false),
                $value,
            );
        }

        return $runs;
    }

    /**
     * Read one bounded history page. Pass its next_page_token to continue.
     *
     * @return array<string, mixed>
     */
    public function workflowHistory(
        string $workflowId,
        string $runId,
        ?int $pageSize = null,
        ?string $nextPageToken = null,
    ): array
    {
        return $this->control(
            'GET',
            $this->pathWithQuery(
                '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId).'/history',
                ['page_size' => $pageSize, 'next_page_token' => $nextPageToken],
            ),
        );
    }

    /**
     * Lazily enumerate the raw events of one exact run. This does not follow
     * continue-as-new or subscribe after the last page.
     *
     * @return \Generator<int, array<string, mixed>>
     */
    public function iterateWorkflowHistory(
        string $workflowId,
        string $runId,
        ?int $pageSize = null,
        ?string $nextPageToken = null,
    ): \Generator {
        return $this->iteratePages(function (?string $token) use ($workflowId, $runId, $pageSize): array {
            $page = $this->workflowHistory($workflowId, $runId, $pageSize, $token);

            return [$this->paginationItems($page, 'events'), $page];
        }, $nextPageToken);
    }

    /**
     * @param array<string, mixed> $page
     * @return list<array<string, mixed>>
     */
    private function paginationItems(array $page, string $field): array
    {
        $items = $page[$field] ?? null;
        if (!is_array($items) || !array_is_list($items)) {
            throw new PaginationException('The page must contain an ordered '.$field.' list.', 'invalid_page');
        }
        foreach ($items as $item) {
            if (!is_array($item) || array_is_list($item)) {
                throw new PaginationException('A page item must be an object.', 'invalid_item');
            }
        }

        return $items;
    }

    /**
     * @template T
     * @param \Closure(?string): array{0: list<T>, 1: array<string, mixed>} $fetch
     * @return \Generator<int, T>
     */
    private function iteratePages(\Closure $fetch, ?string $token): \Generator
    {
        $checkpoint = $token;
        $distance = 0;
        $power = 1;
        while (true) {
            [$items, $page] = $fetch($token);
            $next = $this->continuationToken($page);
            self::advancePaginationCycle($token, $next, $checkpoint, $distance, $power);
            foreach ($items as $item) {
                // yield from would reuse each page's integer keys and could
                // overwrite earlier items in iterator_to_array().
                yield $item;
            }
            unset($items, $page, $item);
            if ($next === null) {
                return;
            }
            $token = $next;
        }
    }

    /** @param array<string, mixed> $page */
    private function continuationToken(array $page): ?string
    {
        if (!array_key_exists('next_page_token', $page)) {
            throw new PaginationException('The page omitted its continuation token.', 'missing_continuation');
        }
        $next = $page['next_page_token'];
        if ($next !== null && !is_string($next)) {
            throw new PaginationException('A continuation token must be a string or null.', 'invalid_continuation');
        }

        return $next === '' ? null : $next;
    }

    private static function advancePaginationCycle(
        ?string $current,
        ?string $next,
        ?string &$checkpoint,
        int &$distance,
        int &$power,
    ): void {
        if ($next === null) {
            return;
        }
        // Brent's cycle detection retains two tokens, matching Rust, rather
        // than retaining every token in an unbounded export.
        if ($next === $current || $next === $checkpoint) {
            throw new PaginationException('The Server repeated a continuation token or formed a token cycle.', 'repeated_page_token');
        }
        if ($distance < PHP_INT_MAX) {
            ++$distance;
        }
        if ($distance >= $power) {
            $checkpoint = $next;
            $power = $power > intdiv(PHP_INT_MAX, 2) ? PHP_INT_MAX : $power * 2;
            $distance = 0;
        }
    }

    /** @return array<string, mixed> */
    public function workflowActivities(string $workflowId, string $runId): array
    {
        return $this->control(
            'GET',
            '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId).'/activities',
        );
    }

    /**
     * Inspect one activity's canonical result in an exact run.
     *
     * The response retains its diagnostic state. An available result_envelope
     * can be decoded with payloadCodec(); external bytes use the existing
     * authenticated, size- and checksum-verified payload transport.
     *
     * @return array<string, mixed>
     */
    public function workflowActivityResult(string $workflowId, string $runId, string $activityId): array
    {
        return $this->control(
            'GET',
            '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId)
                .'/activities/'.$this->segment($activityId).'/result',
        );
    }

    /** @return list<WorkflowStreamDescription> */
    public function listWorkflowStreams(string $workflowId, string $runId): array
    {
        $response = $this->control('GET', $this->workflowStreamPath($workflowId, $runId));
        $streams = [];
        foreach (($response['streams'] ?? []) as $value) {
            if (is_array($value)) {
                $streams[] = WorkflowStreamDescription::fromArray($value);
            }
        }

        return $streams;
    }

    public function describeWorkflowStream(
        string $workflowId,
        string $runId,
        string $streamName,
    ): WorkflowStreamDescription {
        $response = $this->control('GET', $this->workflowStreamPath($workflowId, $runId, $streamName));
        $stream = is_array($response['stream'] ?? null) ? $response['stream'] : [];

        return WorkflowStreamDescription::fromArray($stream);
    }

    /**
     * Read one bounded page starting at an inclusive offset.
     *
     * Delivery is at least once: persist `nextOffset` only after processing the
     * page, and make item processing idempotent. The cancellation callback is
     * checked before and after the bounded HTTP long poll.
     */
    public function subscribeWorkflowStream(
        string $workflowId,
        string $runId,
        string $streamName,
        int $fromOffset = 0,
        int $maxItems = 100,
        int $waitSeconds = 0,
        ?callable $cancelled = null,
    ): WorkflowStreamPage {
        $this->refuseProtectedBoundary();
        if ($cancelled !== null && $cancelled() === true) {
            throw new \RuntimeException('Workflow Stream subscription was cancelled.');
        }

        $path = $this->pathWithQuery(
            $this->workflowStreamPath($workflowId, $runId, $streamName).'/items',
            [
                'from' => max(0, $fromOffset),
                'max_items' => max(1, min(500, $maxItems)),
                'wait_seconds' => max(0, min(60, $waitSeconds)),
            ],
        );
        $response = $this->control('GET', $path);

        if ($cancelled !== null && $cancelled() === true) {
            throw new \RuntimeException('Workflow Stream subscription was cancelled.');
        }

        $items = [];
        foreach (($response['items'] ?? []) as $value) {
            if (! is_array($value)) {
                continue;
            }
            $payloadEnvelope = $value['payload'] ?? null;
            $payload = $payloadEnvelope;
            if (is_array($payloadEnvelope)
                && isset($payloadEnvelope['codec'], $payloadEnvelope['blob'])
            ) {
                $payload = $this->codec->decodeEnvelope($payloadEnvelope);
            }
            $items[] = new WorkflowStreamItem(
                (int) ($value['offset'] ?? 0),
                $payload,
                $payloadEnvelope,
                isset($value['payload_reference']) ? (string) $value['payload_reference'] : null,
                isset($value['payload_codec']) ? (string) $value['payload_codec'] : null,
                isset($value['idempotency_key']) ? (string) $value['idempotency_key'] : null,
                isset($value['origin']) ? (string) $value['origin'] : null,
                isset($value['origin_reference']) ? (string) $value['origin_reference'] : null,
                isset($value['item_type']) ? (string) $value['item_type'] : null,
                isset($value['content_type']) ? (string) $value['content_type'] : null,
                isset($value['emitted_at']) ? (string) $value['emitted_at'] : null,
                $value,
            );
        }
        $stream = is_array($response['stream'] ?? null) ? $response['stream'] : [];

        return new WorkflowStreamPage(
            WorkflowStreamDescription::fromArray($stream),
            $items,
            (int) ($response['next_offset'] ?? $fromOffset),
            (bool) ($response['terminal'] ?? false),
            $response,
        );
    }

    /**
     * @param callable(): bool|null $cancelled
     * @return \Generator<int, WorkflowStreamItem>
     */
    public function iterateWorkflowStream(
        string $workflowId,
        string $runId,
        string $streamName,
        int $fromOffset = 0,
        int $maxItems = 100,
        int $waitSeconds = 30,
        ?callable $cancelled = null,
    ): \Generator {
        $offset = max(0, $fromOffset);
        while ($cancelled === null || $cancelled() !== true) {
            $page = $this->subscribeWorkflowStream(
                $workflowId,
                $runId,
                $streamName,
                $offset,
                $maxItems,
                $waitSeconds,
                $cancelled,
            );
            foreach ($page->items as $item) {
                yield $item;
            }
            $offset = $page->nextOffset;
            if ($page->terminal) {
                return;
            }
        }
    }

    /** @param list<WorkflowStreamAppendItem> $items */
    public function appendWorkflowStream(
        string $workflowId,
        string $runId,
        string $streamName,
        array $items,
        ?int $maxPendingItems = null,
    ): WorkflowStreamAppendResult {
        $this->refuseProtectedBoundary();
        $response = $this->control(
            'POST',
            $this->workflowStreamPath($workflowId, $runId, $streamName).'/items',
            $this->withoutNulls([
                'items' => array_map(
                    fn (WorkflowStreamAppendItem $item): array => $item->toWire($this->codec),
                    $items,
                ),
                'max_pending_items' => $maxPendingItems,
            ]),
        );
        $stream = is_array($response['stream'] ?? null) ? $response['stream'] : [];

        return new WorkflowStreamAppendResult(
            WorkflowStreamDescription::fromArray($stream),
            array_values(array_map('intval', is_array($response['accepted_offsets'] ?? null)
                ? $response['accepted_offsets']
                : [])),
            (int) ($response['accepted'] ?? 0),
            (int) ($response['deduped'] ?? 0),
            $response,
        );
    }

    public function closeWorkflowStream(
        string $workflowId,
        string $runId,
        string $streamName,
        ?string $errorReason = null,
        ?int $retentionSeconds = null,
    ): WorkflowStreamDescription {
        $response = $this->control(
            'POST',
            $this->workflowStreamPath($workflowId, $runId, $streamName).'/close',
            $this->withoutNulls([
                'error_reason' => $errorReason,
                'retention_seconds' => $retentionSeconds,
            ]),
        );
        $stream = is_array($response['stream'] ?? null) ? $response['stream'] : [];

        return WorkflowStreamDescription::fromArray($stream);
    }

    /**
     * Export the selected run, optionally requiring an exact history schema revision.
     *
     * @return array<string, mixed>
     */
    public function exportWorkflowHistory(string $workflowId, string $runId, ?int $schemaVersion = null): array
    {
        $path = '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId).'/history/export';
        if ($schemaVersion === null) {
            return $this->control('GET', $path);
        }
        if (!in_array($schemaVersion, [1, 2, 3], true)) {
            throw new InvalidArgumentException('Unsupported workflow history export schema revision.');
        }
        $response = $this->control('GET', $path.'?schema_version='.$schemaVersion);
        if (($response['schema'] ?? null) !== 'durable-workflow.v2.history-export') {
            throw new \UnexpectedValueException('The workflow history export did not use the requested schema.');
        }
        if (($response['schema_version'] ?? null) !== $schemaVersion) {
            throw new \UnexpectedValueException('The workflow history export did not use the requested schema revision.');
        }

        return $response;
    }

    /**
     * Export the selected run as a verified revision-1 portable history envelope.
     *
     * Requests `schema=durable-workflow.portable.history-export&schema_version=1`
     * and returns the exact JSON text, ready for
     * {@see \DurableWorkflow\Worker\Replayer::replayPortableHistory()}. The
     * envelope must have exactly `schema`, `schema_version`, `replay_body` and
     * `integrity`, and its checksum must match. A signature is verified when
     * `$signingKey` is given. Use this export for a run whose activity failures
     * retain causes; the bundle export refuses such a run with 409
     * `history_export_portable_envelope_required`.
     *
     * @throws \UnexpectedValueException When the envelope or its integrity is invalid.
     */
    public function exportPortableWorkflowHistory(string $workflowId, string $runId, ?string $signingKey = null): string
    {
        if (!$this->transport instanceof RawJsonTransport) {
            throw new \LogicException('Portable history export needs a transport that returns the exact response text.');
        }
        $path = '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId).'/history/export'
            .'?schema=durable-workflow.portable.history-export&schema_version=1';
        try {
            $json = $this->transport->sendForJsonText('GET', $this->baseUri.'/api'.$path, $this->requestHeaders(false));
        } catch (TransportException $exception) {
            $details = $exception->response;
            $reason = is_array($details) && is_string($details['reason'] ?? null) ? $details['reason'] : null;
            throw new ServerException($exception->getMessage(), $exception->status ?? 0, $reason, $details, $exception);
        }
        PortableReplayHistory::verifyEnvelope($json, $signingKey);

        return $json;
    }

    /** @return array<string, mixed> */
    public function workflowDiagnostics(string $workflowId, ?string $runId = null): array
    {
        return $this->control(
            'GET',
            $this->workflowOperationPath($workflowId, $runId, 'debug'),
        );
    }

    /**
     * Read bounded run metadata without loading full diagnostics or application payloads.
     *
     * @param array<mixed> $searchAttributeKeys A list of explicit application context keys, at most 20.
     * @return array<string, mixed>
     */
    public function workflowObservation(
        string $workflowId,
        ?string $runId = null,
        array $searchAttributeKeys = [],
        ?int $historyPageSize = null,
        ?string $historyPageToken = null,
    ): array {
        if (!array_is_list($searchAttributeKeys) || count($searchAttributeKeys) > 20) {
            throw new InvalidArgumentException('Search attribute keys must be a list of at most 20 distinct strings.');
        }
        $seen = [];
        foreach ($searchAttributeKeys as $key) {
            if (!is_string($key) || $key === '' || strlen($key) > 255 || isset($seen[$key])) {
                throw new InvalidArgumentException('Search attribute keys must be distinct nonempty strings of at most 255 bytes.');
            }
            $seen[$key] = true;
        }
        if ($historyPageSize !== null && ($historyPageSize < 1 || $historyPageSize > 1000)) {
            throw new InvalidArgumentException('Observation history page size must be from 1 to 1000.');
        }
        if ($historyPageToken !== null && ($historyPageToken === '' || strlen($historyPageToken) > 4096)) {
            throw new InvalidArgumentException('Observation history cursor must be nonempty and at most 4096 bytes.');
        }
        $path = $this->workflowOperationPath($workflowId, $runId, 'observation');
        $parameters = $this->withoutNulls([
            'history_page_size' => $historyPageSize,
            'history_page_token' => $historyPageToken,
        ]);
        if ($searchAttributeKeys !== []) {
            $parameters = ['search_attribute_keys' => $searchAttributeKeys] + $parameters;
        }
        if ($parameters !== []) {
            $path .= '?'.http_build_query($parameters, '', '&', PHP_QUERY_RFC3986);
        }

        return $this->control('GET', $path);
    }

    /**
     * Send a signal and return the Server receipt.
     *
     * `$requestId` is the caller command key (1 to 255 Unicode characters). Omit it
     * to generate `sdk-php-signal-<hex>` once per call. The receipt always
     * carries `request_id`; retrying with the same key and intent returns the
     * retained receipt (`retained: true`) instead of a second signal.
     *
     * @param list<mixed> $arguments
     * @return array<string, mixed>
     */
    public function signalWorkflow(
        string $workflowId,
        string $signalName,
        array $arguments = [],
        ?string $runId = null,
        ?string $requestId = null,
    ): array {
        if ($this->payloadProtection !== null) {
            return $this->sendPreparedCommand($this->prepareSignal($workflowId, $signalName, $arguments, $runId, $requestId));
        }
        $requestId = $this->commandRequestId('signal', $requestId);
        $path = $this->workflowOperationPath($workflowId, $runId, 'signal/'.$this->segment($signalName));
        $response = $this->control('POST', $path, $this->withObservabilityContext([
            'input' => $this->codec->envelope($arguments),
            'request_id' => $requestId,
        ]), 'signal', $requestId);

        return $response + ['request_id' => $requestId];
    }

    /**
     * Start the workflow or reuse its open run, and signal it, in one Server transaction.
     *
     * Unlike startWorkflow(duplicatePolicy: 'use-existing') followed by signalWorkflow(), the
     * run cannot close in between. Needs a Server that advertises `signal_with_start` (native
     * Server, server#1133); otherwise this throws ServerCapabilityUnavailable before sending.
     *
     * - No run: a new run starts with `$input` and the start options (`start_outcome`
     *   `started_new`, HTTP 201).
     * - An open run, including the newest run after continue-as-new: the signal joins it
     *   (`start_outcome` `returned_existing_active`). Its input, deadlines and history are
     *   unchanged. `$duplicatePolicy` defaults to `use-existing`; `fail` refuses an open run
     *   with reason `instance_already_started`.
     * - A closed run: refused with reason `run_not_active` unless `$closedRunPolicy` is
     *   `start_new_run`, which starts a fresh run after it with this call's input and timeouts
     *   (`closed_run_id` names the closed run, which keeps its outcome).
     *
     * `$workflowType` must be the instance's type and `$taskQueue` the open run's queue.
     * `$requestId` is the signal's command key (1 to 255 Unicode characters); omit it to
     * generate `sdk-php-signal-with-start-<hex>` once per call. A retry with the same key,
     * signal name, arguments and workflow type returns the original receipt (`retained: true`),
     * even after the run closed or continued, and starts nothing.
     * With payload protection, persist {@see self::prepareSignalWithStart()}
     * before sending so a new process can reuse both exact encrypted inputs.
     *
     * The receipt carries the signal's `command_id`, `command_sequence`, `run_id` and `outcome`,
     * the start's `start_command_id`, `start_outcome` and `start_command_status`,
     * `intake_group_id` and `request_id`. Every refusal throws SignalWithStartFailed with nothing
     * written. An admitted signal is admitted once; effects it triggers still need their own
     * idempotency.
     *
     * @param list<mixed> $signalArguments
     * @param list<mixed> $input
     * @param array<string, mixed>|null $memo
     * @param array<string, mixed>|null $searchAttributes
     * @return array<string, mixed>
     * @throws SignalWithStartFailed
     * @throws ServerCapabilityUnavailable
     */
    public function signalWithStart(
        string $workflowType,
        string $workflowId,
        string $taskQueue,
        string $signalName,
        array $signalArguments = [],
        array $input = [],
        ?string $requestId = null,
        ?string $duplicatePolicy = null,
        ?string $closedRunPolicy = null,
        ?int $executionTimeoutSeconds = null,
        ?int $runTimeoutSeconds = null,
        ?array $memo = null,
        ?array $searchAttributes = null,
        ?string $businessKey = null,
        ?int $priority = null,
        ?string $fairnessKey = null,
        ?int $fairnessWeight = null,
        ?int $timeoutCleanupSeconds = null,
    ): array {
        $body = $this->signalWithStartBody(
            $workflowType, $taskQueue, $signalArguments, $input, $requestId, $duplicatePolicy, $closedRunPolicy,
            $executionTimeoutSeconds, $runTimeoutSeconds, $memo, $searchAttributes, $businessKey, $priority,
            $fairnessKey, $fairnessWeight, $timeoutCleanupSeconds,
        );
        $requestId = $body['request_id'];
        $path = '/workflows/'.$this->segment($workflowId).'/signal-with-start/'.$this->segment($signalName);
        $response = $this->control('POST', $path, $this->withObservabilityContext($body), 'signal-with-start', $requestId);

        return $response + ['request_id' => $requestId];
    }

    /** @param list<mixed> $signalArguments
     * @param list<mixed> $input
     * @param array<string, mixed>|null $memo
     * @param array<string, mixed>|null $searchAttributes
     * @return array<string, mixed>
     */
    private function signalWithStartBody(
        string $workflowType, string $taskQueue, array $signalArguments, array $input, ?string $requestId,
        ?string $duplicatePolicy, ?string $closedRunPolicy, ?int $executionTimeoutSeconds, ?int $runTimeoutSeconds,
        ?array $memo, ?array $searchAttributes, ?string $businessKey, ?int $priority, ?string $fairnessKey,
        ?int $fairnessWeight, ?int $timeoutCleanupSeconds = null,
    ): array {
        self::assertTimeoutCleanup($timeoutCleanupSeconds, $executionTimeoutSeconds, $runTimeoutSeconds);
        if ($closedRunPolicy !== null && !in_array($closedRunPolicy, ['reject', 'start_new_run'], true)) {
            throw new InvalidArgumentException('The closed run policy must be "reject" or "start_new_run".');
        }
        $this->requireSignalWithStart();
        $requestId = $this->commandRequestId('signal-with-start', $requestId);
        return $this->withoutNulls([
            'workflow_type' => $workflowType,
            'task_queue' => $taskQueue,
            'input' => $this->encodePayload($input, 'workflow_input'),
            'signal_input' => $signalArguments === [] && $this->payloadProtection === null
                ? null : $this->encodePayload($signalArguments, 'signal_input'),
            'request_id' => $requestId,
            'duplicate_policy' => $duplicatePolicy,
            'closed_run_policy' => $closedRunPolicy,
            'execution_timeout_seconds' => $executionTimeoutSeconds,
            'run_timeout_seconds' => $runTimeoutSeconds,
            'memo' => $memo,
            'search_attributes' => $searchAttributes,
            'business_key' => $businessKey,
            'priority' => $priority,
            'fairness_key' => $fairnessKey,
            'fairness_weight' => $fairnessWeight,
            'timeout_cleanup_seconds' => $timeoutCleanupSeconds,
        ]);
    }

    /**
     * The Server's timeout_cleanup_seconds field rules, checked before the request: 1 to 86,400 and
     * shorter than each timeout the caller sets. A namespace maximum can still shorten a timeout, and
     * the Server checks the allowance against the timeouts it applies.
     */
    private static function assertTimeoutCleanup(?int $allowance, ?int $executionTimeout, ?int $runTimeout): void
    {
        if ($allowance === null) {
            return;
        }
        if ($allowance < 1 || $allowance > self::MAX_TIMEOUT_CLEANUP_SECONDS) {
            throw new InvalidArgumentException('Timeout cleanup seconds must be from 1 to 86400.');
        }
        foreach (['execution' => $executionTimeout, 'run' => $runTimeout] as $kind => $timeout) {
            if ($timeout !== null && $allowance >= $timeout) {
                throw new InvalidArgumentException(
                    "Timeout cleanup ({$allowance} s) must be shorter than the {$kind} timeout ({$timeout} s).");
            }
        }
    }

    private function requireSignalWithStart(): void
    {
        if ($this->signalWithStartSupported !== true) {
            $this->signalWithStartSupported = ($this->clusterInfo()->capabilities[ClusterInfo::SIGNAL_WITH_START] ?? null) === true;
        }
        if (!$this->signalWithStartSupported) {
            throw new ServerCapabilityUnavailable(
                ClusterInfo::SIGNAL_WITH_START,
                'This Server does not advertise signal_with_start. Separate startWorkflow() and signalWorkflow() '
                .'calls are not atomic: the run can close between them and the signal is then refused.',
            );
        }
    }

    /**
     * Seal both atomic inputs for a retry after a lost response. Persist the
     * returned record and send it with {@see self::sendPreparedCommand()}.
     *
     * @param list<mixed> $signalArguments
     * @param list<mixed> $input
     * @param array<string, mixed>|null $memo
     * @param array<string, mixed>|null $searchAttributes
     */
    public function prepareSignalWithStart(
        string $workflowType,
        string $workflowId,
        string $taskQueue,
        string $signalName,
        array $signalArguments = [],
        array $input = [],
        ?string $requestId = null,
        ?string $duplicatePolicy = null,
        ?string $closedRunPolicy = null,
        ?int $executionTimeoutSeconds = null,
        ?int $runTimeoutSeconds = null,
        ?array $memo = null,
        ?array $searchAttributes = null,
        ?string $businessKey = null,
        ?int $priority = null,
        ?string $fairnessKey = null,
        ?int $fairnessWeight = null,
        ?int $timeoutCleanupSeconds = null,
    ): PreparedPayloadCommand {
        if ($this->payloadProtection === null) {
            throw new PayloadProtectionException('payload_protection_required');
        }
        $body = $this->signalWithStartBody(
            $workflowType, $taskQueue, $signalArguments, $input, $requestId, $duplicatePolicy, $closedRunPolicy,
            $executionTimeoutSeconds, $runTimeoutSeconds, $memo, $searchAttributes, $businessKey, $priority,
            $fairnessKey, $fairnessWeight, $timeoutCleanupSeconds,
        );
        $path = $this->workflowOperationPath($workflowId, null, 'signal-with-start').'/'.$this->segment($signalName);
        $record = PreparedPayloadCommand::prepared([
            'operation' => 'signal-with-start', 'namespace' => $this->namespace, 'workflow_id' => $workflowId,
            'run_id' => null, 'name' => $signalName, 'request_id' => $body['request_id'],
            'input' => $body['input'], 'signal_input' => $body['signal_input'],
            'start' => array_diff_key($body, array_flip(['input', 'signal_input', 'request_id'])),
            'wait_for' => null, 'wait_timeout_seconds' => null,
        ])->toArray();
        $prepared = $this->encodeRequestBody($body, 'POST', $path, false, $this->requestHeaders(false, $path), null);
        $record['input'] = $prepared['input'] ?? null;
        $record['signal_input'] = $prepared['signal_input'] ?? null;

        return PreparedPayloadCommand::fromArray($record);
    }

    /**
     * @param list<mixed> $arguments
     * @return array<string, mixed>
     */
    public function appendMessageStream(
        string $workflowId,
        string $streamName,
        string $messageId,
        array $arguments = [],
    ): array {
        $this->refuseProtectedBoundary();
        return $this->control(
            'POST',
            '/workflows/'.$this->segment($workflowId).'/message-streams/'.$this->segment($streamName).'/messages',
            [
                'message_id' => $messageId,
                'input' => $this->codec->envelope($arguments),
            ],
        );
    }

    /** @param list<mixed> $arguments */
    public function queryWorkflow(
        string $workflowId,
        string $queryName,
        array $arguments = [],
        ?string $runId = null,
    ): mixed {
        $path = $this->workflowOperationPath($workflowId, $runId, 'query/'.$this->segment($queryName));
        $response = $this->control('POST', $path, ['input' => $this->encodePayload($arguments, 'query_input')], 'query');

        return $this->resultFromResponse($response, 'query_result');
    }

    /**
     * Send an update and return its decoded result.
     *
     * With `$waitFor = 'completed'` (the default), an update that hasn't
     * completed when the wait ends throws UpdateStillPending. Call this again
     * with the same `$requestId` to keep waiting; the Server returns the
     * retained update instead of admitting a second one. With
     * `$waitFor = 'accepted'` this returns the acceptance receipt. Use
     * updateWorkflowReceipt() to read the raw receipt in either case.
     *
     * @param list<mixed> $arguments
     * @throws UpdateStillPending
     */
    public function updateWorkflow(
        string $workflowId,
        string $updateName,
        array $arguments = [],
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
        ?string $requestId = null,
        ?string $runId = null,
    ): mixed {
        $receipt = $this->updateWorkflowReceipt(
            $workflowId, $updateName, $arguments, $waitFor, $waitTimeoutSeconds, $requestId, $runId,
        );
        if ($waitFor === 'completed' && self::updateStillPending($receipt)) {
            $updateId = $receipt['update_id'] ?? null;
            $status = $receipt['update_status'] ?? null;
            $resolvedRun = $receipt['run_id'] ?? $runId;
            throw new UpdateStillPending(
                $workflowId,
                is_string($resolvedRun) ? $resolvedRun : null,
                $updateName,
                is_string($updateId) ? $updateId : null,
                (string) $receipt['request_id'],
                is_string($status) ? $status : null,
            );
        }

        return $this->resultFromResponse($receipt, 'update_result');
    }

    /**
     * Read an accepted update's outcome later by its update id, without submitting it again.
     *
     * By default this waits for the outcome, like updateWorkflow(). It returns the decoded
     * result of a completed update (including null), throws UpdateStillPending while the update
     * is still accepted, and throws UpdateFailed for a failed or rejected update, or for
     * 404 `update_not_found` (no retained update has that id, for example after pruning).
     * While the Server is away, it goes on asking until the wait time is over, or for
     * 5 minutes without one.
     * Needs a Server that advertises `update_outcome_reads` (native 3.6.0 and later).
     *
     * @throws UpdateStillPending
     * @throws UpdateFailed
     * @throws \LogicException when the Server doesn't advertise update_outcome_reads
     */
    public function updateOutcome(
        string $workflowId,
        string $updateId,
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
    ): mixed {
        $receipt = $this->updateOutcomeReceipt($workflowId, $updateId, $waitFor, $waitTimeoutSeconds);
        if ($waitFor === 'completed' && self::updateStillPending($receipt)) {
            $name = $receipt['update_name'] ?? null;
            $requestId = $receipt['request_id'] ?? null;
            $runId = $receipt['run_id'] ?? null;
            $status = $receipt['update_status'] ?? null;
            throw new UpdateStillPending(
                $workflowId,
                is_string($runId) ? $runId : null,
                is_string($name) ? $name : '',
                $updateId,
                is_string($requestId) ? $requestId : '',
                is_string($status) ? $status : null,
                fromOutcomeRead: true,
            );
        }

        return $this->resultFromResponse($receipt, 'update_result');
    }

    /**
     * Read an accepted update's Server receipt by update id (server#1131). It writes nothing.
     *
     * Refuses with a LogicException when the Server doesn't advertise `update_outcome_reads`:
     * resubmitting the update is never a substitute for reading it.
     *
     * @return array<string, mixed>
     * @throws UpdateFailed
     * @throws \LogicException when the Server doesn't advertise update_outcome_reads
     */
    public function updateOutcomeReceipt(
        string $workflowId,
        string $updateId,
        string $waitFor = 'accepted',
        ?int $waitTimeoutSeconds = null,
    ): array {
        if (!in_array($waitFor, ['accepted', 'completed'], true)) {
            throw new InvalidArgumentException('An update outcome read waits for "accepted" or "completed".');
        }
        if (trim($updateId) === '') {
            throw new InvalidArgumentException('An update outcome read needs the update id.');
        }
        $deadline = $waitTimeoutSeconds === null ? INF : microtime(true) + $waitTimeoutSeconds;
        $waits = $waitFor === 'completed';
        $subject = "update \"{$updateId}\" of workflow \"{$workflowId}\"";
        if ($this->updateOutcomeReadsSupported !== true) {
            $this->updateOutcomeReadsSupported = (($waits ? $this->outliveOutage($subject, $deadline, $this->clusterInfo(...)) : $this->clusterInfo())->capabilities['update_outcome_reads'] ?? null) === true;
        }
        if (!$this->updateOutcomeReadsSupported) {
            throw new \LogicException('This Server does not advertise update_outcome_reads, so an update outcome '
                .'cannot be read by id. Call updateWorkflow() again with the same requestId instead.');
        }
        $path = '/workflows/'.$this->segment($workflowId).'/updates/'.$this->segment($updateId);
        $read = function () use ($path, $waits, $waitTimeoutSeconds, $deadline): array {
            $query = $this->withoutNulls([
                'wait_for' => $waits ? 'completed' : null,
                'wait_timeout_seconds' => $waitTimeoutSeconds === null ? null
                    : max(min(1, $waitTimeoutSeconds), min($waitTimeoutSeconds, (int) ceil($deadline - microtime(true)))),
            ]);

            return $this->control('GET', $query === [] ? $path : $path.'?'.http_build_query($query, '', '&', PHP_QUERY_RFC3986), null, 'update');
        };
        $receipt = $waits ? $this->outliveOutage($subject, $deadline, $read) : $read();
        $this->validateProtectedResult($receipt);

        return $receipt;
    }

    /**
     * A completed wait that ended before the update finished carries no result. Returning the
     * receipt in its place would hand callers an array that looks like the handler's result.
     *
     * @param array<string, mixed> $receipt
     */
    private static function updateStillPending(array $receipt): bool
    {
        if (isset($receipt['result_envelope']) && is_array($receipt['result_envelope'])) {
            return false;
        }
        $status = $receipt['update_status'] ?? null;

        return ($receipt['wait_timed_out'] ?? null) === true
            || (is_string($status) && !in_array($status, ['completed', 'failed', 'rejected'], true));
    }

    /**
     * Send an update and return the Server receipt.
     *
     * `$requestId` is the caller command key (1 to 255 Unicode characters). Omit it
     * to generate `sdk-php-update-<hex>` once per call. The receipt always
     * carries `request_id`; retrying with the same key and intent returns the
     * retained receipt (`retained: true`) instead of a second update.
     *
     * @param list<mixed> $arguments
     * @return array<string, mixed>
     */
    public function updateWorkflowReceipt(
        string $workflowId,
        string $updateName,
        array $arguments = [],
        string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null,
        ?string $requestId = null,
        ?string $runId = null,
    ): array {
        if ($this->payloadProtection !== null) {
            return $this->sendPreparedCommand($this->prepareUpdate(
                $workflowId, $updateName, $arguments, $waitFor, $waitTimeoutSeconds, $requestId, $runId,
            ));
        }
        $requestId = $this->commandRequestId('update', $requestId);
        $path = $this->workflowOperationPath($workflowId, $runId, 'update/'.$this->segment($updateName));
        $response = $this->control('POST', $path, $this->withObservabilityContext($this->withoutNulls([
            'input' => $this->codec->envelope($arguments),
            'wait_for' => $waitFor,
            'wait_timeout_seconds' => $waitTimeoutSeconds,
            'request_id' => $requestId,
        ])), 'update', $requestId);

        return $response + ['request_id' => $requestId];
    }

    /**
     * Seal a signal once. Persist the returned record before sending when a
     * response may be lost or the retry may run in another process.
     *
     * @param list<mixed> $arguments
     */
    public function prepareSignal(
        string $workflowId, string $signalName, array $arguments = [], ?string $runId = null, ?string $requestId = null,
    ): PreparedPayloadCommand {
        return $this->preparePayloadCommand('signal', $workflowId, $signalName, $arguments, $runId, $requestId, null, null);
    }

    /** @param list<mixed> $arguments */
    public function prepareUpdate(
        string $workflowId, string $updateName, array $arguments = [], string $waitFor = 'completed',
        ?int $waitTimeoutSeconds = null, ?string $requestId = null, ?string $runId = null,
    ): PreparedPayloadCommand {
        return $this->preparePayloadCommand(
            'update', $workflowId, $updateName, $arguments, $runId, $requestId, $waitFor, $waitTimeoutSeconds,
        );
    }

    /** @param list<mixed> $arguments */
    private function preparePayloadCommand(
        string $operation, string $workflowId, string $name, array $arguments,
        ?string $runId, ?string $requestId, ?string $waitFor, ?int $waitTimeoutSeconds,
    ): PreparedPayloadCommand {
        if ($this->payloadProtection === null) {
            throw new PayloadProtectionException('payload_protection_required');
        }
        $key = $this->commandRequestId($operation, $requestId);
        $path = $this->workflowOperationPath($workflowId, $runId, $operation).'/'.$this->segment($name);
        $record = PreparedPayloadCommand::prepared([
            'operation' => $operation, 'namespace' => $this->namespace, 'workflow_id' => $workflowId,
            'run_id' => $runId, 'name' => $name, 'request_id' => $key,
            'input' => $this->encodePayload($arguments, $operation.'_input'),
            'wait_for' => $waitFor, 'wait_timeout_seconds' => $waitTimeoutSeconds,
        ])->toArray();
        $body = $this->encodeRequestBody($this->withoutNulls([
            'input' => $record['input'], 'request_id' => $key,
            'wait_for' => $waitFor, 'wait_timeout_seconds' => $waitTimeoutSeconds,
        ]), 'POST', $path, false, $this->requestHeaders(false, $path), null);
        $record['input'] = $body['input'] ?? null;

        return PreparedPayloadCommand::fromArray($record);
    }

    /** Send an exact prepared command. Credentials come from this client.
     * @return array<string, mixed>
     */
    public function sendPreparedCommand(PreparedPayloadCommand $command): array
    {
        if ($this->payloadProtection === null) {
            throw new PayloadProtectionException('payload_protection_required');
        }
        $record = $command->toArray();
        $this->assertPayloadNamespace($record);
        $operation = $record['operation'];
        $path = $this->workflowOperationPath($record['workflow_id'], $record['run_id'], $operation).'/'.$this->segment($record['name']);
        $requestId = $this->commandRequestId($operation, $record['request_id']);
        $body = $this->withoutNulls([
            'input' => $record['input'], 'request_id' => $requestId,
            'wait_for' => $record['wait_for'], 'wait_timeout_seconds' => $record['wait_timeout_seconds'],
        ]);
        if ($operation === 'signal-with-start') {
            $this->requireSignalWithStart();
            $body += ['signal_input' => $record['signal_input']] + $record['start'];
            $resolved = (new RuntimePayloads($this->transport, $this->baseUri, $this->requestHeaders(false, $path),
                $this->maxExternalPayloadBytes))->response($body, $path, false, [['input'], ['signal_input']]);
            $this->authenticatePreparedVector($resolved['input'], 'workflow_input');
            $this->authenticatePreparedVector($resolved['signal_input'], 'signal_input');
        }
        $receipt = $this->control('POST', $path, $this->withObservabilityContext($body), $operation, $requestId,
            preparedPayloads: true);
        $this->assertPayloadNamespace($receipt);
        if (isset($receipt['request_id']) && $receipt['request_id'] !== $requestId) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        if ($operation === 'update') {
            $this->validateProtectedResult($receipt);
        }

        return $receipt + ['request_id' => $requestId];
    }

    private function authenticatePreparedVector(mixed $envelope, string $boundary): void
    {
        if (!is_array($envelope) || !is_string($envelope['blob'] ?? null)) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        PayloadProtection::assertFrame($envelope['blob']);
        $values = $this->decodePayload($envelope, $boundary);
        if (!is_array($values) || !array_is_list($values)) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
    }

    /**
     * Close the run at once, without its cleanup. To let the workflow clean up first, use requestWorkflowCancellation().
     *
     * @return array<string, mixed>
     */
    public function cancelWorkflow(string $workflowId, ?string $reason = null, ?string $runId = null): array
    {
        return $this->control(
            'POST',
            $this->workflowOperationPath($workflowId, $runId, 'cancel'),
            $this->withObservabilityContext($this->withoutNulls(['reason' => $reason])),
        );
    }

    /** @param array<string, mixed> $body
     *  @return array<string, mixed>
     */
    private function withObservabilityContext(array $body): array
    {
        if (!$this->observabilityContextSupported || $this->executionTelemetry === null) {
            return $body;
        }
        $carrier = $this->executionTelemetry->capture();
        if ($carrier !== null) {
            $body['observability_context'] = $carrier;
        }

        return $body;
    }

    /**
     * Cancel a run and let its workflow clean up first. Needs workers with cooperative cancellation;
     * without them the run closes when the cleanup time is over.
     * Repeated requests retain the Server's original identity and deadline.
     *
     * @return array<string, mixed>
     */
    public function requestWorkflowCancellation(
        string $workflowId,
        ?string $reason = null,
        ?int $cleanupTimeoutSeconds = null,
        ?string $runId = null,
    ): array {
        if (trim($workflowId) === '' || ($runId !== null && trim($runId) === '')) {
            throw new InvalidArgumentException('Workflow ID and any selected run ID must be non-empty.');
        }
        if ($cleanupTimeoutSeconds !== null && ($cleanupTimeoutSeconds < 1 || $cleanupTimeoutSeconds > 3600)) {
            throw new InvalidArgumentException('Cleanup timeout must be between 1 and 3600 seconds.');
        }

        $protocol = $this->clusterInfo()->raw['worker_protocol'] ?? null;
        if (!is_array($protocol)
            || !is_string($protocol['version'] ?? null)
            || !Version::supportsCooperativeCancellation($protocol['version'])
            || !is_array($protocol['server_capabilities'] ?? null)
            || ($protocol['server_capabilities']['cooperative_cancellation'] ?? null) !== true) {
            throw new \LogicException(
                'Runtime must explicitly discover cooperative cancellation with compatible worker protocol 1.20.',
            );
        }

        $result = $this->control('POST', $this->workflowOperationPath($workflowId, $runId, 'request-cancellation'),
            $this->withoutNulls(['reason' => $reason, 'cleanup_timeout_seconds' => $cleanupTimeoutSeconds]),
        );
        try {
            if (($result['accepted'] ?? null) !== true
                || !is_bool($result['duplicate'] ?? null)
                || ($result['workflow_id'] ?? null) !== $workflowId
                || !is_string($result['run_id'] ?? null) || trim($result['run_id']) === ''
                || ($runId !== null && $result['run_id'] !== $runId)
                || !is_array($result['cancellation_request'] ?? null)
                || array_is_list($result['cancellation_request'])) {
                throw new InvalidArgumentException('Cancellation request response is not bound to the selected workflow/run.');
            }
            CancellationRequest::fromObservation($result['cancellation_request']);
        } catch (InvalidArgumentException $error) {
            throw new ServerException(
                'Invalid cooperative cancellation acknowledgment.', 200,
                'invalid_cooperative_cancellation_response', previous: $error,
            );
        }

        return $result;
    }

    /** @return array<string, mixed> */
    public function terminateWorkflow(string $workflowId, ?string $reason = null, ?string $runId = null): array
    {
        return $this->control(
            'POST',
            $this->workflowOperationPath($workflowId, $runId, 'terminate'),
            $this->withoutNulls(['reason' => $reason]),
        );
    }

    /** @return array<string, mixed> */
    public function repairWorkflow(string $workflowId, ?string $runId = null): array
    {
        return $this->control('POST', $this->workflowOperationPath($workflowId, $runId, 'repair'));
    }

    /** @return array<string, mixed> */
    public function redriveWorkflow(string $workflowId, string $failedRunId, ?string $requestId = null): array
    {
        return $this->control(
            'POST',
            $this->workflowOperationPath($workflowId, $failedRunId, 'redrive'),
            $this->withoutNulls(['request_id' => $requestId]),
        );
    }

    /** @return array<string, mixed> */
    public function archiveWorkflow(string $workflowId, ?string $reason = null, ?string $runId = null): array
    {
        return $this->control(
            'POST',
            $this->workflowOperationPath($workflowId, $runId, 'archive'),
            $this->withoutNulls(['reason' => $reason]),
        );
    }

    /**
     * Wait for a run's result.
     *
     * After 5 and after 30 seconds, and shortly before the timeout, the client asks the Server whether a worker can
     * take the run's next task. If none can, it logs a warning, and the timeout error says why the run waits.
     *
     * While the Server doesn't answer, or answers with 429, 502, 503 or 504, the client asks again
     * until the timeout is over.
     *
     * @throws WorkflowStillRunning when the run is still open after `$timeoutSeconds`
     */
    public function workflowResult(
        string $workflowId,
        ?string $selectedRunId = null,
        float $timeoutSeconds = 30.0,
        float $pollIntervalSeconds = 0.5,
        bool $followCurrentRun = true,
    ): mixed {
        $started = microtime(true);
        $deadline = $started + $timeoutSeconds;
        $lastQuestion = $deadline - ($timeoutSeconds < 5 ? $timeoutSeconds / 5 : 1);
        $questions = array_filter([$started + 5, $started + 30], static fn (float $at): bool => $at < $lastQuestion);
        $questions = $timeoutSeconds > 0 ? [...$questions, $lastQuestion] : [];
        $delay = 0.05;
        $waitReason = null;
        do {
            $runId = $followCurrentRun ? null : $selectedRunId;
            $path = '/workflows/'.$this->segment($workflowId);
            if ($runId !== null) {
                $path .= '/runs/'.$this->segment($runId);
            }
            // Waiting for terminal status needs no input or output bytes.
            $execution = WorkflowExecution::fromArray(
                $this->outliveOutage("workflow \"{$workflowId}\"", $deadline,
                    fn (): array => $this->request('GET', $path, false, payloadPaths: static fn (array $response): array => [])),
                $workflowId,
                $runId,
            );
            $this->assertPayloadNamespace($execution->raw);
            $status = strtolower((string) $execution->status);
            if (in_array($status, ['completed', 'failed', 'cancelled', 'canceled', 'terminated', 'timed_out', 'timeout'], true)) {
                $runId = $followCurrentRun ? $execution->runId : ($selectedRunId ?? $execution->runId);
                if ($runId === null) {
                    throw new WorkflowFailed("Workflow {$workflowId} reached a terminal state without a run ID.");
                }

                return $this->outliveOutage("workflow \"{$workflowId}\"", $deadline,
                    fn (): mixed => $this->terminalResult($workflowId, $runId, $status, $execution));
            }
            if (microtime(true) >= $deadline) {
                throw new WorkflowStillRunning("Workflow {$workflowId} was not terminal after {$timeoutSeconds} seconds"
                    .($waitReason === null ? '.' : ": {$waitReason}"));
            }
            if ($questions !== [] && microtime(true) >= $questions[0]) {
                $asked = array_shift($questions);
                $waitReason = $this->waitReason($execution->raw);
                if ($waitReason !== null && $asked !== $lastQuestion) {
                    $this->logger->warning("workflow \"{$workflowId}\" waits: {$waitReason}");
                }
                continue;
            }
            $now = microtime(true);
            $pause = min($delay, $pollIntervalSeconds, ($questions[0] ?? $deadline) - $now, $deadline - $now);
            usleep(max(1, (int) ($pause * 1_000_000)));
            $delay = min($delay * 1.5, max($pollIntervalSeconds, 0.05));
        } while (true);
    }

    /**
     * Repeats a read of a waiting client while the Server is away, until the wait is over.
     *
     * @template T
     * @param \Closure(): T $read
     * @return T
     */
    private function outliveOutage(string $subject, float $deadline, \Closure $read): mixed
    {
        $since = microtime(true);
        // A wait without an end gives up when the Server has been away for five minutes.
        $deadline = is_infinite($deadline) ? $since + 300 : $deadline;
        for ($attempt = 1; true; ++$attempt) {
            try {
                return $read();
            } catch (ServerException $error) {
                if (!TransientFailure::isUnansweredRead($error)) {
                    throw $error;
                }
                $now = microtime(true);
                if ($now >= $deadline) {
                    throw $attempt === 1 ? $error : new ServerException(sprintf(
                        'The Durable Workflow Server was away for %s while the client waited for %s. The workflow may still be running. Last error: %s',
                        $now - $since < 1.5 ? 'a second' : round($now - $since).' seconds', $subject, $error->getMessage()), $error->status, $error->reason, $error->details, $error);
                }
                if ($attempt === 1) {
                    $this->logger->warning("can't read {$subject}, trying again until the wait is over: {$error->getMessage()}");
                }
                $pause = TransientFailure::delay($attempt, TransientFailure::retryAfterSeconds($error, $now));
                usleep(max(1, (int) (min($pause, $deadline - $now) * 1_000_000)));
            }
        }
    }

    /**
     * A hint only: whatever goes wrong here must not disturb the wait.
     *
     * @param array<string, mixed> $run
     */
    private function waitReason(array $run): ?string
    {
        if (!is_string($run['task_queue'] ?? null)) {
            return null;
        }
        try {
            return WaitReason::describe($run, $this->request('GET', '/task-queues/'.$this->segment($run['task_queue']), false,
                budget: $this->transport instanceof BoundedTransport && $this->transport->supportsBoundedRequests() ? new RequestBudget(5) : null));
        } catch (\Throwable) {
            return null;
        }
    }

    public function startServiceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        mixed $arguments = null,
        ?ServiceOperationOptions $options = null,
    ): ServiceOperationHandle {
        $body = $this->serviceOperationBody($arguments, $options);
        $body['mode_override'] = 'async';
        $body['wait_for'] = 'accepted';
        $description = $this->requestServiceOperation(
            $endpointName,
            $serviceName,
            $operationName,
            $body,
        );

        if ($description->serviceCallId === '') {
            throw new ServerException(
                'The server accepted a service operation without returning a service call ID.',
                200,
                'invalid_service_operation_response',
                $description->raw,
            );
        }

        return new ServiceOperationHandle(
            $this,
            $endpointName,
            $serviceName,
            $operationName,
            $description->serviceCallId,
            $description,
        );
    }

    public function executeServiceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        mixed $arguments = null,
        ?ServiceOperationOptions $options = null,
    ): ServiceOperationDescription {
        $body = $this->serviceOperationBody($arguments, $options);
        $body['wait_for'] ??= 'completed';

        return $this->requestServiceOperation($endpointName, $serviceName, $operationName, $body);
    }

    public function describeServiceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        string $serviceCallId,
    ): ServiceOperationDescription {
        $response = $this->control(
            'GET',
            $this->serviceOperationPath(
                $endpointName,
                $serviceName,
                $operationName,
                'service-calls/'.$this->segment($serviceCallId),
            ),
        );

        return ServiceOperationDescription::fromArray($response, $endpointName, $serviceName, $operationName);
    }

    public function cancelServiceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        string $serviceCallId,
        ?string $reason = null,
    ): ServiceOperationDescription {
        $response = $this->control(
            'POST',
            $this->serviceOperationPath(
                $endpointName,
                $serviceName,
                $operationName,
                'service-calls/'.$this->segment($serviceCallId).'/cancel',
            ),
            $this->withoutNulls(['reason' => $reason]),
        );

        return ServiceOperationDescription::fromArray($response, $endpointName, $serviceName, $operationName);
    }

    /**
     * @param array<string, mixed>|null $memo
     * @param array<string, mixed>|null $searchAttributes
     *
     * @throws ScheduleAlreadyExists when the schedule id is taken, including by a deleted or exhausted schedule
     */
    public function createSchedule(
        ScheduleSpec $spec,
        ScheduleAction $action,
        ?string $scheduleId = null,
        ?string $overlapPolicy = null,
        ?int $jitterSeconds = null,
        ?int $maxRuns = null,
        ?array $memo = null,
        ?array $searchAttributes = null,
        bool $paused = false,
        ?string $note = null,
    ): ScheduleHandle {
        try {
            $response = $this->control('POST', '/schedules', $this->withoutNulls([
                'schedule_id' => $scheduleId,
                'spec' => $spec->toArray(),
                'action' => $this->scheduleAction($action),
                'overlap_policy' => $overlapPolicy,
                'jitter_seconds' => $jitterSeconds,
                'max_runs' => $maxRuns,
                'memo' => $memo,
                'search_attributes' => $searchAttributes,
                'paused' => $paused ?: null,
                'note' => $note,
            ]));
        } catch (ServerException $exception) {
            // Only the taken-id refusal is typed; every other 409 keeps its ServerException.
            if ($exception->status === 409 && $exception->reason === 'schedule_already_exists') {
                throw ScheduleAlreadyExists::fromServerException($exception, $scheduleId);
            }

            throw $exception;
        }

        return new ScheduleHandle($this, (string) ($response['schedule_id'] ?? $scheduleId ?? ''));
    }

    public function scheduleHandle(string $scheduleId): ScheduleHandle
    {
        return new ScheduleHandle($this, $scheduleId);
    }

    public function describeSchedule(string $scheduleId): ScheduleDescription
    {
        return ScheduleDescription::fromArray(
            $this->control('GET', '/schedules/'.$this->segment($scheduleId)),
            $scheduleId,
        );
    }

    /**
     * Return one server-filtered schedule page.
     *
     * Continuation tokens are opaque and must be reused with the same namespace and filters.
     */
    public function listSchedules(
        ?string $status = null,
        ?string $workflowType = null,
        ?string $query = null,
        ?int $pageSize = null,
        ?string $nextPageToken = null,
    ): SchedulePage
    {
        $response = $this->control('GET', $this->pathWithQuery('/schedules', [
            'status' => $status,
            'workflow_type' => $workflowType,
            'query' => $query,
            'page_size' => $pageSize,
            'next_page_token' => $nextPageToken,
        ]));
        $schedules = [];
        foreach (($response['schedules'] ?? []) as $value) {
            if (is_array($value)) {
                $schedules[] = ScheduleDescription::fromArray($value);
            }
        }

        return new SchedulePage(
            $schedules,
            isset($response['next_page_token']) ? (string) $response['next_page_token'] : null,
            $response,
        );
    }

    /** @param array<string, mixed> $changes */
    public function updateSchedule(string $scheduleId, array $changes): void
    {
        $action = $changes['action'] ?? null;
        if (is_array($action) && array_key_exists('input', $action)) {
            $this->assertOutboundAvroPayload($action['input'], 'schedule action input');
            if ($this->payloadProtection !== null) {
                $changes['action']['input'] = $this->encodePayload(
                    $this->codec->decodeEnvelope($action['input']), 'workflow_input',
                );
            }
        }

        $this->control('PUT', '/schedules/'.$this->segment($scheduleId), $changes);
    }

    public function pauseSchedule(string $scheduleId, ?string $note = null): void
    {
        $this->control('POST', '/schedules/'.$this->segment($scheduleId).'/pause', $this->withoutNulls(['note' => $note]));
    }

    public function resumeSchedule(string $scheduleId, ?string $note = null): void
    {
        $this->control('POST', '/schedules/'.$this->segment($scheduleId).'/resume', $this->withoutNulls(['note' => $note]));
    }

    /** @return array<string, mixed> */
    public function triggerSchedule(string $scheduleId, ?string $overlapPolicy = null): array
    {
        return $this->control(
            'POST',
            '/schedules/'.$this->segment($scheduleId).'/trigger',
            $this->withoutNulls(['overlap_policy' => $overlapPolicy]),
        );
    }

    /** @return array<string, mixed> */
    public function backfillSchedule(
        string $scheduleId,
        string $startTime,
        string $endTime,
        ?string $overlapPolicy = null,
    ): array {
        return $this->control('POST', '/schedules/'.$this->segment($scheduleId).'/backfill', $this->withoutNulls([
            'start_time' => $startTime,
            'end_time' => $endTime,
            'overlap_policy' => $overlapPolicy,
        ]));
    }

    public function deleteSchedule(string $scheduleId): void
    {
        $this->control('DELETE', '/schedules/'.$this->segment($scheduleId));
    }

    /** @return array<string, mixed> */
    public function scheduleHistory(string $scheduleId, ?int $limit = null, ?int $afterSequence = null): array
    {
        $query = http_build_query($this->withoutNulls([
            'limit' => $limit,
            'after_sequence' => $afterSequence,
        ]), '', '&', PHP_QUERY_RFC3986);
        $path = '/schedules/'.$this->segment($scheduleId).'/history';

        return $this->control('GET', $query === '' ? $path : $path.'?'.$query);
    }

    /** @return list<NamespaceDescription> */
    public function listNamespaces(): array
    {
        $response = $this->control('GET', '/namespaces');
        $result = [];
        foreach (($response['namespaces'] ?? []) as $value) {
            if (is_array($value)) {
                $result[] = NamespaceDescription::fromArray($value);
            }
        }

        return $result;
    }

    public function describeNamespace(string $name): NamespaceDescription
    {
        return NamespaceDescription::fromArray($this->control('GET', '/namespaces/'.$this->segment($name)));
    }

    /**
     * @param int|null $defaultActivityStartToCloseTimeoutSeconds The start-to-close timeout the Server
     *        records for a newly scheduled activity that sets no start-to-close, schedule-to-close or
     *        heartbeat timeout. Null keeps the Server default of 3,600 seconds.
     * @param int|null $maxWorkflowExecutionTimeoutSeconds Native 3.51.0+: the namespace's maximum
     *        workflow execution timeout. A new start that omits the timeout gets it, and a larger
     *        request is clamped. Null sets no maximum.
     * @param int|null $maxWorkflowRunTimeoutSeconds Native 3.51.0+: the same for the run timeout.
     */
    public function createNamespace(
        string $name,
        ?string $description = null,
        int $retentionDays = 30,
        ?int $defaultActivityStartToCloseTimeoutSeconds = null,
        ?int $maxWorkflowExecutionTimeoutSeconds = null,
        ?int $maxWorkflowRunTimeoutSeconds = null,
    ): NamespaceDescription {
        $body = ['name' => $name, 'description' => $description, 'retention_days' => $retentionDays];
        if ($defaultActivityStartToCloseTimeoutSeconds !== null) {
            $body['default_activity_start_to_close_timeout_seconds']
                = self::activityDeadlineDefault($defaultActivityStartToCloseTimeoutSeconds);
        }
        foreach ([
            'max_workflow_execution_timeout_seconds' => $maxWorkflowExecutionTimeoutSeconds,
            'max_workflow_run_timeout_seconds' => $maxWorkflowRunTimeoutSeconds,
        ] as $field => $seconds) {
            if ($seconds !== null) {
                $body[$field] = self::workflowTimeoutMaximum($seconds);
            }
        }

        return NamespaceDescription::fromArray($this->control('POST', '/namespaces', $body));
    }

    /**
     * @param int|false|null $defaultActivityStartToCloseTimeoutSeconds False leaves the namespace's
     *        activity deadline default unchanged, null restores the Server default of 3,600 seconds,
     *        and a positive integer sets it. It applies to activities scheduled after the update;
     *        already scheduled activities keep their recorded deadline.
     * @param int|false|null $maxWorkflowExecutionTimeoutSeconds Native 3.51.0+: false leaves the
     *        namespace's maximum workflow execution timeout unchanged, null clears it, and a positive
     *        integer sets it. It applies to workflows started after the update; existing runs keep
     *        their deadlines and retried starts keep their original decision.
     * @param int|false|null $maxWorkflowRunTimeoutSeconds Native 3.51.0+: the same for the run timeout.
     */
    public function updateNamespace(
        string $name,
        ?string $description = null,
        ?int $retentionDays = null,
        int|false|null $defaultActivityStartToCloseTimeoutSeconds = false,
        int|false|null $maxWorkflowExecutionTimeoutSeconds = false,
        int|false|null $maxWorkflowRunTimeoutSeconds = false,
    ): NamespaceDescription {
        $body = $this->withoutNulls(['description' => $description, 'retention_days' => $retentionDays]);
        if ($defaultActivityStartToCloseTimeoutSeconds !== false) {
            $body['default_activity_start_to_close_timeout_seconds'] = $defaultActivityStartToCloseTimeoutSeconds === null
                ? null
                : self::activityDeadlineDefault($defaultActivityStartToCloseTimeoutSeconds);
        }
        foreach ([
            'max_workflow_execution_timeout_seconds' => $maxWorkflowExecutionTimeoutSeconds,
            'max_workflow_run_timeout_seconds' => $maxWorkflowRunTimeoutSeconds,
        ] as $field => $seconds) {
            if ($seconds !== false) {
                $body[$field] = $seconds === null ? null : self::workflowTimeoutMaximum($seconds);
            }
        }

        return NamespaceDescription::fromArray($this->control('PUT', '/namespaces/'.$this->segment($name), $body));
    }

    /** The Server accepts 1 to 3,153,600,000 seconds, the start API's timeout range. */
    private static function workflowTimeoutMaximum(int $seconds): int
    {
        if ($seconds < 1 || $seconds > 3_153_600_000) {
            throw new InvalidArgumentException('A namespace workflow timeout maximum must be between 1 and 3,153,600,000 seconds.');
        }

        return $seconds;
    }

    private static function activityDeadlineDefault(int $seconds): int
    {
        if ($seconds < 1) {
            throw new InvalidArgumentException('The default activity start-to-close timeout must be a positive number of seconds.');
        }

        return $seconds;
    }

    public function deleteNamespace(string $name): NamespaceDescription
    {
        return NamespaceDescription::fromArray($this->control('DELETE', '/namespaces/'.$this->segment($name)));
    }

    /** @param array<string, mixed>|null $config */
    public function setNamespaceExternalStorage(
        string $name,
        string $driver,
        bool $enabled = true,
        ?int $thresholdBytes = null,
        ?array $config = null,
    ): NamespaceDescription {
        if ($thresholdBytes !== null && $thresholdBytes < 1) {
            throw new InvalidArgumentException('Namespace external storage threshold must be at least one byte.');
        }

        return NamespaceDescription::fromArray($this->control(
            'PUT',
            '/namespaces/'.$this->segment($name).'/external-storage',
            $this->withoutNulls([
                'driver' => $driver,
                'enabled' => $enabled,
                'threshold_bytes' => $thresholdBytes,
                'config' => $config,
            ]),
        ));
    }

    public function listSearchAttributes(): SearchAttributeCollection
    {
        return SearchAttributeCollection::fromArray($this->control('GET', '/search-attributes'));
    }

    /** @return array<string, mixed> */
    public function systemHealth(): array
    {
        return $this->control('GET', '/system/health');
    }

    /** @return array<string, mixed> */
    public function operatorMetrics(): array
    {
        return $this->control('GET', '/system/operator-metrics');
    }

    /** @return array<string, mixed> */
    public function operatorDashboard(): array
    {
        return $this->control('GET', '/system/operator-dashboard');
    }

    /**
     * Dashboard aggregates without fleet-wide history audits. Unevaluated
     * audit counts remain null. Servers without this route report HTTP 404.
     *
     * @return array<string, mixed>
     */
    public function boundedOperatorDashboard(): array
    {
        return $this->control('GET', '/system/operator-dashboard/bounded');
    }

    /**
     * Bounded workflow aggregates for explicit types. An empty list matches
     * no workflows. Operational metrics retain their namespace scope.
     * Servers without this additive route report their original HTTP 404.
     *
     * @param list<string> $workflowTypes
     * @return array<string, mixed>
     */
    public function workflowTypeOperatorDashboard(array $workflowTypes): array
    {
        return $this->control('GET', $this->pathWithQuery('/system/operator-dashboard/bounded/workflow-types', [
            'workflow_types' => $this->dashboardWorkflowTypeQuery($workflowTypes),
        ]));
    }

    /** @param array<mixed> $workflowTypes */
    private function dashboardWorkflowTypeQuery(array $workflowTypes): string
    {
        if (!array_is_list($workflowTypes)) {
            throw new InvalidArgumentException('Dashboard workflow types must be a list of nonempty strings.');
        }
        foreach ($workflowTypes as $type) {
            if (!is_string($type) || $type === '') {
                throw new InvalidArgumentException('Dashboard workflow types must be a list of nonempty strings.');
            }
        }
        $types = json_encode($workflowTypes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
        if (strlen(rawurlencode($types)) > 4096) {
            throw new InvalidArgumentException('The encoded dashboard workflow type selection exceeds 4096 bytes.');
        }

        return $types;
    }

    /**
     * Read one page of worker registrations.
     *
     * Native Server 3.13.0 and later return at most 100 registrations per page
     * in worker id order and a `next_page_token` that is null on the last page.
     * Pass a non-null token back unchanged with the same namespace and filters
     * to read the next page. Older Servers return every registration in one
     * response without a `next_page_token`.
     *
     * @return array<string, mixed>
     */
    public function listWorkers(
        ?string $taskQueue = null,
        ?string $status = null,
        ?int $pageSize = null,
        ?string $nextPageToken = null,
    ): array {
        return $this->control('GET', $this->pathWithQuery('/workers', [
            'task_queue' => $taskQueue,
            'status' => $status,
            'page_size' => $pageSize,
            'next_page_token' => $nextPageToken,
        ]));
    }

    /**
     * Read every worker registration by following `next_page_token`, making at
     * most `$maxPages` requests.
     *
     * Returns the last page read with `workers` replaced by every registration
     * read, in the Server's order. `next_page_token` is null when the list is
     * complete, or the unread continuation when `$maxPages` stopped the read.
     * A Server that does not page the worker list (no `next_page_token` in its
     * response) is read with one request and its response is returned as is.
     *
     * @return array<string, mixed>
     * @throws PaginationException when a page is malformed or a token repeats
     */
    public function listAllWorkers(
        ?string $taskQueue = null,
        ?string $status = null,
        ?int $pageSize = null,
        int $maxPages = self::LIST_ALL_WORKERS_MAX_PAGES,
    ): array {
        if ($maxPages < 1) {
            throw new InvalidArgumentException('The worker list page bound must be at least 1.');
        }

        $page = $this->listWorkers($taskQueue, $status, $pageSize);
        if (!array_key_exists('next_page_token', $page)) {
            return $page;
        }

        $workers = $this->paginationItems($page, 'workers');
        $next = $this->continuationToken($page);
        $seen = [];
        for ($read = 1; $next !== null && $read < $maxPages; ++$read) {
            $seen[$next] = true;
            $page = $this->listWorkers($taskQueue, $status, $pageSize, $next);
            array_push($workers, ...$this->paginationItems($page, 'workers'));
            $next = $this->continuationToken($page);
            if ($next !== null && isset($seen[$next])) {
                throw new PaginationException('The Server repeated a continuation token or formed a token cycle.', 'repeated_page_token');
            }
        }

        return [...$page, 'workers' => $workers, 'next_page_token' => $next];
    }

    /** @return array<string, mixed> */
    public function describeWorker(string $workerId): array
    {
        return $this->control('GET', '/workers/'.$this->segment($workerId));
    }

    /** @return array<string, mixed> */
    public function listTaskQueues(): array
    {
        return $this->control('GET', '/task-queues');
    }

    /** @return array<string, mixed> */
    public function describeTaskQueue(string $taskQueue): array
    {
        return $this->control('GET', '/task-queues/'.$this->segment($taskQueue));
    }

    /**
     * Read whether activity dispatch is paused on one task queue of the client's namespace.
     *
     * Returns the Server's answer: `namespace`, `task_queue` and `activity_dispatch`
     * (`state` `paused` or `active`, `paused`, `reason`, `paused_at`, `paused_by`,
     * `resumed_at`, `resumed_by`). Needs an operator credential and a Server that advertises
     * `task_queue_activity_dispatch_pause` (native 3.8.0 and later).
     *
     * @return array<string, mixed>
     * @throws ServerCapabilityUnavailable when the Server has no activity dispatch routes
     * @throws ServerException for any other refusal, for example 403 for a worker credential
     */
    public function describeTaskQueueActivityDispatch(string $taskQueue): array
    {
        return $this->taskQueueActivityDispatch('GET', $taskQueue, '');
    }

    /**
     * Pause activity dispatch on one task queue of the client's namespace (native Server 3.8.0).
     *
     * While paused, no activity task on the queue is leased; leased activities keep running and
     * workflow tasks are still delivered. The answer is the Server's: `namespace`, `task_queue`,
     * `outcome` (`paused`, or `already_paused` when nothing changed and the original pause is
     * reported) and `activity_dispatch`. `$reason` is optional, at most 1000 characters; the
     * Server records the credential's principal as the one who paused. The request is sent once
     * and never retried, so a lost answer can be checked with describeTaskQueueActivityDispatch().
     *
     * @return array<string, mixed>
     * @throws ServerCapabilityUnavailable when the Server has no activity dispatch routes
     * @throws ServerException for any other refusal: 403 for a worker credential or another
     *                         tenant's namespace, 422 with `errors` for an invalid reason or queue name
     */
    public function pauseTaskQueueActivityDispatch(string $taskQueue, ?string $reason = null): array
    {
        return $this->taskQueueActivityDispatch('POST', $taskQueue, '/pause', $this->withoutNulls(['reason' => $reason]));
    }

    /**
     * Resume activity dispatch on one task queue of the client's namespace (native Server 3.8.0).
     *
     * The answer is the Server's: `namespace`, `task_queue`, `outcome` (`resumed`, or
     * `not_paused` when nothing changed) and `activity_dispatch`. Sent once, never retried.
     *
     * @return array<string, mixed>
     * @throws ServerCapabilityUnavailable when the Server has no activity dispatch routes
     * @throws ServerException for any other refusal, for example 403 for a worker credential
     */
    public function resumeTaskQueueActivityDispatch(string $taskQueue): array
    {
        return $this->taskQueueActivityDispatch('POST', $taskQueue, '/resume');
    }

    /**
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>
     */
    private function taskQueueActivityDispatch(string $method, string $taskQueue, string $action, ?array $body = null): array
    {
        $path = '/task-queues/'.$this->segment($taskQueue).'/activity-dispatch'.$action;
        try {
            return $this->control($method, $path, $body);
        } catch (ServerException $exception) {
            if (ServerCapabilityUnavailable::isMissingRoute($exception)) {
                throw ServerCapabilityUnavailable::fromMissingRoute(
                    $exception,
                    ClusterInfo::TASK_QUEUE_ACTIVITY_DISPATCH_PAUSE,
                    'The connected Server does not support pausing activity dispatch on a task queue. '
                        .'It needs to advertise task_queue_activity_dispatch_pause (native Durable Workflow Server 3.8.0 or later).',
                );
            }

            throw $exception;
        }
    }

    public function createSearchAttribute(string $name, string $type): SearchAttributeDefinition
    {
        return SearchAttributeDefinition::fromArray($this->control('POST', '/search-attributes', [
            'name' => $name,
            'type' => $type,
        ]), $name);
    }

    public function deleteSearchAttribute(string $name): SearchAttributeDefinition
    {
        return SearchAttributeDefinition::fromArray(
            $this->control('DELETE', '/search-attributes/'.$this->segment($name)),
            $name,
        );
    }

    /**
     * Registers a low-level worker.
     *
     * Workflow command contracts may omit `update_validators` for backward compatibility.
     * When present, `update_validators` is a `list<string>` of declared update names. A
     * non-empty list requires the `update_validation_tasks` capability, and the worker
     * must poll and answer update validation tasks.
     *
     * @param list<string> $workflowTypes
     * @param list<string> $activityTypes
     * @param list<string> $capabilities
     * @param array<array-key, array{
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
     *     update_validators?: list<string>,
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
     * }>|null $workflowCommandContracts
     * @param array<string, array<string, bool|int|string|list<string>>>|null $capabilityManifest
     * @param array<array-key, string>|null $workflowDefinitionFingerprints
     * @param list<string>|null $supportedPatchIds Opt in from a worker that can replay tracked turns.
     *     An empty list opts in before any patch is deployed. Check stagedWorkflowPatchesNegotiated()
     *     before consuming the tracked history and keep the registration token for claim release.
     * @return array<string, mixed>
     * @throws InvalidArgumentException
     */
    public function registerWorker(
        string $workerId,
        string $taskQueue,
        array $workflowTypes,
        array $activityTypes,
        array $capabilities = [
            'query_tasks',
            'workflow_updates',
            'message_streams',
            'memo_upserts',
            'typed_search_attributes',
            'durable_selection',
            TaskDelivery::CAPABILITY,
        ],
        int $maxConcurrentWorkflowTasks = 1,
        int $maxConcurrentActivityTasks = 1,
        ?string $buildId = null,
        ?array $workflowCommandContracts = null,
        ?array $capabilityManifest = null,
        int $maxConcurrentWorkerSessions = 10,
        ?array $workflowDefinitionFingerprints = null,
        ?array $supportedPatchIds = null,
    ): array {
        if ($this->workerProtocolVersion !== '1.20') {
            $capabilities = array_values(array_filter($capabilities,
                static fn (string $capability): bool => $capability !== TaskDelivery::CAPABILITY));
        }
        if (in_array('message_streams', $capabilities, true) && !Version::supportsMessageStreams()) {
            throw new InvalidArgumentException('Message streams require worker protocol 1.15 or newer.');
        }
        if (in_array('durable_selection', $capabilities, true) && !Version::supportsDurableSelection()) {
            throw new InvalidArgumentException('Durable selection requires worker protocol 1.19 or newer.');
        }

        $capabilityManifest ??= CapabilityManifest::forCapabilities($capabilities);

        foreach ($workflowCommandContracts ?? [] as $workflowType => $contract) {
            if (!array_key_exists('update_validators', $contract)) {
                continue;
            }

            /** @var mixed $validators Runtime callers may pass any shape. */
            $validators = $contract['update_validators'];
            if (!is_array($validators) || !array_is_list($validators)) {
                throw new InvalidArgumentException("update_validators must be a list of update names for workflow type {$workflowType}.");
            }
            foreach ($validators as $validator) {
                if (!is_string($validator) || !in_array($validator, $contract['updates'], true)) {
                    throw new InvalidArgumentException(
                        "Every update validator must name a declared update; workflow type {$workflowType} declares a validator for an unknown update.",
                    );
                }
            }
            if ($validators !== [] && !in_array('update_validation_tasks', $capabilities, true)) {
                throw new InvalidArgumentException(
                    "Workflow type {$workflowType} declares update validators; advertise the update_validation_tasks capability and poll update_validation tasks.",
                );
            }
        }

        $offerStagedPatches = false;
        $offerFlagReader = false;
        if ($supportedPatchIds !== null) {
            self::assertSupportedPatchIds($supportedPatchIds);
            if ($workflowTypes !== [] && $this->workerProtocolVersion === Version::WORKER_PROTOCOL) {
                $protocol = $this->workerClusterInfo()->raw['worker_protocol'] ?? null;
                $offerStagedPatches = is_array($protocol)
                    && self::supportsStagedWorkflowPatches($protocol['server_capabilities'] ?? null);
                // A flag reader needs logical turns, so it is offered only with the tracked profile.
                $offerFlagReader = $offerStagedPatches
                    && self::supportsSdkBehaviorFlagReader($protocol['server_capabilities'] ?? null);
            }
        }
        if ($offerStagedPatches) {
            $descriptor = ['supported' => true, 'minimum_protocol_version' => Version::TRACKED_WORKFLOW_TASK_PROTOCOL];
            $capabilityManifest['workflow_task_turns'] = $descriptor;
            $capabilityManifest['staged_workflow_patches'] = $descriptor;
            if ($offerFlagReader) {
                $capabilityManifest[SdkBehaviorFlags::CAPABILITY] = $descriptor;
            }
            // The tracked profile uses the established workflow poll transport.
            $capabilities = array_values(array_filter($capabilities,
                static fn (string $capability): bool => $capability !== TaskDelivery::CAPABILITY));
        }

        // server#1794: ask for Avro JSON workflow-task responses only under the v2 descriptor, which keeps
        // maps in stored order. Never list v1: a Server that advertises only v1 (Native 3.56.0 or older)
        // stored Avro JSON input with its maps sorted, and PHP arrays are ordered.
        $capabilities = array_values(array_filter($capabilities,
            static fn (string $capability): bool => $capability !== AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1));
        $avroJsonResponses = $this->avroJsonResponsesRequested($workflowTypes);
        if ($avroJsonResponses && !in_array(AvroJsonPayloads::WORKFLOW_TASK_RESPONSES, $capabilities, true)) {
            $capabilities[] = AvroJsonPayloads::WORKFLOW_TASK_RESPONSES;
        }
        // server#1598: Avro JSON activity arguments ride only on provisional deliveries, and only under v2.
        $capabilities = array_values(array_filter($capabilities,
            static fn (string $capability): bool => $capability !== AvroJsonPayloads::ACTIVITY_ARGUMENTS_V1));
        $offersActivityDelivery = in_array(ActivityDelivery::CAPABILITY, $capabilities, true);
        $avroJsonArguments = $offersActivityDelivery && $this->avroJsonArgumentsRequested($activityTypes);
        if ($avroJsonArguments && !in_array(AvroJsonPayloads::ACTIVITY_ARGUMENTS, $capabilities, true)) {
            $capabilities[] = AvroJsonPayloads::ACTIVITY_ARGUMENTS;
        }
        unset($this->continueAsNewTargetWorkers[$workerId], $this->stagedWorkflowWorkers[$workerId],
            $this->sdkBehaviorFlagReaders[$workerId], $this->activityDeliveryTokens[$workerId]);
        $this->avroJsonState->setToken($workerId, null);
        $this->avroJsonState->setArgumentToken($workerId, null);
        $registration = $this->worker('POST', '/worker/register', $this->withoutNulls([
            'worker_id' => $workerId,
            'task_queue' => $taskQueue,
            'runtime' => 'php',
            'sdk_version' => SdkIdentity::registration(),
            'supported_workflow_types' => $workflowTypes,
            'supported_activity_types' => $activityTypes,
            'workflow_command_contracts' => $this->registrationMap($workflowCommandContracts),
            'workflow_definition_fingerprints' => $this->registrationMap($workflowDefinitionFingerprints),
            'capabilities' => $capabilities,
            'capability_manifest' => $capabilityManifest,
            'supported_patch_ids' => $offerStagedPatches ? $supportedPatchIds : null,
            'max_concurrent_workflow_tasks' => $maxConcurrentWorkflowTasks,
            'max_concurrent_activity_tasks' => $maxConcurrentActivityTasks,
            'max_concurrent_worker_sessions' => $maxConcurrentWorkerSessions,
            'build_id' => $buildId,
            'process_metrics' => ['process_id' => getmypid(), 'process_uptime_seconds' => 0],
        ]));
        if ($offerStagedPatches
            && ($registration['registered'] ?? null) === true
            && ($registration['worker_id'] ?? null) === $workerId
            && ($registration['namespace'] ?? null) === $this->namespace
            && ($registration['task_queue'] ?? null) === $taskQueue
            && ($registration['protocol_version'] ?? null) === Version::TRACKED_WORKFLOW_TASK_PROTOCOL
            && self::supportsStagedWorkflowPatches($registration['server_capabilities'] ?? null)) {
            $token = $registration['registration_token'] ?? null;
            if (!is_string($token) || preg_match('/\A[a-f0-9]{32}\z/', $token) !== 1) {
                throw new ServerException('The tracked worker registration receipt is invalid.', 200,
                    'invalid_staged_workflow_patch_registration');
            }
            $this->stagedWorkflowWorkers[$workerId] = $taskQueue;
            if ($offerFlagReader && self::supportsSdkBehaviorFlagReader($registration['server_capabilities'] ?? null)) {
                $this->sdkBehaviorFlagReaders[$workerId] = $taskQueue;
            }
        }
        if ($offerFlagReader && !isset($this->sdkBehaviorFlagReaders[$workerId])) {
            // Never run as a non-reader after offering: the Server's eligibility would disagree with this worker's.
            unset($this->stagedWorkflowWorkers[$workerId]);
            throw new ServerException('The worker registration did not acknowledge the offered SDK behaviour flag reader.', 200,
                'sdk_behavior_flags_reader_registration_mismatch', $registration);
        }
        $this->taskDelivery->registered($workerId, $taskQueue, $this->workerProtocolVersion, $capabilities, $registration);
        // Server #1477: a producer sends causes only while the Server advertises version 1.
        $this->activityFailureCauseBounds = ActivityFailureCauses::descriptor($registration['server_capabilities'] ?? null);
        if (array_key_exists('server_capabilities', $registration)) {
            $this->rememberClaimedTaskReadyAge($registration['server_capabilities']);
        }
        if ($this->workerProtocolVersion === Version::WORKER_PROTOCOL
            && ($registration['registered'] ?? null) === true
            && ($registration['worker_id'] ?? null) === $workerId
            && ($registration['namespace'] ?? null) === $this->namespace
            && ($registration['task_queue'] ?? null) === $taskQueue
            && is_array($registration['server_capabilities'] ?? null)
            && ($registration['server_capabilities'][ContinueAsNewTargetBuild::CAPABILITY] ?? null) === true
            && Version::supportsWorkerProtocol($registration['protocol_version'] ?? null, Version::CONTINUE_AS_NEW_TARGET_BUILD_PROTOCOL)) {
            $this->continueAsNewTargetWorkers[$workerId] = true;
        }
        // Low-level callers prove their leases the same way a Worker does.
        $this->setLeaseRegistrationToken($workerId, self::advertisedLeaseToken($registration, $workerId));
        // The token is kept only when the acknowledgement confirms the v2 Avro JSON registration.
        $this->avroJsonState->setToken($workerId,
            $avroJsonResponses ? AvroJsonPayloads::registrationToken($registration, $workerId) : null);
        // Provisional delivery is in effect only for an incarnation whose receipt acknowledged it.
        $deliveryToken = $offersActivityDelivery
            ? ActivityDelivery::confirmedToken($registration, $workerId, $this->namespace, $taskQueue) : null;
        if ($deliveryToken !== null) {
            $this->activityDeliveryTokens[$workerId] = $deliveryToken;
        }
        $this->avroJsonState->setArgumentToken($workerId, $avroJsonArguments && $deliveryToken !== null
            ? AvroJsonPayloads::argumentsRegistrationToken($registration, $workerId) : null);

        return $registration;
    }

    /**
     * Whether a registration lists `avro_json_activity_arguments_v2`: the
     * Client opted in, the worker has activities, payloads are unprotected,
     * and discovery advertises the v2 descriptor with version 2 together with
     * `activity_delivery_release_v1` under `worker_protocol.server_capabilities`.
     *
     * @param list<string> $activityTypes
     */
    private function avroJsonArgumentsRequested(array $activityTypes): bool
    {
        return $this->avroJson && $activityTypes !== [] && $this->payloadProtection === null
            && AvroJsonPayloads::discoveryArgumentsAdvertised($this->avroJsonDiscovery(true));
    }

    /**
     * The registration token of a worker whose current registration acknowledged
     * provisional activity delivery, or null when its polls are not provisional.
     */
    public function activityDeliveryRegistrationToken(string $workerId): ?string
    {
        return $this->activityDeliveryTokens[$workerId] ?? null;
    }

    /**
     * Admit a provisional activity delivery (`task.admission_required: true`)
     * before invoking its activity: this records `ActivityStarted` and starts
     * the attempt's clocks. Retrying an ambiguous admit with the same fence
     * returns the existing grant. The answer is validated against the fence;
     * a reservation that expired, was released or was cancelled is refused 409.
     *
     * @return array<string, mixed> the grant: `attempt_number`, `lease_expires_at` and `deadlines`
     */
    public function admitActivityTask(string $taskId, string $activityAttemptId, string $leaseOwner,
        ?string $registrationToken = null, ?RequestBudget $budget = null): array
    {
        return $this->settleActivityDelivery('admit', 'admitted', $taskId, $activityAttemptId, $leaseOwner,
            $registrationToken, $budget);
    }

    /**
     * Release a provisional activity delivery this worker has not admitted. The
     * task returns to its queue with its next attempt number and no failure or
     * retry recorded. A repeat with the same fence returns the earlier receipt.
     *
     * @return array<string, mixed>
     */
    public function releaseActivityTask(string $taskId, string $activityAttemptId, string $leaseOwner,
        ?string $registrationToken = null, ?RequestBudget $budget = null): array
    {
        return $this->settleActivityDelivery('release', 'released', $taskId, $activityAttemptId, $leaseOwner,
            $registrationToken, $budget);
    }

    /** @return array<string, mixed> */
    private function settleActivityDelivery(string $operation, string $outcome, string $taskId, string $activityAttemptId,
        string $leaseOwner, ?string $registrationToken, ?RequestBudget $budget): array
    {
        $registrationToken ??= $this->activityDeliveryTokens[$leaseOwner] ?? null;
        if ($taskId === '' || $activityAttemptId === '' || $leaseOwner === ''
            || !is_string($registrationToken) || preg_match('/\A[a-f0-9]{32}\z/', $registrationToken) !== 1) {
            throw new InvalidArgumentException('Settling a provisional activity delivery requires its fence and an acknowledged registration.');
        }
        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        $receipt = $client->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/'.$operation, [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
            'registration_token' => $registrationToken,
        ], $budget);
        if (!ActivityDelivery::answers($receipt, $outcome, $taskId, $activityAttemptId, $leaseOwner)) {
            throw new ServerException('The activity delivery '.$operation.' receipt is invalid.', 200,
                'invalid_activity_delivery_receipt', $receipt);
        }

        return $receipt;
    }

    /**
     * Whether a registration lists `avro_json_workflow_task_responses_v2`: the
     * Client opted in, the worker has workflows, payloads are unprotected, and
     * discovery advertises the v2 descriptor with version 2 under
     * `worker_protocol.server_capabilities`.
     *
     * @param list<string> $workflowTypes
     */
    private function avroJsonResponsesRequested(array $workflowTypes): bool
    {
        return $this->avroJson && $workflowTypes !== [] && $this->payloadProtection === null
            && AvroJsonPayloads::discoveryResponsesAdvertised($this->avroJsonDiscovery(true));
    }

    /**
     * The registration token, when the receipt advertises lease_registration_token.
     *
     * @param array<array-key, mixed> $registration
     */
    private static function advertisedLeaseToken(array $registration, string $workerId): ?string
    {
        $lease = is_array($registration['server_capabilities'] ?? null)
            ? ($registration['server_capabilities']['lease_registration_token'] ?? null) : null;
        $token = $registration['registration_token'] ?? null;

        return ($registration['registered'] ?? null) === true && ($registration['worker_id'] ?? null) === $workerId
            && is_array($lease) && ($lease['supported'] ?? null) === true
            && ($lease['field'] ?? null) === 'registration_token'
            && is_string($token) && preg_match('/^[a-f0-9]{32}$/D', $token) === 1 ? $token : null;
    }

    /** @param array<array-key, mixed> $ids */
    private static function assertSupportedPatchIds(array $ids): void
    {
        if (!array_is_list($ids)) {
            throw new InvalidArgumentException('Supported patch IDs must be a list.');
        }
        $seen = [];
        foreach ($ids as $id) {
            if (!is_string($id) || $id === '' || trim($id) !== $id || isset($seen[$id])) {
                throw new InvalidArgumentException('Supported patch IDs must be unique non-empty strings without surrounding whitespace.');
            }
            $seen[$id] = true;
        }
    }

    private static function supportsStagedWorkflowPatches(mixed $capabilities): bool
    {
        if (!is_array($capabilities)) {
            return false;
        }
        foreach (['workflow_task_turns', 'staged_workflow_patches'] as $name) {
            $descriptor = $capabilities[$name] ?? null;
            if (!is_array($descriptor) || ($descriptor['supported'] ?? null) !== true
                || ($descriptor['minimum_protocol_version'] ?? null) !== Version::TRACKED_WORKFLOW_TASK_PROTOCOL) {
                return false;
            }
        }

        return true;
    }

    private static function supportsSdkBehaviorFlagReader(mixed $capabilities): bool
    {
        $descriptor = is_array($capabilities) ? ($capabilities[SdkBehaviorFlags::CAPABILITY] ?? null) : null;

        return is_array($descriptor) && ($descriptor['supported'] ?? null) === true
            && ($descriptor['minimum_protocol_version'] ?? null) === Version::TRACKED_WORKFLOW_TASK_PROTOCOL;
    }

    public function stagedWorkflowPatchesNegotiated(string $workerId, string $taskQueue): bool
    {
        return ($this->stagedWorkflowWorkers[$workerId] ?? null) === $taskQueue;
    }

    /** Whether this worker's live registration acknowledged the SDK behaviour flag reader. */
    public function sdkBehaviorFlagReaderNegotiated(string $workerId, string $taskQueue): bool
    {
        return ($this->sdkBehaviorFlagReaders[$workerId] ?? null) === $taskQueue
            && $this->stagedWorkflowPatchesNegotiated($workerId, $taskQueue);
    }

    private function workflowTaskProtocol(string $leaseOwner): ?string
    {
        return isset($this->stagedWorkflowWorkers[$leaseOwner]) ? Version::TRACKED_WORKFLOW_TASK_PROTOCOL : null;
    }

    /** @internal The current registration advertised support for this worker. */
    public function supportsContinueAsNewTargetBuild(string $workerId): bool
    {
        return isset($this->continueAsNewTargetWorkers[$workerId]);
    }

    private function withContinueAsNewTargetProtocol(): self
    {
        $copy = clone $this;
        $copy->continueAsNewTargetProtocol = true;

        return $copy;
    }

    /** @return array<string, mixed> */
    public function createWorkerSession(string $workerId, WorkerSessionOptions $options): array
    {
        return $this->worker('POST', '/worker/sessions', [
            'worker_id' => $workerId,
            ...$options->toWire(),
        ]);
    }

    /** @return array<string, mixed> */
    public function renewWorkerSession(string $workerId, string $sessionId, int $leaseSeconds): array
    {
        if ($leaseSeconds < 1) {
            throw new InvalidArgumentException('Worker session leaseSeconds must be positive.');
        }

        return $this->worker('POST', '/worker/sessions/'.$this->segment($sessionId).'/heartbeat', [
            'worker_id' => $workerId,
            'lease_seconds' => $leaseSeconds,
        ]);
    }

    /** @return array<string, mixed> */
    public function closeWorkerSession(string $workerId, string $sessionId, string $reason = 'worker_shutdown'): array
    {
        return $this->worker('DELETE', '/worker/sessions/'.$this->segment($sessionId), [
            'worker_id' => $workerId,
            'reason' => $reason,
        ]);
    }

    /**
     * @param array<string, int> $taskSlots
     * @return array<string, mixed>
     */
    public function heartbeatWorker(string $workerId, array $taskSlots = [], ?RequestBudget $budget = null,
        ?int $processId = null): array
    {
        if ($budget !== null && !$this->boundedWorkerRequests) {
            throw new \LogicException('A worker authority budget requires bounded worker requests.');
        }
        return $this->request('POST', '/worker/heartbeat', true, $this->withoutNulls([
            'worker_id' => $workerId,
            'task_slots' => $taskSlots ?: null,
            'process_metrics' => [
                'process_id' => $processId ?? getmypid(),
                'process_uptime_seconds' => 0,
            ],
        ]), budget: $budget);
    }

    public function deregisterWorker(string $workerId): void
    {
        unset($this->continueAsNewTargetWorkers[$workerId]);
        $this->control('DELETE', '/workers/'.$this->segment($workerId));
        unset($this->stagedWorkflowWorkers[$workerId], $this->sdkBehaviorFlagReaders[$workerId],
            $this->activityDeliveryTokens[$workerId]);
        $this->avroJsonState->setToken($workerId, null);
        $this->avroJsonState->setArgumentToken($workerId, null);
        $this->taskDelivery->forget($workerId);
    }

    /** @return array{worker_id: string, outcome: string, recovered_workflow_task_count: int} */
    public function deregisterWorkerRegistration(string $workerId, ?string $registrationToken = null, ?RequestBudget $budget = null): array
    {
        if ($registrationToken !== null && preg_match('/^[a-f0-9]{32}$/D', $registrationToken) !== 1) {
            throw new InvalidArgumentException('A registration fence must be the token returned by worker registration.');
        }
        // A worker that proves its leases is released only through the fenced
        // route, which checks the token this client holds for it.
        $registrationToken ??= $this->leaseRegistrationTokens[$workerId] ?? null;
        unset($this->continueAsNewTargetWorkers[$workerId]);
        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        $path = '/worker/registrations/'.$this->segment($workerId);
        $response = $registrationToken === null
            ? $client->request('DELETE', $path, true, budget: $budget)
            : $client->request('POST', $path.'/deregister', true,
                ['registration_token' => $registrationToken], budget: $budget);
        if ($registrationToken !== null
            && (($response['worker_id'] ?? null) !== $workerId
                || ($response['registration_token'] ?? null) !== $registrationToken
                || ($response['outcome'] ?? null) !== 'deregistered'
                || !is_int($response['recovered_workflow_task_count'] ?? null)
                || $response['recovered_workflow_task_count'] < 0)) {
            throw new ServerException('The fenced deregistration receipt is invalid.', 200,
                'invalid_worker_deregistration_receipt', $response);
        }

        $this->taskDelivery->forget($workerId);
        unset($this->stagedWorkflowWorkers[$workerId], $this->sdkBehaviorFlagReaders[$workerId]);
        if (($this->leaseRegistrationTokens[$workerId] ?? null) === $registrationToken) {
            unset($this->leaseRegistrationTokens[$workerId]);
        }
        if ($registrationToken === null || $this->avroJsonState->token($workerId) === $registrationToken) {
            $this->avroJsonState->setToken($workerId, null);
        }
        if ($registrationToken === null || $this->avroJsonState->argumentToken($workerId) === $registrationToken) {
            $this->avroJsonState->setArgumentToken($workerId, null);
        }
        if ($registrationToken === null || ($this->activityDeliveryTokens[$workerId] ?? null) === $registrationToken) {
            unset($this->activityDeliveryTokens[$workerId]);
        }

        /** @var array{worker_id: string, outcome: string, recovered_workflow_task_count: int} $response */
        return $response;
    }

    /**
     * Return the complete workflow-task poll response, including typed refusal and protocol metadata.
     *
     * `$taskKinds` opts into the Server's multiplexed workflow-work poll. A worker
     * with update validators passes `['workflow', 'update_validation']`, so one
     * poll can lease either kind; the leased task names its kind in `task_kind`.
     *
     * @param list<string>|null $taskKinds
     * @return array<string, mixed>
     */
    public function pollWorkflowTaskResponse(
        string $workerId,
        string $taskQueue,
        int $timeoutSeconds = 5,
        ?string $pollRequestId = null,
        ?int $historyPageSize = null,
        ?array $taskKinds = null,
    ): array
    {
        if ($historyPageSize !== null && ($historyPageSize < 1 || $historyPageSize > 1000)) {
            throw new InvalidArgumentException('Workflow history page size must be between 1 and 1000.');
        }
        $kinds = self::untyped($taskKinds);
        if ($kinds !== null && (!is_array($kinds) || $kinds === [] || !array_is_list($kinds)
            || count(array_unique($kinds, SORT_REGULAR)) !== count($kinds)
            || array_filter($kinds, static fn (mixed $kind): bool => !is_string($kind) || $kind === '') !== [])) {
            throw new InvalidArgumentException('Workflow poll task kinds must be a non-empty list of unique task-kind names.');
        }

        $body = [
            'worker_id' => $workerId,
            'task_queue' => $taskQueue,
            'poll_request_id' => $pollRequestId ?? $this->requestId('php-workflow-poll'),
            'timeout_seconds' => max(0, min(60, $timeoutSeconds)),
        ];
        if ($historyPageSize !== null) {
            $body['history_page_size'] = $historyPageSize;
        }
        if ($taskKinds !== null) {
            $body['task_kinds'] = $taskKinds;
        }

        return $this->pollTaskResponse('/worker/workflow-tasks/poll', $body,
            $this->stagedWorkflowPatchesNegotiated($workerId, $taskQueue) ? Version::TRACKED_WORKFLOW_TASK_PROTOCOL : null);
    }

    /** @return array<string, mixed>|null */
    public function pollWorkflowTask(string $workerId, string $taskQueue, int $timeoutSeconds = 5): ?array
    {
        $response = $this->pollWorkflowTaskResponse($workerId, $taskQueue, $timeoutSeconds);

        return isset($response['task']) && is_array($response['task']) ? $response['task'] : null;
    }

    /** @return array<string, mixed> */
    public function workflowTaskHistory(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $nextPageToken,
        ?RequestBudget $budget = null,
    ): array {
        return $this->request('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/history', true, [
            'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt,
            'next_history_page_token' => $nextPageToken,
        ], budget: $budget);
    }

    /**
     * Read all three history streams of a claim acquired by a protocol 1.24 worker.
     * Supply the events before a sticky suffix, or an authoritative refresh cursor.
     *
     * @param array<string, mixed> $claim
     * @param list<array<string, mixed>> $cachedPrefix
     */
    public function trackedWorkflowTaskHistory(
        array $claim,
        array $cachedPrefix = [],
        ?string $refreshPageToken = null,
        ?RequestBudget $budget = null,
    ): TrackedWorkflowTaskHistory {
        $taskId = $claim['task_id'] ?? null;
        $owner = $claim['lease_owner'] ?? null;
        $attempt = $claim['workflow_task_attempt'] ?? null;
        if (!is_string($taskId) || $taskId === '' || !is_string($owner) || $owner === '' || !is_int($attempt) || $attempt < 1) {
            throw new InvalidArgumentException('A tracked history read requires the exact workflow claim.');
        }
        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        $path = '/worker/workflow-tasks/'.$this->segment($taskId).'/history';

        return TrackedWorkflowTaskHistory::read($claim, static fn (string $cursor): array => $client->request(
            'POST', $path, true, [
                'lease_owner' => $owner,
                'workflow_task_attempt' => $attempt,
                'next_history_page_token' => $cursor,
            ],
            budget: $budget,
            workerProtocolOverride: Version::TRACKED_WORKFLOW_TASK_PROTOCOL,
        ), $cachedPrefix, $refreshPageToken);
    }

    /**
     * @internal Candidate protocol 1.20 prepared-local operations. Callers must
     * validate the operation's receipt before executing or resuming application code.
     * @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    public function preparedLocalActivityOperation(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $operation,
        array $body = [],
        ?string $activityAttemptId = null,
        ?RequestBudget $budget = null,
    ): array {
        $this->refuseProtectedBoundary();
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion)) {
            throw new \LogicException('Prepared local activity operations require worker protocol 1.20.');
        }
        if ($budget !== null && !$this->boundedWorkerRequests) {
            throw new \LogicException('A prepared activity authority budget requires bounded worker requests.');
        }
        $admission = in_array($operation, ['checkpoint', 'checkpoint-group', 'prepare', 'recover'], true);
        $existing = in_array($operation, ['control', 'heartbeat', 'outcome', 'acknowledge-cancellation'], true);
        if ((!$admission && !$existing) || trim($taskId) === '' || trim($leaseOwner) === '' || $attempt < 1
            || ($admission && $activityAttemptId !== null)
            || ($existing && ($activityAttemptId === null || trim($activityAttemptId) === ''))
            || array_key_exists('lease_owner', $body) || array_key_exists('workflow_task_attempt', $body)) {
            throw new InvalidArgumentException('Invalid prepared local operation or claim authority.');
        }
        if (in_array($operation, ['checkpoint', 'checkpoint-group'], true)
            && is_array($body['commands'] ?? null) && self::carriesWorkflowStream($body['commands'])
            && !$this->supportsWorkflowStreamDirectives()) {
            throw new WorkflowClaimDeferred(self::WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE);
        }
        $path = '/worker/workflow-tasks/'.$this->segment($taskId).'/local-activities/'
            .($activityAttemptId === null ? '' : $this->segment($activityAttemptId).'/').$operation;

        return $this->request('POST', $path, true, [
            'lease_owner' => $leaseOwner, 'workflow_task_attempt' => $attempt, ...$body,
        ], budget: $budget);
    }

    /**
     * @internal Unfrozen scope admission transport. This does not negotiate scope
     * execution or validate the canonical receipt. Preparation and delivery need
     * an explicit shared budget and cannot supply new deadline authority.
     * The workflow replay layer must
     * verify committed prefix/scope history before entering application code.
     * @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    public function cancellationScopeOperation(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $operation,
        array $body = [],
        ?RequestBudget $budget = null,
    ): array {
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion)) {
            throw new \LogicException('Cancellation scope admission requires worker protocol 1.20.');
        }
        if ($budget !== null && !$this->boundedWorkerRequests) {
            throw new \LogicException('A cancellation scope authority budget requires bounded worker requests.');
        }
        if (!in_array($operation, ['open', 'checkpoint', 'prepare', 'deliver'], true) || trim($taskId) === '' || trim($leaseOwner) === ''
            || $attempt < 1 || array_key_exists('lease_owner', $body) || array_key_exists('workflow_task_attempt', $body)) {
            throw new InvalidArgumentException('Invalid cancellation scope operation or original claim authority.');
        }
        if (in_array($operation, ['prepare', 'deliver'], true)) {
            if (array_diff(array_keys($body), ['scope_id', 'request_id', 'sequence', 'call_kind',
                'sequence_span', 'operation_sequence', 'operation_sequence_span']) !== []) {
                throw new InvalidArgumentException('Scope delivery accepts only its original authored boundary.');
            }
            foreach (['scope_id', 'request_id'] as $field) {
                $identity = $body[$field] ?? null;
                if (!is_string($identity) || trim($identity) === '' || strlen($identity) > 255
                    || preg_match('//u', $identity) !== 1 || ($field === 'scope_id' && $identity === 'root')) {
                    throw new InvalidArgumentException('Scope delivery requires its original scope and request identities.');
                }
            }
            CancellationDelivery::fromPayload([...$body, 'workflow_command_id' => $body['request_id']]);
            if (!$this->boundedWorkerRequests || $budget === null) {
                throw new \LogicException('Scope preparation and delivery require an explicit shared bounded authority budget.');
            }
        }

        return $this->request('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/cancellation-scopes/'.$operation, true, [
            'lease_owner' => $leaseOwner, 'workflow_task_attempt' => $attempt, ...$body,
        ], budget: $budget);
    }

    /**
     * @internal Unfrozen canonical opening admission. This does not enable scope
     * execution. Return an identity only after all original-claim history pages
     * prove the authored opening. A transport reconciliation reuses the same
     * boundary, claim and monotonic budget, without releasing or renewing it.
     */
    public function openCancellationScopeOnClaim(
        string $taskId,
        string $runId,
        string $leaseOwner,
        int $attempt,
        int $sequence,
        string $parentScopeId = 'root',
        bool $shieldParent = false,
        ?RequestBudget $budget = null,
    ): CancellationScopeOpenReceipt {
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion) || !$this->boundedWorkerRequests) {
            throw new \LogicException('Canonical scope opening requires protocol 1.20 and bounded worker requests.');
        }
        foreach ([$taskId, $runId, $leaseOwner, $parentScopeId] as $identity) {
            if (trim($identity) === '' || strlen($identity) > 255 || preg_match('//u', $identity) !== 1) {
                throw new InvalidArgumentException('Scope opening needs bounded original claim, run and parent identities.');
            }
        }
        if ($attempt < 1 || $sequence < 1) {
            throw new InvalidArgumentException('Scope opening needs positive original attempt and authored sequence.');
        }
        $expected = ['task_id' => $taskId, 'workflow_run_id' => $runId, 'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt, 'sequence' => $sequence, 'parent_scope_id' => $parentScopeId,
            'shield_parent' => $shieldParent, 'namespace' => $this->namespace];
        $body = ['sequence' => $sequence, 'parent_scope_id' => $parentScopeId, 'shield_parent' => $shieldParent];
        $budget ??= new RequestBudget(5);
        try {
            try {
                $receipt = $this->cancellationScopeOperation($taskId, $leaseOwner, $attempt, 'open', $body, $budget);
            } catch (ServerException $error) {
                if (!$error->isTransientConnectionFailure() && !$error->isTransientUpstreamFailure()) {
                    throw $error;
                }
                $budget->remainingSeconds();
                $receipt = $this->cancellationScopeOperation($taskId, $leaseOwner, $attempt, 'open', $body, $budget);
            }
            $token = CancellationScopeOpenReceipt::assertAcknowledgement($receipt, $expected);
            $history = $this->cancellationScopeClaimHistory($taskId, $leaseOwner, $attempt, $token, $budget);
            $scope = CancellationScopeOpenReceipt::fromCanonicalHistory($receipt, $history, $expected);
            $budget->remainingSeconds();

            return $scope;
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (\Throwable $error) {
            throw new WorkflowClaimAborted(ScopeRefusal::message('Scope opening authority could not be proved on the original claim.', $error, $budget), previous: $error);
        }
    }

    /**
     * @internal Verify a scope boundary and its frozen operations and subtree on its original claim.
     * No Worker capability or cleanup authority is granted. Delivery requires a
     * previously proved preparation. Reconciliation and every history page
     * share the caller's original monotonic budget without renewing it.
     * Execution coordination enforces any acknowledged narrower ceiling before
     * reading history. The default also supports read-only historical proof.
     */
    public function cancellationScopeBoundaryOnClaim(
        string $taskId,
        string $runId,
        string $workflowId,
        string $leaseOwner,
        int $attempt,
        string $scopeId,
        CancellationDelivery $boundary,
        string $phase,
        RequestBudget $budget,
        ?CancellationScopeDeliveryReceipt $preparation = null,
        bool $enforceAuthorityDeadline = false,
    ): CancellationScopeDeliveryReceipt {
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion) || !$this->boundedWorkerRequests) {
            throw new \LogicException('Canonical scope boundaries require protocol 1.20 and bounded worker requests.');
        }
        foreach ([$taskId, $runId, $workflowId, $leaseOwner, $scopeId, $boundary->requestId] as $identity) {
            if (trim($identity) === '' || strlen($identity) > 255 || preg_match('//u', $identity) !== 1) {
                throw new InvalidArgumentException('Scope boundaries require bounded original claim and cancellation identities.');
            }
        }
        $delivering = $phase === 'deliver';
        if (!in_array($phase, ['prepare', 'deliver'], true) || $attempt < 1 || $scopeId === 'root'
            || !in_array($boundary->callKind, ['activity', 'local_activity', 'timer', 'condition', 'child', 'parallel', 'selection_handle'], true)
            || ($delivering && $preparation === null) || (!$delivering && $preparation !== null)) {
            throw new InvalidArgumentException('Scope delivery requires its verified original preparation and claim.');
        }
        if ($preparation !== null && ($preparation->context->workflowRunId !== $runId
            || $preparation->context->workflowInstanceId !== $workflowId || $preparation->context->scopeId !== $scopeId
            || $preparation->boundary != $boundary)) {
            throw new InvalidArgumentException('Scope delivery cannot borrow another verified preparation.');
        }
        $body = ['scope_id' => $scopeId, 'request_id' => $boundary->requestId, 'sequence' => $boundary->sequence,
            'call_kind' => $boundary->callKind, 'sequence_span' => $boundary->sequenceSpan,
            'operation_sequence' => $boundary->operationSequence, 'operation_sequence_span' => $boundary->operationSequenceSpan];
        $expected = ['task_id' => $taskId, 'workflow_run_id' => $runId, 'workflow_instance_id' => $workflowId,
            'lease_owner' => $leaseOwner, 'workflow_task_attempt' => $attempt, 'namespace' => $this->namespace, ...$body];
        try {
            do {
                $budget->remainingSeconds();
                try {
                    $receipt = $this->cancellationScopeOperation($taskId, $leaseOwner, $attempt, $phase, $body, $budget);
                } catch (ServerException $error) {
                    if (!$error->isTransientConnectionFailure() && !$error->isTransientUpstreamFailure()) {
                        throw $error;
                    }
                    $budget->remainingSeconds();
                    $receipt = $this->cancellationScopeOperation($taskId, $leaseOwner, $attempt, $phase, $body, $budget);
                }
                $pending = $delivering && ($receipt['reason'] ?? null) === 'cancellation_scope_activity_stop_not_acknowledged';
                if ($pending) {
                    if (array_key_exists('history_event_id', $receipt)) {
                        throw new WorkflowClaimAborted('Pending scope stop cannot claim a committed delivery.');
                    }
                    // Prove only the retained preparation until the callback stops.
                    // This internal frame grants no delivery or cleanup authority.
                    $receipt['reason'] = null;
                    $receipt['history_event_id'] = $preparation->preparationHistoryEventId;
                }
                $committed = $delivering && !$pending;
                $token = CancellationScopeDeliveryReceipt::assertAcknowledgement($receipt, $expected, $committed);
                if ($enforceAuthorityDeadline) {
                    $budget->restrictWallAuthorityDeadline(new \DateTimeImmutable($receipt['authority_deadline_at']));
                    $budget->remainingSeconds();
                }
                $history = $this->cancellationScopeClaimHistory($taskId, $leaseOwner, $attempt, $token, $budget);
                $proved = CancellationScopeDeliveryReceipt::fromCanonicalHistory($receipt, $history, $expected, $committed);
                if ($preparation !== null) {
                    $proved->assertOriginalPreparation($preparation);
                }
                $budget->remainingSeconds();

                if (!$pending) {
                    return $proved;
                }
                // Remote callbacks are supervised by separate processes. Keep the
                // original claim and budget while their stop receipt is committed.
                usleep(100000);
            } while (true);
        } catch (WorkflowClaimAborted $error) {
            throw $error;
        } catch (\Throwable $error) {
            if ($delivering && $error instanceof ServerException && CancellationScopeChildCompletionPending::matches($error)) {
                throw new CancellationScopeChildCompletionPending($error);
            }
            // Native 3.58 and 3.59 deliver a scope's cancellation only at a single step (sdk-php#779).
            throw new WorkflowClaimAborted(match (true) {
                $error instanceof ServerException && $error->reason === 'cancellation_scope_delivery_unavailable' =>
                    'cancellation_scope_execution_not_supported: this Server cannot deliver a scope\'s cancellation at this call. Upgrade the Server.',
                default => ScopeRefusal::message('Scope boundary authority could not be proved on the original claim.', $error, $budget),
            }, previous: $error);
        }
    }

    /** @return list<mixed> */
    private function cancellationScopeClaimHistory(string $taskId, string $leaseOwner, int $attempt, string $token, RequestBudget $budget): array
    {
        $seen = [];
        $history = [];
        do {
            if (isset($seen[$token])) {
                throw new WorkflowClaimAborted('Scope history repeated its opaque cursor.');
            }
            $seen[$token] = true;
            $page = $this->request('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/history', true, [
                'lease_owner' => $leaseOwner, 'workflow_task_attempt' => $attempt, 'next_history_page_token' => $token,
            ], budget: $budget);
            if (($page['task_id'] ?? null) !== $taskId || ($page['workflow_task_attempt'] ?? null) !== $attempt
                || !is_array($page['history_events'] ?? null) || !array_is_list($page['history_events'])
                || !array_key_exists('next_history_page_token', $page)
                || ($page['next_history_page_token'] !== null && (!is_string($page['next_history_page_token'])
                    || trim($page['next_history_page_token']) === ''))) {
                throw new WorkflowClaimAborted('Scope history lacks its original claim or complete page shape.');
            }
            array_push($history, ...$page['history_events']);
            $token = $page['next_history_page_token'];
        } while ($token !== null);

        return $history;
    }

    /**
     * Commit delivery on the current claim without releasing or renewing its lease.
     * Reload canonical history before throwing cancellation into workflow code,
     * including when the delivery acknowledgment is lost or malformed.
     *
     * @return array<string, mixed>
     */
    public function deliverWorkflowCancellation(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        CancellationDelivery $delivery,
    ): array {
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion)) {
            throw new \LogicException('Cooperative cancellation delivery requires worker protocol 1.20.');
        }
        if (trim($taskId) === '' || trim($leaseOwner) === '' || $attempt < 1) {
            throw new InvalidArgumentException('Cancellation delivery requires a task ID, lease owner and positive attempt.');
        }
        $body = [
            'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt,
            'request_id' => $delivery->requestId,
            'sequence' => $delivery->sequence,
            'call_kind' => $delivery->callKind,
            'sequence_span' => $delivery->sequenceSpan,
        ];
        if ($delivery->operationSequence !== null) {
            $body['operation_sequence'] = $delivery->operationSequence;
            $body['operation_sequence_span'] = $delivery->operationSequenceSpan;
        }
        $response = $this->worker('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/deliver-cancellation', $body);
        try {
            if (($response['delivered'] ?? null) === false
                && match ($response['reason'] ?? null) {
                    'cancellation_waiting_for_child' => in_array($delivery->callKind, ['child', 'parallel', 'selection_handle'], true),
                    'cancellation_waiting_for_activity' => in_array($delivery->callKind, ['activity', 'local_activity', 'parallel', 'selection_handle'], true),
                    'cancellation_waiting_for_service_operation' => $delivery->callKind === 'service_operation',
                    default => false,
                }
                && ($response['claim_released'] ?? null) === true
                && ($response['task_id'] ?? null) === $taskId
                && ($response['request_id'] ?? null) === null
                && ($response['sequence'] ?? null) === null
                && ($response['call_kind'] ?? null) === null
                && ($response['sequence_span'] ?? null) === null
                && ($response['operation_sequence'] ?? null) === null
                && ($response['operation_sequence_span'] ?? null) === null) {
                return $response;
            }
            if (($response['delivered'] ?? null) !== true || ($response['task_id'] ?? null) !== $taskId) {
                throw new InvalidArgumentException('Delivery acknowledgment does not match the workflow task.');
            }
            $recorded = CancellationDelivery::fromPayload([
                'workflow_command_id' => $response['request_id'] ?? null,
                'sequence' => $response['sequence'] ?? null,
                'call_kind' => $response['call_kind'] ?? null,
                'sequence_span' => $response['sequence_span'] ?? null,
                'operation_sequence' => $response['operation_sequence'] ?? null,
                'operation_sequence_span' => $response['operation_sequence_span'] ?? null,
            ]);
            if ($recorded != $delivery) {
                throw new InvalidArgumentException('Delivery acknowledgment changes the committed authored call.');
            }
        } catch (InvalidArgumentException $error) {
            throw new ServerException(
                'Invalid cooperative cancellation delivery acknowledgment.', 200,
                'invalid_cooperative_cancellation_delivery', previous: $error,
            );
        }

        return $response;
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @param list<array{stream_name: string, through_position: int}> $messageStreamCursors
     * @param list<array{stream_name: string, after_position: int}> $messageStreamWaits
     * @param array{
     *     worker_id: string,
     *     workflow_id: string,
     *     run_id: string,
     *     build_id: string,
     *     ttl_seconds: int,
     *     metrics: array{hit: int, miss: int, eviction: int, forced_cold_replay: int},
     *     history_last_sequence?: int
     * }|null $stickyCache
     * @param array{worker_id: string, task_queue: string, poll_request_id: string, timeout_seconds: int}|null $activityPoll
     * @param array{worker_id: string, task_queue: string, poll_request_id: string, timeout_seconds: int, history_page_size: int, task_kinds: list<string>}|null $workflowPoll
     * @param array<string, int|string>|null $selectionChildAwait
     * @param array{version: int}|null $continuationTail Server #1181: ask for the history after the
     *     sticky_cache boundary, read after this completion's writes. Requires history_last_sequence.
     * @param string|null $conditionWaitResolutionClockWaitId The physical condition wait the task that first
     *     ran past it confirms satisfied (worker capability condition_wait_resolution_clock, .github#525).
     *     With no commands it is sent as a bare confirmation.
     * @return array<string, mixed>
     */
    public function completeWorkflowTask(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        array $commands,
        array $messageStreamCursors = [],
        array $messageStreamWaits = [],
        ?array $stickyCache = null,
        ?array $activityPoll = null,
        ?array $workflowPoll = null,
        ?array $selectionChildAwait = null,
        ?array $continuationTail = null,
        ?string $conditionWaitResolutionClockWaitId = null,
    ): array {
        if (($messageStreamCursors !== [] || $messageStreamWaits !== []) && !Version::supportsMessageStreams()) {
            throw new InvalidArgumentException('Message stream completion metadata requires worker protocol 1.15 or newer.');
        }

        if ($commands === [] && $conditionWaitResolutionClockWaitId !== null) {
            // A task that satisfies a marked wait without new commands still confirms
            // it (server#1424 rule 1). Until a Server accepts the bare confirmation it
            // refuses it before recording anything, and the task reports waiting for
            // history as before (rule 10).
            try {
                return $this->worker('POST', '/worker/workflow-tasks/'.$this->segment($taskId).self::TASK_COMPLETION_SUFFIX, array_filter([
                    'lease_owner' => $leaseOwner,
                    'workflow_task_attempt' => $attempt,
                    'commands' => [],
                    'message_stream_cursors' => $messageStreamCursors,
                    'message_stream_waits' => $messageStreamWaits,
                    'sticky_cache' => $stickyCache,
                    'selection_handle' => $selectionChildAwait,
                    'condition_wait_resolution_clock_wait_id' => $conditionWaitResolutionClockWaitId,
                ], static fn (mixed $value, string $key): bool => $key === 'commands' || ($value !== [] && $value !== null),
                    ARRAY_FILTER_USE_BOTH), protocolOverride: $this->workflowTaskProtocol($leaseOwner));
            } catch (ServerException $refused) {
                if (!self::refusesBareConfirmation($refused)) {
                    throw $refused;
                }
            }
        }
        if ($commands === []) {
            return $this->failWorkflowTask(
                $taskId,
                $leaseOwner,
                $attempt,
                self::WORKFLOW_TASK_WAITING_FOR_HISTORY_MESSAGE,
                self::WORKFLOW_TASK_WAITING_FOR_HISTORY_TYPE,
                selectionChildAwait: $selectionChildAwait,
            );
        }

        if (self::carriesWorkflowStream($commands) && !$this->supportsWorkflowStreamDirectives()) {
            return $this->failWorkflowTask(
                $taskId,
                $leaseOwner,
                $attempt,
                self::WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE,
                'RuntimeCapabilityUnsupported',
            );
        }

        $client = $this;
        $supportsTarget = $this->supportsContinueAsNewTargetBuild($leaseOwner);
        foreach ($commands as $command) {
            $isContinuation = ($command['type'] ?? null) === 'continue_as_new';
            if (array_key_exists('target_build', $command)) {
                $target = $command['target_build'];
                if (!$isContinuation || !is_string($target) || ContinueAsNewTargetBuild::tryFrom($target) === null) {
                    throw new InvalidArgumentException('invalid_target_build: use the exact inherited or promoted target on a continue-as-new command.');
                }
                if (!$supportsTarget) {
                    throw new WorkflowClaimDeferred('unsupported_target_build: the Server did not advertise continue-as-new build selection for this worker session.');
                }
            }
            if ($isContinuation && $supportsTarget && $client === $this) {
                $client = $this->withContinueAsNewTargetProtocol();
            }
        }

        if ($this->executionTelemetry !== null && $this->observabilityContextSupported) {
            foreach ($commands as &$command) {
                if (in_array($command['type'] ?? null, ['start_child_workflow', 'continue_as_new'], true)) {
                    $command = $this->withObservabilityContext($command);
                }
            }
            unset($command);
        }

        // A lease carried by this completion is replayed only through the legacy poll identity.
        $this->taskDelivery->carried('/worker/activity-tasks/poll', $activityPoll);
        $this->taskDelivery->carried('/worker/workflow-tasks/poll', $workflowPoll);

        return $client->worker('POST', '/worker/workflow-tasks/'.$this->segment($taskId).self::TASK_COMPLETION_SUFFIX, array_filter([
            'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt,
            'commands' => $commands,
            'message_stream_cursors' => $messageStreamCursors,
            'message_stream_waits' => $messageStreamWaits,
            'sticky_cache' => $stickyCache,
            'activity_poll' => $activityPoll,
            'workflow_poll' => $workflowPoll,
            'selection_handle' => $selectionChildAwait,
            'continuation_tail' => $continuationTail,
            'condition_wait_resolution_clock_wait_id' => $conditionWaitResolutionClockWaitId,
        ], static fn (mixed $value): bool => $value !== [] && $value !== null),
            protocolOverride: $this->workflowTaskProtocol($leaseOwner));
    }

    /**
     * sdk-php#727: Native before 3.62.0 records a `record_side_effect` carrying a
     * `workflow_stream` directive and drops the directive (server#1870), so emitted
     * stream items, closes and errors would be lost without an error. Only a Server
     * whose cluster info advertises `workflow_stream_directives` is sent one.
     */
    public const WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE = 'workflow_stream_directives_unavailable: the Server '
        .'does not apply workflow stream directives; upgrade it to a release that advertises '
        .'workflow_stream_directives (Native 3.62.0 or later)';

    /** @param array<array-key, mixed> $commands */
    private static function carriesWorkflowStream(array $commands): bool
    {
        foreach ($commands as $command) {
            if (is_array($command) && array_key_exists('workflow_stream', $command)) {
                return true;
            }
        }

        return false;
    }

    private function supportsWorkflowStreamDirectives(): bool
    {
        if (!$this->workflowStreamDirectivesSupported) {
            $this->workerClusterInfo();
        }

        return $this->workflowStreamDirectivesSupported;
    }

    /** Native before bare confirmations refuses empty completion commands as a validation failure. */
    private static function refusesBareConfirmation(ServerException $refused): bool
    {
        $errors = $refused->details['errors'] ?? null;

        return $refused->status === 422 && $refused->reason === 'validation_failed'
            && is_array($errors) && array_key_exists('commands', $errors);
    }

    /**
     * @param array<string, int|string>|null $selectionChildAwait
     * @return array<string, mixed>
     */
    public function failWorkflowTask(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $message,
        string $failureType = 'PhpWorkflowTaskFailure',
        ?string $reason = null,
        ?int $sequence = null,
        ?string $stackTrace = null,
        ?array $selectionChildAwait = null,
        ?string $codecError = null,
    ): array {
        $client = $this;
        if ($reason === PromotedBuildUnavailable::REASON) {
            if (!$this->supportsContinueAsNewTargetBuild($leaseOwner)) {
                throw new WorkflowClaimDeferred('unsupported_target_build: the Server did not advertise continue-as-new build selection for this worker session.');
            }
            $client = $this->withContinueAsNewTargetProtocol();
        }

        return $client->worker('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/fail', [
            'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt,
            'failure' => array_filter([
                'message' => $message,
                'type' => $failureType,
                'reason' => $reason,
                'sequence' => $sequence,
                'stack_trace' => $stackTrace,
                'selection_handle' => $selectionChildAwait,
                'codec_error' => HistoryPayloadTypeMismatch::normalizeCodecError($codecError),
            ], static fn (mixed $value): bool => $value !== null),
        ], protocolOverride: $this->workflowTaskProtocol($leaseOwner));
    }

    /**
     * Release a claim that cannot replay a patch already recorded in its history.
     * Supply the token returned by the registration that acquired the claim.
     * @return array<string, mixed>
     */
    public function releaseUnsupportedWorkflowPatch(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $registrationToken,
        string $changeId,
        int $recordedVersion,
    ): array {
        return $this->releaseUnsupportedStagedPatch('workflow', $taskId, $leaseOwner, $attempt, $registrationToken,
            $changeId, $recordedVersion);
    }

    /**
     * Release a workflow claim whose effective SDK behaviour flags include one
     * this worker does not know, before any workflow code runs. The task stays
     * pending with its retry budget, for a worker that knows the flag.
     * Supply the token returned by the registration that acquired the claim.
     *
     * @return array<string, mixed>
     */
    public function releaseUnsupportedSdkBehaviorFlag(
        string $taskId,
        string $runId,
        string $leaseOwner,
        int $attempt,
        string $registrationToken,
        string $flagId,
        int $turnSequence,
        ?RequestBudget $budget = null,
    ): array {
        if (!isset($this->sdkBehaviorFlagReaders[$leaseOwner]) || $this->workflowTaskProtocol($leaseOwner) === null) {
            throw new InvalidArgumentException('This worker has no SDK behaviour flag reader registration.');
        }
        if ($taskId === '' || $runId === '' || $attempt < 1 || $turnSequence < 1 || $flagId === ''
            || trim($flagId) !== $flagId || preg_match('/\A[a-f0-9]{32}\z/', $registrationToken) !== 1) {
            throw new InvalidArgumentException('Releasing an SDK behaviour flag requires the exact claim, turn and registration.');
        }

        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        $receipt = $client->worker('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/fail', [
            'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt,
            'registration_token' => $registrationToken,
            'sdk_behavior_flag_incompatibility' => ['flag_id' => $flagId, 'turn_sequence' => $turnSequence],
        ], $budget, protocolOverride: Version::TRACKED_WORKFLOW_TASK_PROTOCOL);
        if (($receipt['task_id'] ?? null) !== $taskId || ($receipt['run_id'] ?? null) !== $runId
            || ($receipt['workflow_task_attempt'] ?? null) !== $attempt
            || ($receipt['outcome'] ?? null) !== 'released' || ($receipt['recorded'] ?? null) !== true
            || ($receipt['reason'] ?? null) !== UnsupportedSdkBehaviorFlag::REASON) {
            throw new ServerException('The SDK behaviour flag release receipt is invalid.', 200,
                'invalid_sdk_behavior_flag_release_receipt', $receipt);
        }

        return $receipt;
    }

    /** @internal Release a workflow, query, or update-validation claim without settling the work.
     * @return array<string, mixed>
     */
    public function releaseUnsupportedStagedPatch(
        string $taskKind,
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $registrationToken,
        string $changeId,
        int $recordedVersion,
        ?RequestBudget $budget = null,
    ): array {
        if ($this->workflowTaskProtocol($leaseOwner) === null) {
            throw new InvalidArgumentException('This worker has no staged workflow patch registration.');
        }
        [$route, $idKey, $attemptKey, $operation] = match ($taskKind) {
            'workflow' => ['workflow-tasks', 'task_id', 'workflow_task_attempt', 'fail'],
            'query' => ['query-tasks', 'query_task_id', 'query_task_attempt', 'fail'],
            'update_validation' => ['update-validation-tasks', 'update_validation_task_id', 'update_validation_attempt', 'reject'],
            default => throw new InvalidArgumentException('This task kind does not replay staged workflow patches.'),
        };
        self::assertSupportedPatchIds([$changeId]);
        if ($taskId === '' || $attempt < 1 || !in_array($recordedVersion, [-1, 1], true)
            || preg_match('/\A[a-f0-9]{32}\z/', $registrationToken) !== 1) {
            throw new InvalidArgumentException('Releasing a staged workflow patch requires the exact claim and registration.');
        }

        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        $receipt = $client->worker('POST', '/worker/'.$route.'/'.$this->segment($taskId).'/'.$operation, [
            'lease_owner' => $leaseOwner,
            $attemptKey => $attempt,
            'registration_token' => $registrationToken,
            'failure' => [
                'reason' => 'unsupported_workflow_patch',
                'type' => 'worker_incompatibility',
                'message' => 'Worker lacks support for this patch.',
                'change_id' => $changeId,
                'recorded_version' => $recordedVersion,
            ],
        ], $budget, protocolOverride: Version::TRACKED_WORKFLOW_TASK_PROTOCOL);
        if (($receipt[$idKey] ?? null) !== $taskId || ($receipt[$attemptKey] ?? null) !== $attempt
            || ($receipt['outcome'] ?? null) !== 'released' || ($receipt['recorded'] ?? null) !== true
            || ($receipt['reason'] ?? null) !== 'unsupported_workflow_patch') {
            throw new ServerException('The staged workflow patch release receipt is invalid.', 200,
                'invalid_staged_workflow_patch_release_receipt');
        }

        return $receipt;
    }

    /** @return array<string, mixed> */
    public function heartbeatWorkflowTask(string $taskId, string $leaseOwner, int $attempt, ?RequestBudget $budget = null): array
    {
        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();

        return $client->worker('POST', '/worker/workflow-tasks/'.$this->segment($taskId).'/heartbeat', [
            'lease_owner' => $leaseOwner,
            'workflow_task_attempt' => $attempt,
        ], $budget);
    }

    /**
     * Return the complete activity-task poll response, including typed refusal and protocol metadata.
     *
     * @return array<string, mixed>
     */
    public function pollActivityTaskResponse(string $workerId, string $taskQueue, int $timeoutSeconds = 5, ?string $pollRequestId = null): array
    {
        return $this->pollTaskResponse('/worker/activity-tasks/poll', [
            'worker_id' => $workerId,
            'task_queue' => $taskQueue,
            'poll_request_id' => $pollRequestId ?? $this->requestId('php-activity-poll'),
            'timeout_seconds' => max(0, min(60, $timeoutSeconds)),
        ]);
    }

    /** @return array<string, mixed>|null */
    public function pollActivityTask(string $workerId, string $taskQueue, int $timeoutSeconds = 5): ?array
    {
        $response = $this->pollActivityTaskResponse($workerId, $taskQueue, $timeoutSeconds);

        return isset($response['task']) && is_array($response['task']) ? $response['task'] : null;
    }

    /**
     * @param array{worker_id: string, task_queue: string, poll_request_id: string, timeout_seconds: int, history_page_size: int, task_kinds: list<string>}|null $workflowPoll
     * @param array{codec: string, blob: string}|null $preparedPayload The Worker passes its original sealed completion.
     * @return array<string, mixed>
     */
    public function completeActivityTask(
        string $taskId,
        string $activityAttemptId,
        string $leaseOwner,
        mixed $result,
        ?array $workflowPoll = null,
        ?array $preparedPayload = null,
    ): array {
        if ($preparedPayload !== null) {
            $this->assertProtectedOutbound($preparedPayload);
        }
        $body = [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
            'result' => $preparedPayload ?? $this->encodePayload($result, 'activity_result'),
        ];
        if ($workflowPoll !== null) {
            $body['workflow_poll'] = $workflowPoll;
            $this->taskDelivery->carried('/worker/workflow-tasks/poll', $workflowPoll);
        }

        return $this->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).self::TASK_COMPLETION_SUFFIX, $body,
            protocolOverride: $workflowPoll === null ? null : $this->workflowTaskProtocol($leaseOwner));
    }

    /**
     * Server #1078: the run's history for computing an activity's continuation.
     *
     * @return array<string, mixed>
     */
    public function activityContinuationHistory(string $taskId, string $activityAttemptId, string $leaseOwner): array
    {
        return $this->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/continuation/history', [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
        ]);
    }

    /**
     * Server #1078: complete an activity and propose the run's next workflow task commands.
     * A version 2 continuation (Server #1181) also names the sticky cache it was speculated
     * from and may carry an activity poll for the activity its commands schedule.
     *
     * @param array{worker_id: string, task_queue: string, poll_request_id: string, timeout_seconds: int, history_page_size: int, task_kinds: list<string>} $workflowPoll
     * @param array{version: int, history_through_sequence: int, history_last_event_id: string, commands: list<array<string, mixed>>, sticky_cache?: array<string, mixed>} $continuation
     * @param array{worker_id: string, task_queue: string, poll_request_id: string, timeout_seconds: int}|null $activityPoll
     * @return array<string, mixed>
     */
    public function completeActivityTaskWithContinuation(
        string $taskId,
        string $activityAttemptId,
        string $leaseOwner,
        mixed $result,
        array $workflowPoll,
        array $continuation,
        ?array $activityPoll = null,
    ): array {
        $this->refuseProtectedBoundary();
        foreach ($continuation['commands'] as $command) {
            if (array_key_exists('target_build', $command)) {
                throw new InvalidArgumentException('unsupported_target_build: submit a targeted continue-as-new through workflow-task completion.');
            }
        }

        $this->taskDelivery->carried('/worker/workflow-tasks/poll', $workflowPoll);
        $this->taskDelivery->carried('/worker/activity-tasks/poll', $activityPoll);

        $body = [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
            'result' => $this->encodePayload($result, 'activity_result'),
            'workflow_poll' => $workflowPoll,
        ];
        if ($activityPoll !== null) {
            $body['activity_poll'] = $activityPoll;
        }
        $body['continuation'] = $continuation;

        return $this->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/continuation/complete', $body);
    }

    /**
     * Report a remote activity failure.
     *
     * `$causes` are portable causes, immediate cause first. They are sent as
     * `failure.causes` only when the last worker registration on this client
     * advertised `activity_failure_cause_chain` version 1, bounded to its
     * longest representable prefix (see {@see \DurableWorkflow\Exception\FailureCause}).
     * When the Server refuses the list with 409
     * `activity_failure_causes_reader_unavailable` or 422
     * `invalid_activity_failure_causes`, nothing was recorded and the same
     * failure is sent once more without it. The type, flag and retry policy
     * decide retry in every case.
     *
     * @param array<string, mixed>|null $diagnostics
     * @param list<ActivityFailureCause> $causes
     * @return array<string, mixed>
     */
    public function failActivityTask(
        string $taskId,
        string $activityAttemptId,
        string $leaseOwner,
        string $message,
        string $failureType = 'PhpActivityFailure',
        bool $nonRetryable = false,
        mixed $details = null,
        ?string $stackTrace = null,
        ?array $diagnostics = null,
        ?RequestBudget $budget = null,
        ?string $failureClass = null,
        array $causes = [],
    ): array {
        if ($details !== null) {
            $this->refuseProtectedBoundary();
        }
        $path = self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/fail';
        $report = fn (?array $list): array => $this->worker('POST', $path, [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
            'failure' => $this->withoutNulls([
                'message' => $message,
                'type' => $failureType,
                'class' => $failureClass,
                'non_retryable' => $nonRetryable,
                'details' => $details !== null ? $this->codec->envelope($details) : null,
                'stack_trace' => $stackTrace,
                'diagnostics' => $diagnostics,
                'causes' => $list,
            ]),
        ], $budget);
        $list = $this->activityFailureCauseBounds === null || $this->payloadProtection !== null
            ? [] : ActivityFailureCauses::bound($causes, $this->activityFailureCauseBounds);
        if ($list === []) {
            return $report(null);
        }
        try {
            return $report($list);
        } catch (ServerException $refusal) {
            if (!self::isActivityFailureCauseRefusal($refusal)) {
                throw $refusal;
            }
            ($this->activityFailureCauseObserver)?->__invoke($refusal);
        }

        return $report(null);
    }

    /** A cause refusal records nothing; the same failure may be sent again without the list. */
    private static function isActivityFailureCauseRefusal(ServerException $refusal): bool
    {
        return ($refusal->details['recorded'] ?? null) === false && (
            ($refusal->status === 409 && $refusal->reason === ActivityFailureCauses::READER_UNAVAILABLE)
            || ($refusal->status === 422 && $refusal->reason === ActivityFailureCauses::INVALID));
    }

    /**
     * @internal Observe a refused cause list before the failure is resent without it.
     * @param \Closure(ServerException): void $observer
     */
    public function withActivityFailureCauseObserver(\Closure $observer): self
    {
        $copy = clone $this;
        $copy->activityFailureCauseObserver = $observer;

        return $copy;
    }

    /**
     * @param array<array-key, mixed> $details
     * @return array<string, mixed>
     */
    public function heartbeatActivityTask(
        string $taskId,
        string $activityAttemptId,
        string $leaseOwner,
        array $details = [],
    ): array {
        if ($details !== []) {
            $this->refuseProtectedBoundary();
        }
        return $this->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/heartbeat', [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
            'details' => $details,
        ]);
    }

    /**
     * Renew only the original runtime lease, without recording application progress.
     * Discovery and transport share at most five seconds and any earlier caller ceiling.
     * Explicit discovery of activity_lease_renewal is read once per Client, or
     * not at all when the original Worker's registration already confirmed it.
     * The caller must validate the returned original identity and actual grant before use.
     *
     * @return array<string, mixed>
     */
    public function renewActivityTaskLease(
        string $taskId,
        string $activityAttemptId,
        string $leaseOwner,
        ?RequestBudget $budget = null,
    ): array {
        foreach ([$taskId, $activityAttemptId, $leaseOwner] as $identity) {
            if (trim($identity) === '' || strlen($identity) > 255) {
                throw new InvalidArgumentException('Activity lease renewal requires bounded, nonempty original claim identities.');
            }
        }
        $budget ??= new RequestBudget(5);
        $budget->restrictRequestDuration(5);
        $budget->remainingSeconds();
        $client = $this->withBoundedWorkerRequests();
        if (!$this->activityLeaseRenewalDiscovered) {
            $info = $client->worker('GET', self::CLUSTER_INFO_PATH, budget: $budget);
            $protocol = $info['worker_protocol'] ?? null;
            $capabilities = is_array($protocol) ? ($protocol['server_capabilities'] ?? null) : null;
            if (!is_array($capabilities) || ($capabilities['activity_lease_renewal'] ?? null) !== true) {
                throw new \LogicException('Runtime must explicitly discover activity_lease_renewal before activity lease maintenance.');
            }
            $this->activityLeaseRenewalDiscovered = true;
        }

        return $client->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/renew-lease', [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
        ], $budget);
    }

    /** Observe ownership without renewing a lease or recording user progress.
     * @return array<string, mixed>
     */
    public function activityTaskStatus(string $taskId, string $activityAttemptId, string $leaseOwner, ?RequestBudget $budget = null): array
    {
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion)) {
            throw new InvalidArgumentException('Activity attempt observation requires worker protocol 1.20.');
        }

        return $this->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/status', [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
        ], $budget);
    }

    /** Report an original owner's stopped and joined remote callback. Never renews task authority.
     * @return array<string, mixed>
     */
    public function acknowledgeActivityCancellation(
        string $taskId,
        string $activityAttemptId,
        string $leaseOwner,
        string $requestId,
        ?RequestBudget $budget = null,
    ): array {
        if (!Version::supportsCooperativeCancellation($this->workerProtocolVersion)) {
            throw new InvalidArgumentException('Activity cancellation acknowledgment requires worker protocol 1.20.');
        }
        foreach ([$taskId, $activityAttemptId, $leaseOwner, $requestId] as $identity) {
            if (trim($identity) === '' || strlen($identity) > 255) {
                throw new InvalidArgumentException('Activity cancellation acknowledgment requires bounded, nonempty claim and request identities.');
            }
        }

        return $this->worker('POST', self::ACTIVITY_TASK_PATH.$this->segment($taskId).'/acknowledge-cancellation', [
            'activity_attempt_id' => $activityAttemptId,
            'lease_owner' => $leaseOwner,
            'request_id' => $requestId,
        ], $budget);
    }

    /**
     * Return the complete query-task poll response, including typed refusal and protocol metadata.
     *
     * @return array<string, mixed>
     */
    public function pollQueryTaskResponse(string $workerId, string $taskQueue, int $timeoutSeconds = 5, ?string $pollRequestId = null): array
    {
        return $this->pollTaskResponse('/worker/query-tasks/poll', [
            'worker_id' => $workerId,
            'task_queue' => $taskQueue,
            'poll_request_id' => $pollRequestId ?? $this->requestId('php-query-poll'),
            'timeout_seconds' => max(0, min(60, $timeoutSeconds)),
        ]);
    }

    /** @return array<string, mixed>|null */
    public function pollQueryTask(string $workerId, string $taskQueue, int $timeoutSeconds = 5): ?array
    {
        $response = $this->pollQueryTaskResponse($workerId, $taskQueue, $timeoutSeconds);

        return isset($response['task']) && is_array($response['task']) ? $response['task'] : null;
    }

    /**
     * Observe an original query claim without renewing it. Requires advertised
     * query_task_authority support and worker protocol 1.20.
     *
     * @return array<string, mixed>
     */
    public function queryTaskStatus(string $taskId, string $leaseOwner, int $attempt, ?RequestBudget $budget = null): array
    {
        if ($this->workerProtocolVersion !== '1.20' || $taskId === '' || $leaseOwner === '' || $attempt < 1) {
            throw new InvalidArgumentException('Query observation requires protocol 1.20 and the original claim identity.');
        }
        $query = http_build_query(['lease_owner' => $leaseOwner, 'query_task_attempt' => $attempt]);

        return $this->withBoundedWorkerRequests()->worker('GET',
            '/worker/query-tasks/'.$this->segment($taskId).'/status?'.$query, null, $budget ?? new RequestBudget(5));
    }

    /** @param array{codec: string, blob: string}|null $preparedPayload The Worker passes its original sealed completion.
     * @return array<string, mixed>
     */
    public function completeQueryTask(
        string $taskId, string $leaseOwner, int $attempt, mixed $result, ?RequestBudget $budget = null,
        ?array $preparedPayload = null,
    ): array {
        if ($preparedPayload !== null) {
            $this->assertProtectedOutbound($preparedPayload);
        }
        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        $body = [
            'lease_owner' => $leaseOwner,
            'query_task_attempt' => $attempt,
            'result_envelope' => $preparedPayload ?? $this->encodePayload($result, 'query_result'),
        ];
        try {
            // The plain result is an optional display projection. Binary Avro
            // values remain authoritative through the encoded envelope.
            if ($this->payloadProtection === null) {
                JsonDocument::encode($result);
                $body['result'] = $result;
            }
        } catch (\JsonException) {
            // A valid Avro result need not have a JSON representation.
        }

        return $client->worker('POST', '/worker/query-tasks/'.$this->segment($taskId).self::TASK_COMPLETION_SUFFIX, $body, $budget);
    }

    /** Runtime callers may pass any shape, whatever the PHPDoc says. */
    private static function untyped(mixed $value): mixed
    {
        return $value;
    }

    /**
     * Approve one leased update validation task, letting the Server accept the update.
     *
     * @return array<string, mixed>
     */
    public function approveUpdateValidationTask(string $taskId, string $leaseOwner, int $attempt): array
    {
        return $this->worker('POST', '/worker/update-validation-tasks/'.$this->segment($taskId).'/approve', [
            'lease_owner' => $leaseOwner,
            'update_validation_attempt' => $attempt,
        ]);
    }

    /**
     * Reject one leased update validation task.
     *
     * `$reason` is `update_validator_rejected` when the validator refused the
     * update, or `update_validation_worker_failed` when it could not run.
     *
     * @param array<string, list<string>> $validationErrors
     * @return array<string, mixed>
     */
    public function rejectUpdateValidationTask(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $message,
        string $reason = 'update_validator_rejected',
        ?string $type = null,
        array $validationErrors = [],
    ): array {
        $failure = ['message' => $message, 'reason' => $reason];
        if ($type !== null) {
            $failure['type'] = $type;
        }
        if ($validationErrors !== []) {
            $failure['validation_errors'] = $validationErrors;
        }

        return $this->worker('POST', '/worker/update-validation-tasks/'.$this->segment($taskId).'/reject', [
            'lease_owner' => $leaseOwner,
            'update_validation_attempt' => $attempt,
            'failure' => $failure,
        ]);
    }

    /** @return array<string, mixed> */
    public function failQueryTask(
        string $taskId,
        string $leaseOwner,
        int $attempt,
        string $message,
        string $reason = 'query_rejected',
        ?RequestBudget $budget = null,
    ): array {
        $client = $budget === null ? $this : $this->withBoundedWorkerRequests();
        return $client->worker('POST', '/worker/query-tasks/'.$this->segment($taskId).'/fail', [
            'lease_owner' => $leaseOwner,
            'query_task_attempt' => $attempt,
            'failure' => ['message' => self::queryFailureMessage($message), 'reason' => $reason, 'type' => 'PhpQueryFailure'],
        ], $budget);
    }

    /** The Server refuses a query failure over 32 KiB, and its caller would then wait for the query to time out. */
    private static function queryFailureMessage(string $message): string
    {
        // Escaping can make a byte six bytes long, so the second bound always fits.
        foreach ([28 * 1024, 5 * 1024] as $limit) {
            $message = FailureText::bound($message, $limit, 'message')['value'];
            if (strlen((string) json_encode($message, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)) <= 30 * 1024) {
                break;
            }
        }

        return $message;
    }

    /**
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>
     */
    private function control(
        string $method,
        string $path,
        ?array $body = null,
        ?string $operation = null,
        ?string $requestId = null,
        bool $preparedPayloads = false,
    ): array {
        return $this->request($method, $path, false, $body, $operation, requestId: $requestId,
            preparedPayloads: $preparedPayloads);
    }

    /**
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>
     */
    private function worker(
        string $method,
        string $path,
        ?array $body = null,
        ?RequestBudget $budget = null,
        ?string $protocolOverride = null,
    ): array
    {
        $lease = $this->activityLeaseBinding->current();
        $governed = $lease !== null && $lease->governs($path);
        if ($governed) {
            $lease->checkRequest($body);
            $budget ??= $lease->budget();
        }
        $limited = $this->workerRequestLimit !== null && $this->supportsSupervisedQueryRequests();
        if ($limited) {
            $budget ??= new RequestBudget($this->workerRequestLimit);
            $budget->restrictRequestDuration($this->workerRequestLimit);
        }
        if ($budget !== null && !$this->boundedWorkerRequests && !$governed && !$limited) {
            throw new \LogicException('An activity receipt budget requires bounded worker requests.');
        }
        if ($method === 'POST'
            && str_starts_with($path, '/worker/workflow-tasks/')
            && str_ends_with($path, '/complete')
            && is_array($body['commands'] ?? null)
        ) {
            /** @var list<mixed> $commands */
            $commands = $body['commands'];
            $this->assertWorkflowCommandPayloads($commands);
        }

        $started = hrtime(true) / 1e9;
        $requestClient = $governed || $limited ? $this->withBoundedWorkerRequests() : $this;
        try {
            $response = $requestClient->request($method, $path, true, $body, budget: $budget,
                workerProtocolOverride: $protocolOverride);
        } catch (ServerException $error) {
            if ($governed && str_ends_with($path, '/heartbeat')
                && ($error->details['can_continue'] ?? null) === false) {
                $lease->progress($error->details, $started, hrtime(true) / 1e9);
            }
            throw $error;
        }
        if ($governed && str_ends_with($path, '/heartbeat')) {
            $lease->progress($response, $started, hrtime(true) / 1e9);
        }

        return $response;
    }

    /** @param list<mixed> $commands */
    private function assertWorkflowCommandPayloads(array $commands): void
    {
        foreach ($commands as $index => $command) {
            if (! is_array($command) || ! is_string($command['type'] ?? null)) {
                continue;
            }

            if ($this->payloadProtection !== null) {
                $this->assertSupportedProtectedCommand($command);
                $slot = self::PROTECTED_COMMANDS[$command['type']] ?? null;
                if ($slot !== null) {
                    $payload = $command[$slot[0]] ?? null;
                    if (is_string($payload) && $command['type'] === 'record_side_effect') {
                        $payload = ['codec' => 'avro', 'blob' => $payload];
                    }
                    if (! is_array($payload)) {
                        throw new PayloadProtectionException('payload_protection_required');
                    }
                    $this->assertProtectedOutbound($payload);
                    continue;
                }
            }

            foreach (RuntimePayloadUploads::COMMAND_FIELDS[$command['type']] ?? [] as $field) {
                if (! array_key_exists($field, $command)) {
                    continue;
                }

                $this->assertOutboundAvroPayload(
                    $command[$field],
                    "workflow command {$index} {$field}",
                    $command['payload_codec'] ?? null,
                );
            }
        }
    }

    private function assertOutboundAvroPayload(
        mixed $payload,
        string $location,
        mixed $declaredCodec = null,
    ): void {
        $message = sprintf(
            'unsupported_payload_codec: %s must be fixed-schema Avro single-object bytes, an exact {codec: "avro", blob: "..."} envelope, or a structurally valid Avro external_payload or external_storage reference; create inline durable payloads with Client::payloadCodec()->envelope().',
            $location,
        );

        if (($declaredCodec !== null && $declaredCodec !== $this->codec->name())
            || (! is_array($payload) && ! is_string($payload))
        ) {
            throw new CodecException($message);
        }

        if (is_array($payload)) {
            if (self::hasExactKeys($payload, ['codec', 'external_payload'])) {
                try {
                    RuntimePayloads::validateReference($payload['external_payload']);
                } catch (\Throwable $exception) {
                    throw new CodecException($message, $exception);
                }
                if ($payload['codec'] !== $this->codec->name()) {
                    throw new CodecException($message);
                }

                return;
            }
            if (self::hasExactKeys($payload, ['codec', 'external_storage'])) {
                if ($payload['codec'] !== $this->codec->name()
                    || ! $this->isValidExternalPayloadReference($payload['external_storage'])
                ) {
                    throw new CodecException($message);
                }

                return;
            }

            if (! self::hasExactKeys($payload, ['codec', 'blob'])
                || $payload['codec'] !== $this->codec->name()
                || ! is_string($payload['blob'])
            ) {
                throw new CodecException($message);
            }

            $payload = $payload['blob'];
        }

        try {
            $this->codec->decode($payload);
        } catch (\Throwable $exception) {
            throw new CodecException($message, $exception);
        }
    }

    /**
     * @param array<mixed> $value
     * @param list<string> $keys
     */
    private static function hasExactKeys(array $value, array $keys): bool
    {
        if (count($value) !== count($keys)) {
            return false;
        }

        foreach ($keys as $key) {
            if (! array_key_exists($key, $value)) {
                return false;
            }
        }

        return true;
    }

    private function isValidExternalPayloadReference(mixed $value): bool
    {
        return is_array($value)
            && ($value['schema'] ?? null) === self::EXTERNAL_PAYLOAD_REFERENCE_SCHEMA
            && is_string($value['uri'] ?? null)
            && $value['uri'] !== ''
            && is_string($value['sha256'] ?? null)
            && preg_match('/\A[a-f0-9]{64}\z/i', $value['sha256']) === 1
            && is_int($value['size_bytes'] ?? null)
            && $value['size_bytes'] >= 0
            && ($value['codec'] ?? null) === $this->codec->name();
    }

    /**
     * @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    private function pollTaskResponse(string $path, array $body, ?string $protocolOverride = null): array
    {
        if (!$this->metricsObserver->enabled()) {
            return $this->performPollTaskResponse($path, $body, $protocolOverride);
        }

        return $this->observeRequest('POST', $path, true, function (ClientRequestObservation $observation) use ($path, $body, $protocolOverride): array {
            $copy = clone $this;
            $copy->metricsRequest = $observation;

            return $copy->performPollTaskResponse($path, $body, $protocolOverride);
        });
    }

    /** @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    private function performPollTaskResponse(string $path, array $body, ?string $protocolOverride): array
    {
        $retryTransientFailure = true;
        while (true) {
            try {
                return $this->taskDelivery->poll($path, $body,
                    fn (string $wirePath, array $wireBody, ?TaskDeliveryAttempt $selected): array =>
                        $this->request('POST', $wirePath, true, $wireBody,
                            responseValidator: function (array $response) use ($wireBody, $wirePath, $selected): void {
                                $this->taskDelivery->assertCurrentRegistration($wireBody);
                                TaskDelivery::assertResponse($response, $wireBody, $wirePath, $selected);
                            }))
                    ?? $this->worker('POST', $path, $body, protocolOverride: $protocolOverride);
            } catch (ServerException $exception) {
                if ($retryTransientFailure && $exception->isTransientConnectionFailure()) {
                    $retryTransientFailure = false;
                    continue;
                }

                $response = $exception->details;
                if ($exception->status !== 409 || $response === null || array_is_list($response)) {
                    throw $exception;
                }

                /** @var array<string, mixed> $response */
                if (!PollResponse::isTerminal($response)) {
                    throw $exception;
                }

                return $response;
            }
        }
    }

    /** @internal @param \Closure(array<string, mixed>): void $observer */
    public function withWorkerPollCutoffObserver(\Closure $observer): self
    {
        $copy = clone $this;
        $copy->workerPollCutoffObserver = $observer;

        return $copy;
    }

    /** @internal The Server's address without credentials. */
    public function displayUrl(): string
    {
        return FailureMessage::displayUrl($this->baseUri);
    }

    /** @internal @param \Closure(int): ?string $message */
    public function withTransportFailureMessage(\Closure $message): self
    {
        $copy = clone $this;
        $copy->transportFailureMessage = $message;

        return $copy;
    }

    /**
     * @param array<string, string> $headers
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>|list<mixed>|null
     */
    private function sendTransportRequest(string $method, string $path, bool $worker, array $headers, ?array $body, ?RequestBudget $budget): ?array
    {
        $startedAt = hrtime(true);
        try {
            if ($worker ? $this->boundedWorkerRequests : $budget !== null) {
                if (!$this->transport instanceof BoundedTransport || !$this->transport->supportsBoundedRequests()) {
                    throw new InvalidArgumentException('The transport doesn\'t support bounded requests.');
                }

                return $this->transport->sendBounded($method, $this->baseUri.'/api'.$path, $headers, $body, $budget->remainingSeconds());
            }

            return $this->transport->send($method, $this->baseUri.'/api'.$path, $headers, $body);
        } catch (TransportException $exception) {
            $observed = (hrtime(true) - $startedAt) / 1_000_000_000;
            $wait = $body['timeout_seconds'] ?? 0;
            $kind = \DurableWorkflow\Transport\PollTransport::taskKind($method, $path);
            if ($worker && $kind !== null && is_int($wait) && $wait > 0 && $observed < $wait
                && (in_array($exception->status, [502, 504], true) || $exception->transientConnectionFailure)) {
                ($this->workerPollCutoffObserver)?->__invoke([
                    'task_kind' => $kind, 'observed_seconds' => round($observed, 3), 'configured_wait_seconds' => $wait,
                    'status' => $exception->status,
                    'remediation' => 'Check proxy idle timeouts and client request budgets against the configured worker poll wait.',
                ]);
            }

            throw $exception;
        }
    }

    /** @return array<string, string> */
    private function requestHeaders(bool $worker, string $path = ''): array
    {
        $workerProtocol = $this->continueAsNewTargetProtocol ? Version::CONTINUE_AS_NEW_TARGET_BUILD_PROTOCOL : $this->workerProtocolVersion;
        $headers = [
            'Accept' => 'application/json',
            'Content-Type' => 'application/json',
            'X-Namespace' => $this->namespace,
            $worker ? 'X-Durable-Workflow-Protocol-Version' : 'X-Durable-Workflow-Control-Plane-Version'
                => $worker ? $workerProtocol : Version::CONTROL_PLANE_PROTOCOL,
        ];
        if ($this->authentication !== null) {
            $headers = array_merge($headers, $this->authentication->headers($worker));
        }
        if ($worker && PollTransport::taskKind('POST', $path) !== null && str_ends_with($path, '/offers')) {
            $headers[TaskDelivery::HEADER] = TaskDelivery::VERSION;
        }

        return $headers;
    }

    /**
     * @param array<string, mixed>|null $body
     * @param (\Closure(array<string, mixed>): list<list<int|string>>)|null $payloadPaths
     * @param (\Closure(array<string, mixed>): void)|null $responseValidator
     * @return array<string, mixed>
     */
    private function request(
        string $method,
        string $path,
        bool $worker,
        ?array $body = null,
        ?string $operation = null,
        ?RequestBudget $budget = null,
        ?\Closure $payloadPaths = null,
        ?string $requestId = null,
        ?\Closure $responseValidator = null,
        bool $preparedPayloads = false,
        ?string $workerProtocolOverride = null,
    ): array {
        if ($worker && $body !== null) {
            $body = $this->withLeaseCredential($method, $path, $body);
            if ($this->avroJson) {
                $body = AvroJsonPayloads::withRegistrationToken($method, $path, $body, $this->avroJsonState->tokens(),
                    $this->avroJsonState->argumentTokens());
            }
        }
        try {
            if ($this->metricsRequest !== null || !$this->metricsObserver->enabled()) {
                $answer = $this->performRequest($method, $path, $worker, $body, $operation, $budget, $payloadPaths, $requestId,
                    $this->metricsRequest, $responseValidator, $preparedPayloads, $workerProtocolOverride);
            } else {
                $answer = $this->observeRequest($method, $path, $worker,
                    fn (ClientRequestObservation $observation): array => $this->performRequest(
                        $method, $path, $worker, $body, $operation, $budget, $payloadPaths, $requestId, $observation,
                        $responseValidator, $preparedPayloads, $workerProtocolOverride));
            }
        } catch (ServerException $error) {
            $worker && $this->workerAnswers !== null && ($this->workerAnswers)($method, $path, $error->status);

            throw $error;
        }
        $worker && $this->workerAnswers !== null && ($this->workerAnswers)($method, $path, 200);

        return $answer;
    }

    /**
     * @internal A running Worker hears the HTTP status of each worker request that was answered.
     *
     * @param (\Closure(string, string, int): void)|null $observer
     */
    public function observeWorkerAnswers(?\Closure $observer): void
    {
        $this->workerAnswers = $observer;
    }

    /**
     * @internal Set by Worker after registration; null stops attaching the token.
     */
    public function setLeaseRegistrationToken(string $workerId, ?string $token): void
    {
        if ($token === null) {
            unset($this->leaseRegistrationTokens[$workerId]);

            return;
        }
        if (preg_match('/^[a-f0-9]{32}$/D', $token) !== 1) {
            throw new InvalidArgumentException('A lease registration token must be 32 lowercase hexadecimal characters.');
        }
        $this->leaseRegistrationTokens[$workerId] = $token;
    }

    /**
     * A lease owner and attempt are visible to other workers, so a server that advertises
     * lease_registration_token also verifies the owner's registration token on lease requests.
     *
     * @param array<string, mixed> $body
     * @return array<string, mixed>
     */
    private function withLeaseCredential(string $method, string $path, array $body): array
    {
        $method = strtoupper($method);
        if (array_key_exists('registration_token', $body)) {
            return $body;
        }
        if ($method === 'POST' && $path === '/worker/heartbeat') {
            $owner = $body['worker_id'] ?? null;
        } elseif ($method === 'POST' && preg_match(self::LEASE_REQUEST_PATH, $path) === 1) {
            $owner = $body['lease_owner'] ?? null;
        } elseif (self::isSessionRequest($method, $path)) {
            $owner = $body['worker_id'] ?? null;
        } else {
            return $body;
        }
        if (!is_string($owner) || !isset($this->leaseRegistrationTokens[$owner])) {
            return $body;
        }
        $body['registration_token'] = $this->leaseRegistrationTokens[$owner];

        return $body;
    }

    /** Worker session create, heartbeat and close, proven with the holder's registration token. */
    private static function isSessionRequest(string $method, string $path): bool
    {
        return ($method === 'POST' && ($path === '/worker/sessions'
                || preg_match('~\A/worker/sessions/[^/]+/heartbeat\z~', $path) === 1))
            || ($method === 'DELETE' && preg_match('~\A/worker/sessions/[^/]+\z~', $path) === 1);
    }

    /** @param \Closure(ClientRequestObservation): array<string, mixed> $operation
     * @return array<string, mixed>
     */
    private function observeRequest(string $method, string $path, bool $worker, \Closure $operation): array
    {
        $observation = new ClientRequestObservation($this->metricsObserver, $method,
            MetricsRoutes::template($path), $worker ? 'worker' : 'control');
        try {
            return $operation($observation);
        } catch (\Throwable $error) {
            $observation->failed($error);
            throw $error;
        } finally {
            $observation->finish();
        }
    }

    /** @param array<string, mixed>|null $body
     * @param (\Closure(array<string, mixed>): list<list<int|string>>)|null $payloadPaths
     * @return array<string, mixed>
     */
    private function performRequest(
        string $method,
        string $path,
        bool $worker,
        ?array $body,
        ?string $operation,
        ?RequestBudget $budget,
        ?\Closure $payloadPaths,
        ?string $requestId,
        ?ClientRequestObservation $observation,
        ?\Closure $responseValidator,
        bool $preparedPayloads,
        ?string $workerProtocolOverride,
    ): array {
        if ($observation !== null) {
            $observation->status = null;
        }
        $headers = $this->requestHeaders($worker, $path);
        // Payload I/O keeps the client's baseline protocol. The override
        // applies only to the selected worker route.
        $wireHeaders = $workerProtocolOverride === null ? $headers : array_replace($headers, [
            'X-Durable-Workflow-Protocol-Version' => $workerProtocolOverride,
        ]);
        $logicalPath = PollTransport::logicalPath($path);
        try {
            $callerBudget = $budget;
            $poll = PollTransport::taskKind($method, $path) !== null && is_int($body['timeout_seconds'] ?? null);
            $pollSeconds = $poll ? max(0, min(60, $body['timeout_seconds'])) : 0;
            $budget ??= $worker && $this->boundedWorkerRequests ? new RequestBudget($pollSeconds + 5) : null;
            $sourceBody = $body;
            $body = $this->encodeRequestBody($sourceBody, $method, $logicalPath, $worker, $headers, $budget,
                $preparedPayloads);
            // Avro JSON is chosen last, from the final binary envelopes, so a
            // binary resend after a codec refusal is exactly the binary request.
            [$wireBody, $avroJsonMember] = $this->avroJsonRequest($method, $logicalPath, $worker, $body);
            try {
                try {
                    try {
                        $response = $this->sendTransportRequest($method, $path, $worker, $wireHeaders, $wireBody, $budget);
                    } finally {
                        $observation?->captureStatus($this->transport);
                    }
                } catch (TransportException $refusal) {
                    if ($avroJsonMember === null || !AvroJsonPayloads::refusedCodec($refusal->status, $refusal->response)) {
                        throw $refusal;
                    }
                    // The answering instance has this switch off (a rolling deploy
                    // or rollback). The refusal wrote nothing, so resend the same
                    // request once as binary, under the same key or lease.
                    $this->avroJsonState->refused($avroJsonMember);
                    $wireBody = $body;
                    try {
                        $response = $this->sendTransportRequest($method, $path, $worker, $wireHeaders, $body, $budget);
                    } finally {
                        $observation?->captureStatus($this->transport);
                    }
                }
            } catch (TransportException $refusal) {
                if (!$worker || $method !== 'POST' || $sourceBody === null || !self::isCompletion($path)
                    || !self::isPayloadSizeRefusal($refusal)) {
                    throw $refusal;
                }
                // The Server refused the body's size before reading it, so
                // nothing was recorded. The payload policy this transport held
                // may be older than the Server's limit: read it again and
                // encode the same outcome under it (externalising what the new
                // limit requires). Send once more only if that changes the
                // body; otherwise the refusal stands. A discovery outage here
                // fails as not sent, and the Worker repeats the request.
                $this->payloadUploads->forgetPolicies();
                $reencoded = $this->encodeRequestBody($sourceBody, $method, $logicalPath, $worker, $headers, $budget);
                // An Avro JSON body is larger than its binary form, which is sent instead.
                if ($reencoded === $body && $wireBody === $body) {
                    throw $refusal;
                }
                $body = $reencoded;
                try {
                    $response = $this->sendTransportRequest($method, $path, $worker, $wireHeaders, $body, $budget);
                } finally {
                    $observation?->captureStatus($this->transport);
                }
            }

            $budget?->remainingSeconds();
            if ($this->avroJson && is_array($response)) {
                $response = self::binaryAnswer($response);
            }
            if ($responseValidator !== null) {
                if (!is_array($response) || array_is_list($response)) {
                    throw new ServerException('The task-delivery response is invalid.', 200, 'invalid_task_delivery_response');
                }
                $responseValidator($response);
            }
            return $this->resolveResponsePayloads($response, $logicalPath, $worker, $body, $headers,
                $budget, $callerBudget, $poll, $payloadPaths);
        } catch (TransportException $exception) {
            if ($exception instanceof FailureReportRefused || $exception instanceof ResponseTooLarge) {
                // Typed transport outcomes reach the caller as themselves.
                throw $exception;
            }
            $details = $exception->response;
            $reason = is_array($details) && isset($details['reason'])
                && ($responseValidator === null || is_string($details['reason'])) ? (string) $details['reason'] : null;
            $status = $exception->status ?? 0;
            $message = ($this->transportFailureMessage)?->__invoke($status) ?? FailureMessage::explain(
                $exception->getMessage(), $status, $reason, $exception->transientConnectionFailure,
                $this->baseUri, $this->namespace, $worker, $path, $sourceBody ?? null);
            if ($operation === 'query') {
                throw new QueryFailed($message, $status, $reason, $details, $exception);
            }
            if ($operation === 'update') {
                throw new UpdateFailed($message, $status, $reason, $details, $exception, $requestId);
            }
            if ($operation === 'signal') {
                throw new SignalFailed($message, $status, $reason, $details, $exception, $requestId);
            }
            if ($operation === 'signal-with-start') {
                throw new SignalWithStartFailed($message, $status, $reason, $details, $exception, $requestId);
            }
            if ($worker && $method === 'POST' && $body !== null && self::isWorkflowCommandCompletion($path)
                && WorkflowTaskCompletionTooLarge::matches($status, $details)) {
                /** @var array<string, mixed> $details */
                throw WorkflowTaskCompletionTooLarge::fromResponse($details, JsonDocument::size($body), $exception);
            }
            if ($worker && $method === 'POST' && $body !== null && self::isWorkflowCommandCompletion($path)
                && WorkflowTaskHistoryLimitExceeded::matches($status, $details)) {
                // .github#228: recording the completion would exceed the history-transaction budget.
                /** @var array<string, mixed> $details */
                throw WorkflowTaskHistoryLimitExceeded::fromResponse($details, $exception);
            }

            throw new ServerException($message, $status, $reason, $details, $exception);
        }
    }

    /**
     * Apply failure-report limits and the payload policy to a request body,
     * then check an activity outcome against its current lease.
     *
     * @param array<string, mixed>|null $body
     * @param array<string, string> $headers
     * @return array<string, mixed>|null
     */
    private function encodeRequestBody(?array $body, string $method, string $path, bool $worker, array $headers,
        ?RequestBudget $budget, bool $preparedPayloads = false): ?array
    {
        if ($body !== null) {
            $body = $this->failureReports->request($path, $body, false);
            if (!$preparedPayloads) {
                $body = $this->payloadUploads->request($body, $method, $path, $worker, $headers, $budget,
                    $this->failureReports, $this->payloadProtection !== null);
            }
            $body = $this->failureReports->request($path, $body);
        }
        $activityLease = $worker ? $this->activityLeaseBinding->current() : null;
        if ($activityLease !== null && $activityLease->governs($path)) {
            // Uploading an external result is not publication authority.
            // Check again before its final Worker POST and bound the send
            // by the latest acknowledged grant, not an old cached lease.
            $activityLease->checkRequest($body);
            $budget?->restrictAuthorityDeadline($activityLease->publicationDeadline());
        }

        return $body;
    }

    /**
     * The body to send and its Avro JSON discovery member, or the binary body and null.
     *
     * @param array<string, mixed>|null $body
     * @return array{0: array<string, mixed>|null, 1: ?string}
     */
    private function avroJsonRequest(string $method, string $path, bool $worker, ?array $body): array
    {
        if (!$this->avroJson || $this->payloadProtection !== null || $body === null) {
            return [$body, null];
        }
        $route = AvroJsonPayloads::route($method, $path, $body);
        if ($route === null || !$this->avroJsonState->available($route[0])
            || !AvroJsonPayloads::hasCandidate($body, $route[1])) {
            return [$body, null];
        }
        [$member, $slots] = $route;
        $info = $this->avroJsonDiscovery($worker);
        if (!AvroJsonPayloads::ingressAdvertised($info, $member)) {
            return [$body, null];
        }
        $limit = AvroJsonPayloads::payloadLimit($info);
        [$converted, $count] = AvroJsonPayloads::convert($body, $slots, $limit);
        $budget = str_ends_with($path, '/fail') ? $this->failureReports->effectiveLimit() : $limit;
        if ($count === 0 || !AvroJsonPayloads::fits($body, $converted, $budget)) {
            return [$body, null];
        }

        return [$converted, $member];
    }

    /**
     * Discovery for Avro JSON routes, read with the request's own credential at most once a TTL.
     * A failed read counts as nothing advertised, so the request stays binary.
     *
     * @return array<string, mixed>|null
     */
    private function avroJsonDiscovery(bool $worker): ?array
    {
        if ($this->avroJsonState->stale()) {
            try {
                $this->avroJsonState->observe($worker
                    ? $this->worker('GET', self::CLUSTER_INFO_PATH) : $this->control('GET', self::CLUSTER_INFO_PATH));
            } catch (\Throwable) {
                $this->avroJsonState->observe(null);
            }
        }

        return $this->avroJsonState->discovery();
    }

    /**
     * Normalize every Avro JSON payload in a Server answer to binary, maps in member order.
     *
     * @param array<array-key, mixed> $answer
     * @return array<array-key, mixed>
     */
    private static function binaryAnswer(array $answer): array
    {
        try {
            /** @var array<array-key, mixed> */
            return AvroJsonPayloads::normalize($answer);
        } catch (AvroJsonException $error) {
            throw new ServerException('The Server answered with an Avro JSON payload that is not a valid Value: '
                .$error->reason, 200, 'invalid_avro_json_payload', null, $error);
        }
    }

    /** Activity and workflow-task completions, whose outcome is already computed. */
    private static function isCompletion(string $path): bool
    {
        return preg_match('~\A/worker/(?:workflow-tasks/[^/]+/complete|activity-tasks/[^/]+/(?:continuation/)?complete)\z~', $path) === 1;
    }

    /** The Server's structural size refusal (413 payload_too_large), answered before the body is read. */
    private static function isPayloadSizeRefusal(TransportException $refusal): bool
    {
        $details = $refusal->response;

        return $refusal->status === 413 && is_array($details) && ($details['reason'] ?? null) === 'payload_too_large';
    }

    /**
     * Server 3.6.0 bounds these requests by its workflow-task completion limit, and
     * records each in one history transaction bounded by its history budget.
     */
    private static function isWorkflowCommandCompletion(string $path): bool
    {
        return preg_match('~\A/worker/(?:workflow-tasks/[^/]+/complete|activity-tasks/[^/]+/continuation/complete)\z~', $path) === 1;
    }

    /**
     * @internal Reuse normal poll hydration and supervision without inventing an HTTP request.
     * @param array<string, mixed> $answer
     * @param array<string, mixed> $request
     * @return array<string, mixed>
     */
    public function carriedActivityPollResponse(array $answer, array $request): array
    {
        return $this->carriedPollResponse($answer, $request, '/worker/activity-tasks/poll');
    }

    /**
     * @internal Use normal workflow hydration, history and grant supervision without a poll request.
     * @param array<string, mixed> $answer
     * @param array<string, mixed> $request
     * @return array<string, mixed>
     */
    public function carriedWorkflowPollResponse(array $answer, array $request): array
    {
        return $this->carriedPollResponse($answer, $request, '/worker/workflow-tasks/poll');
    }

    /**
     * @param array<string, mixed> $answer
     * @param array<string, mixed> $request
     * @return array<string, mixed>
     */
    private function carriedPollResponse(array $answer, array $request, string $path): array
    {
        try {
            return $this->resolveResponsePayloads($answer, $path, true, $request,
                $this->requestHeaders(true), $this->boundedWorkerRequests ? new RequestBudget(5) : null,
                null, true, null);
        } catch (TransportException $exception) {
            if ($exception instanceof FailureReportRefused || $exception instanceof ResponseTooLarge) {
                // Typed transport outcomes reach the caller as themselves.
                throw $exception;
            }
            $details = $exception->response;
            $reason = is_array($details) && isset($details['reason']) ? (string) $details['reason'] : null;

            throw new ServerException($exception->getMessage(), $exception->status ?? 0, $reason, $details, $exception);
        }
    }

    /**
     * @param array<string, mixed>|list<mixed>|null $response
     * @param array<string, mixed>|null $body
     * @param array<string, string> $headers
     * @param (\Closure(array<string, mixed>): list<list<int|string>>)|null $payloadPaths
     * @return array<string, mixed>
     */
    private function resolveResponsePayloads(
        ?array $response, string $path, bool $worker, ?array $body, array $headers,
        ?RequestBudget $budget, ?RequestBudget $callerBudget, bool $poll, ?\Closure $payloadPaths,
    ): array {
        // Control I/O and supervised payload I/O have separate bounds.
        // Explicit caller/cleanup budgets still cover their entire request.
        $responseBudget = $budget !== null && $poll && $callerBudget === null ? new RequestBudget(5) : $budget;
        $canStreamBounded = $worker && ($this->boundedWorkerRequests || $path === '/worker/query-tasks/poll')
            && $this->transport instanceof \DurableWorkflow\Transport\BoundedProgressPayloadTransport
            && $this->transport instanceof BoundedTransport && $this->transport->supportsBoundedRequests();
        $observerBudget = $canStreamBounded && $callerBudget === null ? null : $responseBudget;
        $progress = $worker && $this->workerPayloadObserver !== null && is_array($response) && !array_is_list($response)
            ? ($this->workerPayloadObserver)($path, $body, $response, $observerBudget) : null;
        $streamBounded = $canStreamBounded && $progress !== null;
        if ($streamBounded && $callerBudget === null) {
            $responseBudget = null;
        }
        $result = is_array($response) && !array_is_list($response)
            ? (new RuntimePayloads($this->transport, $this->baseUri, $headers, $this->maxExternalPayloadBytes, $responseBudget, $progress, $streamBounded))->response($response, $path, $worker, $payloadPaths?->__invoke($response))
            : [];
        $responseBudget?->remainingSeconds();

        return $result;
    }

    /** @internal Seal only the new commands returned by completed replay.
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    public function sealWorkflowCommands(array $commands): array
    {
        if ($this->payloadProtection === null) {
            return $commands;
        }
        foreach ($commands as &$command) {
            $this->assertSupportedProtectedCommand($command);
            $slot = self::PROTECTED_COMMANDS[$command['type'] ?? ''] ?? null;
            if ($slot === null) {
                continue;
            }
            [$field, $boundary] = $slot;
            $original = $command[$field] ?? null;
            if (! is_array($original) && ! is_string($original)) {
                throw new PayloadProtectionException('payload_protection_required');
            }
            $sealed = $this->encodePayload($this->codec->decodeEnvelope($original), $boundary);
            $command[$field] = $command['type'] === 'record_side_effect' ? $sealed['blob'] : $sealed;
        }
        unset($command);

        return $commands;
    }

    /** @param array<string, mixed> $command */
    private function assertSupportedProtectedCommand(array $command): void
    {
        $type = $command['type'] ?? null;
        if (! is_string($type) || isset($command['workflow_stream'])
            || in_array($type, ['signal_external_workflow', 'record_local_activity', 'prepare_local_activity',
                'start_service_operation'], true)
            || isset($command['exception']['details']) || isset($command['failure']['details'])) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        $field = self::PROTECTED_COMMANDS[$type][0] ?? null;
        foreach (['arguments', 'result', 'request_payload', 'details'] as $payload) {
            if ($payload !== $field && array_key_exists($payload, $command)) {
                throw new PayloadProtectionException('payload_envelope_unsupported');
            }
        }
    }

    /** @param array<mixed> $envelope */
    private function assertProtectedOutbound(array $envelope): void
    {
        if (! self::hasExactKeys($envelope, ['codec', 'blob']) || ($envelope['codec'] ?? null) !== 'avro'
            || ! is_string($envelope['blob'] ?? null)) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
        PayloadProtection::assertFrame($envelope['blob']);
    }

    /** @internal */
    public function payloadProtection(): ?PayloadProtection
    {
        return $this->payloadProtection;
    }

    /**
     * @internal
     * @return array{codec: string, blob: string}
     */
    public function encodePayload(mixed $value, string $boundary): array
    {
        if ($this->payloadProtection === null) {
            return $this->codec->envelope($value);
        }

        return ['codec' => 'avro', 'blob' => $this->payloadProtection->protect(
            $value, new PayloadProtectionContext($this->namespace, $boundary),
        )];
    }

    /** @internal */
    public function decodePayload(mixed $envelope, string $boundary): mixed
    {
        if ($this->payloadProtection === null) {
            return $this->codec->decodeEnvelope($envelope);
        }
        return $this->payloadProtection->openEnvelope(
            $envelope, new PayloadProtectionContext($this->namespace, $boundary),
        );
    }

    /**
     * @internal
     * @param array<string, mixed> $body
     */
    public function assertPayloadNamespace(array $body): void
    {
        if ($this->payloadProtection !== null && array_key_exists('namespace', $body)
            && $body['namespace'] !== $this->namespace) {
            throw new PayloadProtectionException('payload_authentication_failed');
        }
    }

    private function refuseProtectedBoundary(): void
    {
        if ($this->payloadProtection !== null) {
            throw new PayloadProtectionException('payload_envelope_unsupported');
        }
    }

    /** @return array<string, mixed> */
    private function scheduleAction(ScheduleAction $action): array
    {
        $body = $action->toArray($this->codec);
        if ($this->payloadProtection !== null) {
            $body['input'] = $this->encodePayload($action->input, 'workflow_input');
        }

        return $body;
    }

    /** @param array<string, mixed> $response */
    private function validateProtectedResult(array $response): void
    {
        if ($this->payloadProtection === null) {
            return;
        }
        $this->assertPayloadNamespace($response);
        if (($response['result'] ?? null) !== null || ($response['control_plane']['result'] ?? null) !== null) {
            throw new PayloadProtectionException('payload_protection_required');
        }
        if (($response['update_status'] ?? null) === 'completed' && ! is_array($response['result_envelope'] ?? null)) {
            throw new PayloadProtectionException('payload_protection_required');
        }
    }

    /** @param array<string, mixed> $response */
    private function resultFromResponse(array $response, string $boundary): mixed
    {
        if ($this->payloadProtection !== null) {
            $this->validateProtectedResult($response);
            if ($boundary === 'update_result' && ($response['update_status'] ?? null) === 'accepted') {
                return $response;
            }
            if (! is_array($response['result_envelope'] ?? null)) {
                throw new PayloadProtectionException('payload_protection_required');
            }

            return $this->decodePayload($response['result_envelope'], $boundary);
        }
        if (isset($response['result_envelope']) && is_array($response['result_envelope'])) {
            return $this->codec->decodeEnvelope($response['result_envelope']);
        }
        if (isset($response['result']) && is_array($response['result']) && isset($response['result']['codec'])) {
            return $this->codec->decodeEnvelope($response['result']);
        }

        return $response['result'] ?? $response;
    }

    private function terminalResult(
        string $workflowId,
        string $runId,
        string $status,
        WorkflowExecution $execution,
    ): mixed {
        if ($status === 'completed' && is_array($execution->raw['output_envelope'] ?? null)
            && ($execution->raw['run_id'] ?? null) === $runId) {
            // The terminal read already names the run's output; reading the
            // whole history again only repeats it.
            return $this->completedRunOutput($workflowId, $runId, $execution);
        }
        $history = $this->request(
            'GET', '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId).'/history', false,
            payloadPaths: self::terminalHistoryPayloadPaths(...),
        );
        $this->assertPayloadNamespace($history);
        $events = $history['events'] ?? $history['history_events'] ?? [];
        if (is_array($events)) {
            foreach (array_reverse($events) as $event) {
                if (!is_array($event)) {
                    continue;
                }
                $type = (string) ($event['event_type'] ?? $event['type'] ?? '');
                $payload = isset($event['payload']) && is_array($event['payload']) ? $event['payload'] : [];
                if ($type === 'WorkflowCompleted') {
                    $output = $payload['output'] ?? $payload['result'] ?? null;
                    if ($this->payloadProtection !== null) {
                        return $this->decodePayload($output, 'workflow_result');
                    }

                    return (is_array($output) && (isset($output['blob']) || isset($output['codec']))) || is_string($output)
                        ? $this->codec->decodeEnvelope($output)
                        : $output;
                }
                if ($type === 'WorkflowFailed') {
                    throw new WorkflowFailed(
                        (string) ($payload['message'] ?? 'Workflow failed.'),
                        isset($payload['exception_type']) ? (string) $payload['exception_type'] : null,
                        $payload,
                    );
                }
                if ($type === 'WorkflowCancelled') {
                    throw new WorkflowCancelled((string) ($payload['reason'] ?? 'Workflow was cancelled.'));
                }
                if ($type === 'WorkflowTerminated') {
                    throw new WorkflowTerminated((string) ($payload['reason'] ?? 'Workflow was terminated.'));
                }
                if ($type === 'WorkflowTimedOut') {
                    throw new WorkflowTimedOut('Workflow execution timed out.');
                }
            }
        }

        return match ($status) {
            'completed' => $this->completedRunOutput($workflowId, $runId, $execution),
            'cancelled', 'canceled' => throw new WorkflowCancelled('Workflow was cancelled.'),
            'terminated' => throw new WorkflowTerminated('Workflow was terminated.'),
            'timed_out', 'timeout' => throw new WorkflowTimedOut('Workflow execution timed out.'),
            default => throw new WorkflowFailed('Workflow failed.'),
        };
    }

    private function completedRunOutput(string $workflowId, string $runId, WorkflowExecution $execution): mixed
    {
        if ($this->payloadProtection !== null && ! isset($execution->raw['output_envelope'])) {
            throw new PayloadProtectionException('payload_protection_required');
        }
        return $this->decodedResponsePayload(
            (new RuntimePayloads($this->transport, $this->baseUri, $this->requestHeaders(false), $this->maxExternalPayloadBytes))
                ->response($execution->raw, '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId), false, [['output_envelope']]),
            'output',
        );
    }

    /** @param array<string, mixed> $response
     * @return list<list<int|string>>
     */
    private static function terminalHistoryPayloadPaths(array $response): array
    {
        $field = isset($response['events']) ? 'events' : 'history_events';
        $events = $response[$field] ?? [];
        if (!is_array($events)) {
            return [];
        }
        foreach (array_reverse($events, true) as $index => $event) {
            if (!is_array($event)) {
                continue;
            }
            $type = $event['event_type'] ?? $event['type'] ?? '';
            if ($type === 'WorkflowCompleted') {
                $payload = is_array($event['payload'] ?? null) ? $event['payload'] : [];

                return [[$field, $index, 'payload', isset($payload['output']) ? 'output' : 'result']];
            }
            if ($type === 'WorkflowFailed') {
                return [[$field, $index, 'payload', 'exception', 'details']];
            }
            if (in_array($type, ['WorkflowCancelled', 'WorkflowTerminated', 'WorkflowTimedOut'], true)) {
                return [];
            }
        }

        return [];
    }

    /** @param array<string, mixed> $response */
    private function observedResponsePayload(array &$response, string $field): mixed
    {
        $envelope = $response[$field.'_envelope'] ?? null;
        if (is_array($envelope) || is_string($envelope)) {
            $blob = is_array($envelope) && ($envelope['codec'] ?? null) === 'avro'
                ? ($envelope['blob'] ?? null)
                : (is_string($envelope) ? $envelope : null);
            if (is_string($blob) && PayloadProtection::hasFrame($blob)) {
                unset($response[$field], $response[$field.'_envelope']);

                return ['$type' => 'protected', 'version' => 1];
            }

            return $this->codec->decodeEnvelope($envelope);
        }

        return $response[$field] ?? null;
    }

    /** @param array<string, mixed> $response */
    private function decodedResponsePayload(array $response, string $field): mixed
    {
        $envelope = $response[$field.'_envelope'] ?? null;
        if ($this->payloadProtection !== null) {
            if ($envelope !== null) {
                return $this->decodePayload($envelope, $field === 'input' ? 'workflow_input' : 'workflow_result');
            }
            if (($response[$field] ?? null) !== null) {
                throw new PayloadProtectionException('payload_protection_required');
            }

            return null;
        }
        if (is_array($envelope) || is_string($envelope)) {
            return $this->codec->decodeEnvelope($envelope);
        }

        return $response[$field] ?? null;
    }

    /** @return array<string, mixed> */
    private function serviceOperationBody(mixed $arguments, ?ServiceOperationOptions $options): array
    {
        $this->refuseProtectedBoundary();
        if ($options?->targetNamespace !== null) {
            throw new InvalidArgumentException('For direct service calls, use a Client in the target namespace. '
                .'ServiceOperationOptions::targetNamespace selects durable workflow call targets.');
        }
        $body = $options?->toArray() ?? [];
        if ($arguments !== null) {
            $body['arguments'] = $this->codec->encode($arguments);
            $body['payload_codec'] = $this->codec->name();
        }

        return $body;
    }

    /** @param array<string, mixed> $body */
    private function requestServiceOperation(
        string $endpointName,
        string $serviceName,
        string $operationName,
        array $body,
    ): ServiceOperationDescription {
        $response = $this->control(
            'POST',
            $this->serviceOperationPath($endpointName, $serviceName, $operationName, 'execute'),
            $body,
        );

        return ServiceOperationDescription::fromArray($response, $endpointName, $serviceName, $operationName);
    }

    private function serviceOperationPath(
        string $endpointName,
        string $serviceName,
        string $operationName,
        string $suffix,
    ): string {
        return '/service-endpoints/'.$this->segment($endpointName)
            .'/services/'.$this->segment($serviceName)
            .'/operations/'.$this->segment($operationName)
            .'/'.$suffix;
    }

    /** @param array<string, bool|int|float|string|null> $query */
    private function pathWithQuery(string $path, array $query): string
    {
        $encoded = http_build_query($this->withoutNulls($query), '', '&', PHP_QUERY_RFC3986);

        return $encoded === '' ? $path : $path.'?'.$encoded;
    }

    private function workflowOperationPath(string $workflowId, ?string $runId, string $operation): string
    {
        $path = '/workflows/'.$this->segment($workflowId);
        if ($runId !== null) {
            $path .= '/runs/'.$this->segment($runId);
        }

        return $path.'/'.$operation;
    }

    private function workflowStreamPath(string $workflowId, string $runId, ?string $streamName = null): string
    {
        $path = '/workflows/'.$this->segment($workflowId).'/runs/'.$this->segment($runId).'/streams';

        return $streamName === null ? $path : $path.'/'.$this->segment($streamName);
    }

    private function segment(string $value): string
    {
        // An empty identifier collapses the route (for example /workflows/ instead of
        // /workflows/{id}) and the server then reports an unrelated capability error.
        if ($value === '') {
            throw new InvalidArgumentException('Durable Workflow request path identifiers cannot be empty.');
        }

        // Intermediaries can decode an escaped slash before normalizing the path.
        $segments = explode('/', $value);
        if (in_array('.', $segments, true) || in_array('..', $segments, true)) {
            throw new InvalidArgumentException('Durable Workflow request path identifiers cannot contain dot segments.');
        }

        return rawurlencode($value);
    }

    private function requestId(string $prefix): string
    {
        return $prefix.'-'.bin2hex(random_bytes(16));
    }

    /** The caller command key for a signal or update: validated when supplied, otherwise generated once per call. */
    private function commandRequestId(string $command, ?string $requestId): string
    {
        if ($requestId === null) {
            return $this->requestId('sdk-php-'.$command);
        }
        $characters = preg_match_all('/./us', $requestId);
        if ($characters === false || $characters < 1 || $characters > 255) {
            throw new InvalidArgumentException(ucfirst($command).' request IDs must be from 1 to 255 Unicode characters.');
        }

        return $requestId;
    }

    /**
     * Keep a keyed registration map from becoming a JSON list for names 0, 1, ...
     *
     * @param array<array-key, mixed>|null $values
     * @return array<array-key, mixed>|\stdClass|null
     */
    private function registrationMap(?array $values): array|\stdClass|null
    {
        return $values !== null && $values !== [] && array_is_list($values) ? (object) $values : $values;
    }

    /**
     * @param array<string, mixed> $values
     * @return array<string, mixed>
     */
    private function withoutNulls(array $values): array
    {
        return array_filter($values, static fn (mixed $value): bool => $value !== null);
    }
}
