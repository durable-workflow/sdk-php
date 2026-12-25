<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge;

use DurableWorkflow\Auth\StaticCredential;
use DurableWorkflow\Client;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker\ChangedArguments;
use DurableWorkflow\Worker\StickyWorkflowCache;
use InvalidArgumentException;

/** Validated service-mode settings shared by the optional framework bridges. */
final class ServiceConfiguration
{
    public const DEFAULT_TASK_QUEUE = 'default';

    /**
     * @param list<string> $handlers
     * @param list<string> $interceptors ordered worker interceptor service names
     * @param bool|null $activityContinuation the Worker's enableActivityContinuation; only false turns it off
     * @param bool $avroJson both role clients' Avro JSON payload opt-in (server#1598); false keeps binary Avro
     * @param list<string> $sessionCapabilities the Worker's sessionCapabilities: what it offers worker sessions
     * @param int|null $maxConcurrentWorkerSessions the Worker's session limit; null sends Native's default, 10
     * @param bool $activityProcesses the Worker's activityProcesses; needs PHP on the command line of a Unix system, with pcntl and posix
     * @param float|null $shutdownTimeoutSeconds the Worker's shutdownTimeoutSeconds; null lets a running activity finish
     * @param float $refusedTokenTimeout the Worker's refusedTokenTimeout: how long it goes on while its token is refused
     * @param ChangedArguments $changedArguments the Worker's changedArguments: what it does when a replayed activity gets other arguments
     * @param list<string>|null $supportedPatchIds the Worker's supportedPatchIds: the staged patches that its workflows know
     */
    public function __construct(
        public readonly string $endpoint,
        public readonly string $namespace,
        public readonly string $taskQueue,
        public readonly array $handlers,
        public readonly ?string $token = null,
        public readonly ?string $controlToken = null,
        public readonly ?string $workerToken = null,
        public readonly int $pollTimeoutSeconds = 5,
        public readonly int $stickyCacheCapacity = 100,
        public readonly int $stickyCacheTtlSeconds = 300,
        public readonly ?float $requestTimeoutSeconds = null,
        public readonly ?float $workerRequestTimeoutSeconds = null,
        public readonly array $interceptors = [],
        public readonly ?bool $activityContinuation = null,
        public readonly bool $avroJson = false,
        public readonly array $sessionCapabilities = [],
        public readonly ?int $maxConcurrentWorkerSessions = null,
        public readonly bool $activityProcesses = false,
        public readonly ?float $shutdownTimeoutSeconds = null,
        public readonly float $refusedTokenTimeout = 300.0,
        public readonly ChangedArguments $changedArguments = ChangedArguments::Off,
        public readonly ?array $supportedPatchIds = null,
    ) {
        foreach (['token' => $this->token, 'control_token' => $this->controlToken, 'worker_token' => $this->workerToken] as $setting => $value) {
            StaticCredential::assertValid($value, 'credentials.'.$setting);
        }
        $this->validate();
    }

    /** @param array<string, mixed> $values */
    public static function fromArray(array $values): self
    {
        $credentials = $values['credentials'] ?? [];
        if (!is_array($credentials)) {
            throw new InvalidArgumentException(
                'Durable Workflow credentials must be an array containing token, control_token, or worker_token.',
            );
        }

        $handlers = $values['handlers'] ?? [];
        if (!is_array($handlers) || !array_is_list($handlers)) {
            throw new InvalidArgumentException('Durable Workflow handlers must be a list of service class names.');
        }

        $worker = array_key_exists('worker', $values) ? $values['worker'] : [];
        if (!is_array($worker)) {
            throw new InvalidArgumentException('Durable Workflow worker settings must be an array.');
        }
        $stickyCache = array_key_exists('sticky_cache', $worker) ? $worker['sticky_cache'] : [];
        $interceptors = array_key_exists('interceptors', $worker) ? $worker['interceptors'] : [];
        if (!is_array($interceptors) || !array_is_list($interceptors)) {
            throw new InvalidArgumentException('Durable Workflow worker.interceptors must be a list of service class names.');
        }
        if (!is_array($stickyCache)) {
            throw new InvalidArgumentException('Durable Workflow worker.sticky_cache settings must be an array.');
        }
        $activityContinuation = $worker['activity_continuation'] ?? null;
        if ($activityContinuation !== null && !is_bool($activityContinuation)) {
            throw new InvalidArgumentException('Durable Workflow worker.activity_continuation must be true, false or null.');
        }

        $sessionCapabilities = $worker['session_capabilities'] ?? [];
        if (!is_array($sessionCapabilities) || !array_is_list($sessionCapabilities)
            || array_filter($sessionCapabilities, static fn (mixed $capability): bool => !is_string($capability)) !== []) {
            throw new InvalidArgumentException('Durable Workflow worker.session_capabilities must be a list of strings.');
        }
        $sessionLimit = $worker['max_concurrent_worker_sessions'] ?? null;
        if ($sessionLimit !== null && (!is_int($sessionLimit) || $sessionLimit < 1)) {
            throw new InvalidArgumentException('Durable Workflow worker.max_concurrent_worker_sessions must be a positive integer or null.');
        }

        $activityProcesses = $worker['activity_processes'] ?? false;
        if (!is_bool($activityProcesses)) {
            throw new InvalidArgumentException('Durable Workflow worker.activity_processes must be true or false.');
        }

        $shutdownTimeout = $worker['shutdown_timeout_seconds'] ?? null;
        if ($shutdownTimeout === '') {
            $shutdownTimeout = null; // An empty environment variable counts as unset.
        } elseif (is_string($shutdownTimeout) && is_numeric($shutdownTimeout)) {
            $shutdownTimeout = (float) $shutdownTimeout;
        }
        if ($shutdownTimeout !== null && ((!is_int($shutdownTimeout) && !is_float($shutdownTimeout)) || !($shutdownTimeout >= 0))) {
            throw new InvalidArgumentException('Durable Workflow worker.shutdown_timeout_seconds must be zero or more seconds, or null.');
        }

        $refusedTokenTimeout = $worker['refused_token_timeout'] ?? 300;
        if ($refusedTokenTimeout === '') {
            $refusedTokenTimeout = 300; // An empty environment variable counts as unset.
        } elseif (is_string($refusedTokenTimeout) && is_numeric($refusedTokenTimeout)) {
            $refusedTokenTimeout = (float) $refusedTokenTimeout;
        }
        if ((!is_int($refusedTokenTimeout) && !is_float($refusedTokenTimeout)) || !($refusedTokenTimeout >= 0)) {
            throw new InvalidArgumentException('Durable Workflow worker.refused_token_timeout must be zero or more seconds.');
        }

        $changedArguments = $worker['changed_arguments'] ?? '';
        if (!$changedArguments instanceof ChangedArguments) {
            // An empty environment variable counts as unset.
            $changedArguments = is_string($changedArguments)
                ? ($changedArguments === '' ? ChangedArguments::Off : ChangedArguments::tryFrom($changedArguments)) : null;
        }
        if ($changedArguments === null) {
            throw new InvalidArgumentException("Durable Workflow worker.changed_arguments must be 'off', 'warn' or 'block'.");
        }

        $supportedPatchIds = $worker['supported_patch_ids'] ?? null;
        if ($supportedPatchIds !== null && (!is_array($supportedPatchIds) || !array_is_list($supportedPatchIds)
            || array_filter($supportedPatchIds, static fn (mixed $id): bool => !is_string($id)) !== [])) {
            throw new InvalidArgumentException('Durable Workflow worker.supported_patch_ids must be a list of strings, or null.');
        }

        $avroJson = $values['avro_json'] ?? false;
        if (!is_bool($avroJson)) {
            throw new InvalidArgumentException('Durable Workflow avro_json must be true or false.');
        }

        return new self(
            self::string($values, 'endpoint'),
            self::string($values, 'namespace', 'default'),
            self::string($values, 'task_queue'),
            self::handlers($handlers),
            self::nullableString($credentials, 'token'),
            self::nullableString($credentials, 'control_token'),
            self::nullableString($credentials, 'worker_token'),
            self::integer($values, 'poll_timeout_seconds', 5),
            self::cacheInteger($stickyCache, 'capacity', 100),
            self::cacheInteger($stickyCache, 'ttl_seconds', 300),
            self::requestTimeout($values),
            self::requestTimeout($values, 'worker_request_timeout_seconds'),
            self::interceptors($interceptors),
            $activityContinuation,
            $avroJson,
            $sessionCapabilities,
            $sessionLimit,
            $activityProcesses,
            $shutdownTimeout === null ? null : (float) $shutdownTimeout,
            (float) $refusedTokenTimeout,
            $changedArguments,
            $supportedPatchIds,
        );
    }

    /** Build the application-facing client without access to a scoped worker credential. */
    public function client(?Transport $transport = null): Client
    {
        return $this->controlClient($transport);
    }

    /** Build the application-facing client without access to a scoped worker credential. */
    public function controlClient(?Transport $transport = null): Client
    {
        if ($this->token === null && $this->controlToken === null && $this->workerToken !== null) {
            throw new InvalidArgumentException(
                'A control credential is required for the application client. Configure the shared token or scoped control token.',
            );
        }

        return new Client(
            $this->endpoint,
            namespace: $this->namespace,
            transport: $transport,
            token: $this->token,
            controlToken: $this->controlToken,
            requestTimeoutSeconds: $this->requestTimeoutSeconds,
            workerRequestTimeoutSeconds: $this->workerRequestTimeoutSeconds,
            avroJson: $this->avroJson,
        );
    }

    /** Build the worker client without access to a scoped control credential. */
    public function workerClient(?Transport $transport = null): Client
    {
        if ($this->token === null && $this->workerToken === null && $this->controlToken !== null) {
            throw new InvalidArgumentException(
                'A worker credential is required for the worker client. Configure the shared token or scoped worker token.',
            );
        }

        return new Client(
            $this->endpoint,
            namespace: $this->namespace,
            transport: $transport,
            token: $this->token,
            workerToken: $this->workerToken,
            workerRequestTimeoutSeconds: $this->workerRequestTimeoutSeconds,
            avroJson: $this->avroJson,
        );
    }

    public function taskQueue(?string $override = null): string
    {
        if ($override === null) {
            return $this->taskQueue;
        }
        if ($override === '' || trim($override) !== $override) {
            throw new InvalidArgumentException(
                'The Durable Workflow task queue override must be non-empty without surrounding whitespace.',
            );
        }

        return $override;
    }

    public static function assertWorkerExtensions(): void
    {
        if (!function_exists('pcntl_async_signals') || !function_exists('pcntl_signal')) {
            throw new FrameworkRuntimeException(
                'The Durable Workflow console worker requires ext-pcntl for graceful SIGINT and SIGTERM handling. Install or enable ext-pcntl for the worker PHP runtime.',
            );
        }
    }

    private function validate(): void
    {
        if ($this->endpoint === '') {
            throw new InvalidArgumentException(
                'Durable Workflow endpoint is required. Set it to the base URL of the Server.',
            );
        }
        if (trim($this->endpoint) !== $this->endpoint) {
            throw new InvalidArgumentException('Durable Workflow endpoint must not contain surrounding whitespace.');
        }
        $parts = parse_url($this->endpoint);
        if (!is_array($parts)
            || !in_array($parts['scheme'] ?? null, ['http', 'https'], true)
            || !isset($parts['host'])
        ) {
            throw new InvalidArgumentException(
                'Durable Workflow endpoint must be an absolute http:// or https:// Server URL.',
            );
        }
        if (str_ends_with(rtrim((string) ($parts['path'] ?? ''), '/'), '/api')) {
            throw new InvalidArgumentException(
                'Durable Workflow endpoint must omit the SDK-owned /api suffix; use the base URL of the Server.',
            );
        }
        foreach (['namespace' => $this->namespace, 'task queue' => $this->taskQueue] as $name => $value) {
            if ($value === '' || trim($value) !== $value) {
                throw new InvalidArgumentException(
                    "Durable Workflow {$name} must be non-empty without surrounding whitespace.",
                );
            }
        }
        if ($this->token !== null && ($this->controlToken !== null || $this->workerToken !== null)) {
            throw new InvalidArgumentException(
                'Configure either the shared Durable Workflow token or scoped control and worker tokens, not both.',
            );
        }
        if ($this->pollTimeoutSeconds < 0 || $this->pollTimeoutSeconds > 60) {
            throw new InvalidArgumentException('Durable Workflow poll_timeout_seconds must be between 0 and 60.');
        }
        foreach (['request_timeout_seconds' => $this->requestTimeoutSeconds,
            'worker_request_timeout_seconds' => $this->workerRequestTimeoutSeconds] as $key => $seconds) {
            if ($seconds !== null && (!is_finite($seconds) || $seconds < 0.001 || $seconds > intdiv(PHP_INT_MAX, 1000))) {
                throw new InvalidArgumentException("Durable Workflow {$key} must be a finite positive duration with millisecond precision.");
            }
        }
        if ($this->stickyCacheCapacity < 1) {
            throw new InvalidArgumentException('Durable Workflow worker.sticky_cache.capacity must be a positive integer.');
        }
        if ($this->stickyCacheTtlSeconds < 1 || $this->stickyCacheTtlSeconds > StickyWorkflowCache::MAX_TTL_SECONDS) {
            throw new InvalidArgumentException('Durable Workflow worker.sticky_cache.ttl_seconds must be between 1 and 3600.');
        }
    }

    /** @param array<string, mixed> $values */
    private static function string(array $values, string $key, ?string $default = null): string
    {
        $value = $values[$key] ?? $default;
        if (!is_string($value)) {
            throw new InvalidArgumentException("Durable Workflow {$key} must be a string.");
        }

        return $value;
    }

    /** @param array<string, mixed> $values */
    private static function nullableString(array $values, string $key): ?string
    {
        $value = $values[$key] ?? null;
        if ($value === null || $value === '') {
            return null;
        }
        if (!is_string($value)) {
            throw new InvalidArgumentException("Durable Workflow credential {$key} must be a string or null.");
        }

        return $value;
    }

    /** @param array<string, mixed> $values */
    private static function integer(array $values, string $key, int $default): int
    {
        $value = $values[$key] ?? $default;
        if (!is_int($value)) {
            throw new InvalidArgumentException("Durable Workflow {$key} must be an integer.");
        }

        return $value;
    }

    /** @param array<string, mixed> $values */
    private static function requestTimeout(array $values, string $key = 'request_timeout_seconds'): ?float
    {
        $value = $values[$key] ?? null;
        if ($value === null) {
            return null;
        }
        if ((!is_int($value) && !is_float($value) && !is_string($value)) || !is_numeric($value)) {
            throw new InvalidArgumentException("Durable Workflow {$key} must be a number or null.");
        }

        return (float) $value;
    }

    /** @param array<string, mixed> $values */
    private static function cacheInteger(array $values, string $key, int $default): int
    {
        $value = array_key_exists($key, $values) ? $values[$key] : $default;
        if (!is_int($value)) {
            throw new InvalidArgumentException("Durable Workflow worker.sticky_cache.{$key} must be an integer.");
        }

        return $value;
    }

    /**
     * @param list<mixed> $handlers
     * @return list<string>
     */
    private static function handlers(array $handlers): array
    {
        $seen = [];
        foreach ($handlers as $handler) {
            if (!is_string($handler) || $handler === '' || trim($handler) !== $handler) {
                throw new InvalidArgumentException(
                    'Each Durable Workflow handler must be a non-empty service class name without surrounding whitespace.',
                );
            }
            if (isset($seen[$handler])) {
                throw new InvalidArgumentException("Durable Workflow handler {$handler} is configured more than once.");
            }
            $seen[$handler] = true;
        }

        return $handlers;
    }

    /**
     * @param list<mixed> $interceptors
     * @return list<string>
     */
    private static function interceptors(array $interceptors): array
    {
        $seen = [];
        foreach ($interceptors as $interceptor) {
            if (!is_string($interceptor) || $interceptor === '' || trim($interceptor) !== $interceptor) {
                throw new InvalidArgumentException(
                    'Each Durable Workflow worker interceptor must be a non-empty service class name without surrounding whitespace.',
                );
            }
            if (isset($seen[$interceptor])) {
                throw new InvalidArgumentException("Durable Workflow worker interceptor {$interceptor} is configured more than once.");
            }
            $seen[$interceptor] = true;
        }

        return $interceptors;
    }
}
