<?php

declare(strict_types=1);

use DurableWorkflow\Bridge\Laravel\EnvironmentVariables;

// Each setting reads its canonical environment name first, then any alias, then the
// default. An empty value counts as unset. A value written here directly wins.
return [
    // The Server's base URL, including a path if a proxy adds one. Do not append /api.
    // DURABLE_WORKFLOW_RUNTIME_URL is an accepted alias of DURABLE_WORKFLOW_SERVER_URL.
    'runtime_url' => EnvironmentVariables::first(
        env('DURABLE_WORKFLOW_SERVER_URL'),
        env('DURABLE_WORKFLOW_RUNTIME_URL'),
        'http://localhost:8080',
    ),
    // DURABLE_WORKFLOW_RUNTIME_NAMESPACE is an accepted alias of DURABLE_WORKFLOW_NAMESPACE.
    'namespace' => EnvironmentVariables::first(
        env('DURABLE_WORKFLOW_NAMESPACE'),
        env('DURABLE_WORKFLOW_RUNTIME_NAMESPACE'),
        'default',
    ),
    'task_queue' => EnvironmentVariables::first(env('DURABLE_WORKFLOW_TASK_QUEUE'), 'default'),

    // Credentials intentionally are not configuration values. The service provider
    // reads them from the process environment when it constructs each role client,
    // keeping secrets out of the artifact produced by `php artisan config:cache`.
    // The application client reads DURABLE_WORKFLOW_CLIENT_TOKEN and the worker reads
    // DURABLE_WORKFLOW_WORKER_TOKEN. Either falls back to the shared
    // DURABLE_WORKFLOW_AUTH_TOKEN, then to its alias DURABLE_WORKFLOW_TOKEN.

    'discover' => [
        app_path('Workflows'),
        app_path('Activities'),
    ],

    'handlers' => [
        // App\Workflows\OrderWorkflow::class,
        // App\Activities\OrderActivities::class,
    ],

    // Optional application directories to check for attributed classes outside the registry.
    'warn_unregistered_handlers_in' => [],

    'signal_urls' => [
        'enabled' => true,
    ],

    'poll_timeout_seconds' => env('DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS', 5),
    'worker_id' => env('DURABLE_WORKFLOW_WORKER_ID'),

    // Null uses the SDK's 60-second control-request budget. Worker/payload I/O is separate.
    'request_timeout_seconds' => env('DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS'),

    // Null uses the SDK's 60-second worker-request budget (register, heartbeat,
    // complete, fail, deregister). Long polls keep their own wait-based budget.
    'worker_request_timeout_seconds' => env('DURABLE_WORKFLOW_WORKER_REQUEST_TIMEOUT_SECONDS'),

    // Opt in to Avro JSON payloads where the Server advertises them (server#1598).
    // Both role clients and the worker use it; false keeps every payload binary Avro.
    'avro_json' => env('DURABLE_WORKFLOW_AVRO_JSON', false),

    'worker' => [
        // Process-local durable history only; misses/expiry still replay authoritative history.
        'sticky_cache' => [
            'capacity' => 100,
            'ttl_seconds' => 300, // Positive integer, at most 3600 seconds.
        ],
        // Runs each activity in its own process, so that a cancellation can stop one that sends no
        // heartbeat. Needs the pcntl and posix extensions.
        'activity_processes' => env('DURABLE_WORKFLOW_ACTIVITY_PROCESSES', false),
        // With activity processes: how many seconds a stopping worker lets its running activity
        // go on. Then the activity ends and its retry policy applies. Null waits until it ends.
        'shutdown_timeout_seconds' => env('DURABLE_WORKFLOW_SHUTDOWN_TIMEOUT'),
        // How many seconds a running worker goes on while the Server refuses its token (401 or 403).
        // Then it stops with an error. Zero stops at the first refusal.
        'refused_token_timeout' => env('DURABLE_WORKFLOW_REFUSED_TOKEN_TIMEOUT', 300),
        // What to do when changed workflow code gives an activity that already ran other arguments:
        // 'off', 'warn' (log it once) or 'block' (hold the run until you repair it).
        'changed_arguments' => env('DURABLE_WORKFLOW_CHANGED_ARGUMENTS', 'off'),
        // Null uses activity continuation v2 only when the Server negotiates it. True also
        // falls back to v1. False keeps the ordinary activity completion.
        'activity_continuation' => env('DURABLE_WORKFLOW_ACTIVITY_CONTINUATION'),
        // What this worker offers worker sessions, such as 'gpu:nvidia-l4'. A session's
        // activities go only to a worker that lists every one of its requirements.
        'session_capabilities' => [],
        // The most worker sessions the worker holds at once. Null uses the Server's default, 10.
        'max_concurrent_worker_sessions' => null,
        // The staged workflow patches that the code of this worker knows, such as ['shipping-rate'].
        // List a patch in the same deployment that brings its code. Null is for workers without any.
        'supported_patch_ids' => null,
        // Ordered worker interceptors, resolved from the container. The first is outermost.
        'interceptors' => [
            // App\Durable\AuditInterceptor::class,
        ],
    ],
];
