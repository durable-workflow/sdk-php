<?php

declare(strict_types=1);

return [
    // Server origin or complete Cloud runtime base URI. Do not append /api.
    'runtime_url' => env('DURABLE_WORKFLOW_RUNTIME_URL', 'http://localhost:8080'),
    'namespace' => env('DURABLE_WORKFLOW_NAMESPACE', 'default'),
    'task_queue' => env('DURABLE_WORKFLOW_TASK_QUEUE', 'php-workers'),

    // Credentials intentionally are not configuration values. The service provider
    // reads them from the process environment when it constructs each role client,
    // keeping secrets out of the artifact produced by `php artisan config:cache`.

    'handlers' => [
        // App\Workflows\OrderWorkflow::class,
        // App\Activities\OrderActivities::class,
    ],

    // App-relative PSR-4 directories to check for attributed classes at worker startup.
    'warn_unregistered_handlers_in' => [],

    'poll_timeout_seconds' => 5,

    // Null uses the SDK's 60-second control-request budget. Worker/payload I/O is separate.
    'request_timeout_seconds' => env('DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS'),

    // Null uses the SDK's 60-second worker-request budget (register, heartbeat,
    // complete, fail, deregister). Long polls keep their own wait-based budget.
    'worker_request_timeout_seconds' => env('DURABLE_WORKFLOW_WORKER_REQUEST_TIMEOUT_SECONDS'),

    'worker' => [
        // Process-local durable history only; misses/expiry still replay authoritative history.
        'sticky_cache' => [
            'capacity' => 100,
            'ttl_seconds' => 300, // Positive integer, at most 3600 seconds.
        ],
        // Null uses activity continuation v2 only when the Server negotiates it. True also
        // falls back to v1. False keeps the ordinary activity completion.
        'activity_continuation' => env('DURABLE_WORKFLOW_ACTIVITY_CONTINUATION'),
        // Ordered worker interceptors, resolved from the container. The first is outermost.
        'interceptors' => [
            // App\Durable\AuditInterceptor::class,
        ],
    ],
];
