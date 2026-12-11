<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

/**
 * Durable Workflow environment variable names shared by every first-party SDK.
 *
 * Each list starts with the canonical name, followed by its accepted aliases in
 * precedence order. An empty value counts as unset, and explicit configuration
 * always wins over the environment.
 */
final class EnvironmentVariables
{
    public const SERVER_URL = ['DURABLE_WORKFLOW_SERVER_URL', 'DURABLE_WORKFLOW_RUNTIME_URL'];
    public const NAMESPACE = ['DURABLE_WORKFLOW_NAMESPACE', 'DURABLE_WORKFLOW_RUNTIME_NAMESPACE'];
    public const TASK_QUEUE = ['DURABLE_WORKFLOW_TASK_QUEUE'];

    /** Role-specific tokens override the shared token for their role. */
    public const CLIENT_TOKEN = 'DURABLE_WORKFLOW_CLIENT_TOKEN';
    public const WORKER_TOKEN = 'DURABLE_WORKFLOW_WORKER_TOKEN';

    /** The shared token serves both roles: the canonical name, then its alias. */
    public const SHARED_TOKEN = ['DURABLE_WORKFLOW_AUTH_TOKEN', 'DURABLE_WORKFLOW_TOKEN'];

    /**
     * Return the first candidate that is set, treating null and the empty string as unset.
     *
     * Configuration files pass env() lookups in precedence order and end with the
     * default, so the cached configuration keeps the resolved value.
     */
    public static function first(mixed ...$candidates): mixed
    {
        foreach ($candidates as $candidate) {
            if ($candidate !== null && $candidate !== '') {
                return $candidate;
            }
        }

        return null;
    }

    private function __construct()
    {
    }
}
