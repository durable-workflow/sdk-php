<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use DurableWorkflow\Bridge\ServiceConfiguration;

/** @internal Safe, role-specific guidance for Laravel runtime failures. */
final class RuntimeDiagnostics
{
    public static function isLoopback(string $endpoint): bool
    {
        $host = parse_url($endpoint, PHP_URL_HOST);

        return is_string($host) && in_array(strtolower($host), ['localhost', '127.0.0.1', '[::1]', '::1'], true);
    }

    /** Exclude URL credentials, query data and fragments from diagnostics. */
    public static function displayUrl(string $endpoint): string
    {
        $parts = parse_url($endpoint);
        if (!is_array($parts) || !isset($parts['scheme'], $parts['host'])) {
            return '(unavailable)';
        }
        $port = isset($parts['port']) ? ':'.$parts['port'] : '';

        return $parts['scheme'].'://'.$parts['host'].$port.($parts['path'] ?? '');
    }

    public static function message(ServiceConfiguration $configuration, string $role, int $status): ?string
    {
        if (!in_array($status, [0, 401, 403], true)) {
            return null;
        }
        $url = self::displayUrl($configuration->endpoint);
        $namespace = $configuration->namespace;
        if ($status === 0) {
            return "Cannot connect to Durable Workflow at {$url} for namespace {$namespace}. "
                .'Start the local runtime with dw server:start-dev or set DURABLE_WORKFLOW_SERVER_URL '
                .'(or its alias DURABLE_WORKFLOW_RUNTIME_URL).';
        }

        $variable = $role === 'worker' ? 'DURABLE_WORKFLOW_WORKER_TOKEN' : 'DURABLE_WORKFLOW_CLIENT_TOKEN';
        $hint = self::isLoopback($configuration->endpoint) ? ' The dw server:start-dev command uses dev-token.' : '';

        return "Durable Workflow authentication failed (HTTP {$status}) for the Laravel {$role} at {$url} "
            ."in namespace {$namespace}. Set {$variable} or verify DURABLE_WORKFLOW_AUTH_TOKEN "
            .'(or its alias DURABLE_WORKFLOW_TOKEN) for a shared credential.'
            .$hint;
    }
}
