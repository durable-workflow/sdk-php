<?php

declare(strict_types=1);

namespace DurableWorkflow\Transport;

/** @internal Says what to do about a refused request, next to what the Server or the connection said. */
final class FailureMessage
{
    private const NOT_CONNECTED = '/failed to connect|could(?:n\'t| not) (?:connect|resolve)|connection refused|connection timed out|no route to host|unreachable/i';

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

    /** @param array<string, mixed>|null $body */
    public static function explain(
        string $message,
        int $status,
        ?string $reason,
        bool $connectionFailure,
        string $endpoint,
        string $namespace,
        bool $worker,
        string $path,
        ?array $body,
    ): string {
        // Only a failed connection. A request that timed out or lost its connection may have reached the Server.
        if ($connectionFailure && preg_match(self::NOT_CONNECTED, $message) === 1) {
            $message = trim((string) preg_replace(['/^HTTP request failed: /', '/cURL error \d+: /', '/ \(see https:\S+\)( for \S+)?/'], '', $message));
            $message .= str_ends_with($message, '.') ? '' : '.';

            return "Can't reach the Durable Workflow Server at ".self::displayUrl($endpoint)
                .". Check that it's running and that the address is right. {$message}";
        }
        if ($status === 401) {
            return 'The Durable Workflow Server at '.self::displayUrl($endpoint).' refused the token of this '
                .($worker ? 'worker' : 'client').' request (HTTP 401). Check the '.($worker ? 'workerToken' : 'controlToken')
                .' or token argument of the Client.'.($message === 'Server returned HTTP 401.' ? '' : " The Server said: {$message}");
        }
        if ($reason === 'instance_already_started' && $path === '/workflows') {
            $id = is_string($body['workflow_id'] ?? null) ? $body['workflow_id'] : '';

            return "The workflow ID \"{$id}\" is already in use in namespace \"{$namespace}\". Choose a new ID for a new run. "
                ."To join a run that's still open, pass duplicatePolicy: 'use-existing' (HTTP 409).";
        }
        if ($reason === 'unsupported_signal_contract' || $reason === 'unsupported_update_contract') {
            return 'The Server refused this '.($reason === 'unsupported_signal_contract' ? 'signal' : 'update').", because its declaration in the worker has a "
                .'parameter that the Server cannot check: one with a default value, or with a type other than int, float, string, bool, array or mixed. '
                .'Make the parameter required, and leave out a type like ?int. For optional arguments, declare ...$arguments at the end. '
                ."Then start a new run, because an open one keeps its declaration (HTTP {$status}).";
        }
        if ($reason !== null && $message === "Server returned HTTP {$status}.") {
            return "Server returned HTTP {$status}: {$reason}.";
        }

        return $message;
    }
}
