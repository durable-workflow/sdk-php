<?php

declare(strict_types=1);

namespace DurableWorkflow\Bridge\Laravel;

use Closure;
use DurableWorkflow\Auth\StaticCredential;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\Transport\Transport;
use InvalidArgumentException;

/** Resolves role credentials only when a Laravel client is constructed. */
final class ProcessCredentialResolver
{
    private const SHARED_TOKEN = 'DURABLE_WORKFLOW_TOKEN';
    private const CLIENT_TOKEN = 'DURABLE_WORKFLOW_CLIENT_TOKEN';
    private const WORKER_TOKEN = 'DURABLE_WORKFLOW_WORKER_TOKEN';
    private const PROCESS_ROLE = 'DURABLE_WORKFLOW_PROCESS_ROLE';
    private const PROCESS_TOKEN = 'DURABLE_WORKFLOW_PROCESS_TOKEN';

    public static function applicationClient(
        ServiceConfiguration $configuration,
        ?Transport $transport = null,
        ?string $environment = null,
        ?Closure $onDevelopmentFallback = null,
    ): Client {
        [$token, $clientToken, $workerToken] = self::credentials($configuration, $environment, $onDevelopmentFallback);
        self::assertAuthenticationMode($token, $clientToken, $workerToken);
        if ($token === null && $clientToken === null && $workerToken !== null) {
            throw new InvalidArgumentException(
                'A client credential is required for the Laravel application client. Configure the self-hosted shared token or scoped client token.',
            );
        }

        return (new Client(
            $configuration->endpoint,
            namespace: $configuration->namespace,
            transport: $transport,
            token: $token,
            controlToken: $clientToken,
        ))->withTransportFailureMessage(static fn (int $status): ?string => RuntimeDiagnostics::message($configuration, 'client', $status));
    }

    public static function workerClient(
        ServiceConfiguration $configuration,
        ?Transport $transport = null,
        ?string $environment = null,
        ?Closure $onDevelopmentFallback = null,
    ): Client {
        [$token, $clientToken, $workerToken] = self::credentials($configuration, $environment, $onDevelopmentFallback);
        self::assertAuthenticationMode($token, $clientToken, $workerToken);
        if ($token === null && $workerToken === null && $clientToken !== null) {
            throw new InvalidArgumentException(
                'A worker credential is required for the Laravel worker client. Configure the self-hosted shared token or scoped worker token.',
            );
        }

        return (new Client(
            $configuration->endpoint,
            namespace: $configuration->namespace,
            transport: $transport,
            token: $token,
            workerToken: $workerToken,
        ))->withTransportFailureMessage(static fn (int $status): ?string => RuntimeDiagnostics::message($configuration, 'worker', $status));
    }

    public static function workerCredentialRole(?ServiceConfiguration $configuration = null, ?string $environment = null): string
    {
        [$token, $clientToken, $workerToken] = self::credentials($configuration, $environment);
        self::assertAuthenticationMode($token, $clientToken, $workerToken);

        return $token === null ? 'worker' : 'shared';
    }

    /**
     * @param (\Closure(ServiceConfiguration): void)|null $onDevelopmentFallback
     * @return array{?string, ?string, ?string}
     */
    private static function credentials(
        ?ServiceConfiguration $configuration = null,
        ?string $environment = null,
        ?Closure $onDevelopmentFallback = null,
    ): array {
        $credentials = [
            self::credential(self::SHARED_TOKEN),
            self::credential(self::CLIENT_TOKEN),
            self::credential(self::WORKER_TOKEN),
        ];
        $processRole = self::credential(self::PROCESS_ROLE);
        $processToken = self::credential(self::PROCESS_TOKEN);
        if (($processRole === null) !== ($processToken === null)) {
            throw new InvalidArgumentException(
                'Configure both DURABLE_WORKFLOW_PROCESS_ROLE and DURABLE_WORKFLOW_PROCESS_TOKEN for an explicit Laravel process credential handoff.',
            );
        }
        if ($processRole === null) {
            if ($credentials === [null, null, null] && $environment === 'local'
                && $configuration !== null && RuntimeDiagnostics::isLoopback($configuration->endpoint)) {
                $onDevelopmentFallback?->__invoke($configuration);

                return ['dev-token', null, null];
            }
            return $credentials;
        }
        if (!in_array($processRole, ['client', 'worker'], true)) {
            throw new InvalidArgumentException(
                'DURABLE_WORKFLOW_PROCESS_ROLE must be client or worker.',
            );
        }
        if (array_filter($credentials, static fn (?string $credential): bool => $credential !== null) !== []) {
            throw new InvalidArgumentException(
                'An explicit Laravel process credential handoff cannot be combined with ambient Durable Workflow credentials.',
            );
        }

        return $processRole === 'client'
            ? [null, $processToken, null]
            : [null, null, $processToken];
    }

    private static function credential(string $name): ?string
    {
        $value = getenv($name);
        if ($value === false || $value === '') {
            return null;
        }
        if ($name !== self::PROCESS_ROLE) {
            StaticCredential::assertValid($value, $name);
        }

        return $value;
    }

    private static function assertAuthenticationMode(
        ?string $token,
        ?string $clientToken,
        ?string $workerToken,
    ): void {
        if ($token !== null && ($clientToken !== null || $workerToken !== null)) {
            throw new InvalidArgumentException(
                'Configure either the self-hosted shared Durable Workflow token or scoped client and worker tokens, not both.',
            );
        }
    }

    private function __construct()
    {
    }
}
