<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\Laravel\ProcessCredentialResolver;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class LaravelRuntimeCredentialsTest extends TestCase
{
    /** @var array<string, string|false> */
    private array $ambient = [];

    protected function setUp(): void
    {
        foreach (['DURABLE_WORKFLOW_AUTH_TOKEN', 'DURABLE_WORKFLOW_TOKEN', 'DURABLE_WORKFLOW_CLIENT_TOKEN', 'DURABLE_WORKFLOW_WORKER_TOKEN',
            'DURABLE_WORKFLOW_PROCESS_ROLE', 'DURABLE_WORKFLOW_PROCESS_TOKEN'] as $name) {
            $this->ambient[$name] = getenv($name);
            putenv($name);
        }
    }

    protected function tearDown(): void
    {
        foreach ($this->ambient as $name => $value) {
            putenv($value === false ? $name : $name.'='.$value);
        }
    }

    #[DataProvider('runtimeLocations')]
    public function testDevelopmentCredentialAppliesToBothRolesOnlyOnLocalLoopback(string $url, string $environment, bool $eligible): void
    {
        $configuration = self::configuration($url);
        $fallbacks = 0;
        $report = static function (ServiceConfiguration $configuration) use (&$fallbacks): void {
            ++$fallbacks;
        };
        $application = new FakeTransport([['version' => '3.33.2']]);
        $worker = new FakeTransport([['registered' => true]]);
        ProcessCredentialResolver::applicationClient($configuration, $application, $environment, $report)->clusterInfo();
        ProcessCredentialResolver::workerClient($configuration, $worker, $environment, $report)->registerWorker('worker-1', 'default', [], []);

        foreach ([$application, $worker] as $transport) {
            self::assertSame($eligible ? 'Bearer dev-token' : null, $transport->requests[0]['headers']['Authorization'] ?? null);
        }
        self::assertSame($eligible ? 2 : 0, $fallbacks);
        self::assertSame($eligible ? 'shared' : 'worker', ProcessCredentialResolver::workerCredentialRole($configuration, $environment));
    }

    public static function runtimeLocations(): iterable
    {
        yield 'localhost' => ['http://localhost:8080', 'local', true];
        yield 'IPv4 loopback' => ['http://127.0.0.1:8080', 'local', true];
        yield 'IPv6 loopback' => ['http://[::1]:8080', 'local', true];
        yield 'production loopback' => ['http://localhost:8080', 'production', false];
        yield 'remote local environment' => ['https://runtime.example', 'local', false];
        yield 'loopback lookalike' => ['https://127.0.0.1.example', 'local', false];
    }

    public function testRoleCredentialsTakePrecedenceOverTheLocalDefault(): void
    {
        putenv('DURABLE_WORKFLOW_CLIENT_TOKEN=fixture-client');
        putenv('DURABLE_WORKFLOW_WORKER_TOKEN=fixture-worker');
        $configuration = self::configuration('http://localhost:8080');
        $unexpectedFallback = static function (): never {
            self::fail('Explicit credentials were replaced by the development credential.');
        };
        $application = new FakeTransport([['version' => '3.33.2']]);
        $worker = new FakeTransport([['registered' => true]]);
        ProcessCredentialResolver::applicationClient($configuration, $application, 'local', $unexpectedFallback)->clusterInfo();
        ProcessCredentialResolver::workerClient($configuration, $worker, 'local', $unexpectedFallback)->registerWorker('worker-1', 'default', [], []);

        self::assertSame('Bearer fixture-client', $application->requests[0]['headers']['Authorization']);
        self::assertSame('Bearer fixture-worker', $worker->requests[0]['headers']['Authorization']);
    }

    public function testFirstClientAuthenticationErrorNamesItsEnvironmentVariable(): void
    {
        $configuration = self::configuration('http://127.0.0.1:8080');
        $client = ProcessCredentialResolver::applicationClient($configuration, new FakeTransport([
            new TransportException('Unauthorized', 401, ['reason' => 'unauthorized']),
        ]));

        try {
            $client->clusterInfo();
            self::fail('The unauthorized first call must throw.');
        } catch (ServerException $error) {
            self::assertSame(401, $error->status);
            self::assertSame('unauthorized', $error->reason);
            self::assertStringContainsString('http://127.0.0.1:8080', $error->getMessage());
            self::assertStringContainsString('namespace example', $error->getMessage());
            self::assertStringContainsString('DURABLE_WORKFLOW_CLIENT_TOKEN', $error->getMessage());
            self::assertStringContainsString('DURABLE_WORKFLOW_AUTH_TOKEN', $error->getMessage());
            self::assertStringContainsString('dw server:start-dev command uses dev-token', $error->getMessage());
        }
    }

    public function testRegistrationErrorNamesItsRoleAndOmitsEndpointCredentials(): void
    {
        $configuration = self::configuration('https://fixture-owner:fixture-value@runtime.example/namespace?extra=fixture-data');
        $worker = ProcessCredentialResolver::workerClient($configuration, new FakeTransport([new TransportException('Forbidden', 403)]));

        try {
            $worker->registerWorker('worker-1', 'default', [], []);
            self::fail('The forbidden registration must throw.');
        } catch (ServerException $error) {
            self::assertSame(403, $error->status);
            self::assertStringContainsString('https://runtime.example/namespace', $error->getMessage());
            self::assertStringContainsString('namespace example', $error->getMessage());
            self::assertStringContainsString('DURABLE_WORKFLOW_WORKER_TOKEN', $error->getMessage());
            self::assertStringNotContainsString('fixture-', $error->getMessage());
            self::assertStringNotContainsString('dev-token', $error->getMessage());
        }
    }

    public function testConnectionFailureNamesTheRuntimeAndSetupOptions(): void
    {
        $configuration = self::configuration('http://localhost:8081');
        $client = ProcessCredentialResolver::applicationClient($configuration, new FakeTransport([
            new TransportException('Connection refused', transientConnectionFailure: true),
        ]));

        try {
            $client->clusterInfo();
            self::fail('The failed connection must throw.');
        } catch (ServerException $error) {
            self::assertTrue($error->isTransientConnectionFailure());
            self::assertStringContainsString('http://localhost:8081', $error->getMessage());
            self::assertStringContainsString('dw server:start-dev', $error->getMessage());
            self::assertStringContainsString('DURABLE_WORKFLOW_SERVER_URL', $error->getMessage());
            self::assertStringContainsString('DURABLE_WORKFLOW_RUNTIME_URL', $error->getMessage());
        }
    }

    private static function configuration(string $endpoint): ServiceConfiguration
    {
        return ServiceConfiguration::fromArray(['endpoint' => $endpoint, 'namespace' => 'example', 'task_queue' => 'default']);
    }
}
