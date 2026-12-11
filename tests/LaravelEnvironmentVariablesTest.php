<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\Laravel\EnvironmentVariables;
use DurableWorkflow\Bridge\Laravel\ProcessCredentialResolver;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Tests\Support\FakeTransport;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use PHPUnit\Framework\TestCase;

/** The cross-SDK environment variable rule (durable-workflow/.github#621) in the Laravel bridge. */
final class LaravelEnvironmentVariablesTest extends TestCase
{
    private const NAMES = [
        'DURABLE_WORKFLOW_SERVER_URL', 'DURABLE_WORKFLOW_RUNTIME_URL',
        'DURABLE_WORKFLOW_NAMESPACE', 'DURABLE_WORKFLOW_RUNTIME_NAMESPACE', 'DURABLE_WORKFLOW_TASK_QUEUE',
        'DURABLE_WORKFLOW_AUTH_TOKEN', 'DURABLE_WORKFLOW_TOKEN',
        'DURABLE_WORKFLOW_CLIENT_TOKEN', 'DURABLE_WORKFLOW_WORKER_TOKEN',
        'DURABLE_WORKFLOW_PROCESS_ROLE', 'DURABLE_WORKFLOW_PROCESS_TOKEN',
    ];

    /** @var array<string, string|false> */
    private array $ambient = [];

    protected function setUp(): void
    {
        foreach (self::NAMES as $name) {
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

    public function testCanonicalNamesComeFirstFollowedByAliasesInOrder(): void
    {
        self::assertSame(['DURABLE_WORKFLOW_SERVER_URL', 'DURABLE_WORKFLOW_RUNTIME_URL'], EnvironmentVariables::SERVER_URL);
        self::assertSame(['DURABLE_WORKFLOW_NAMESPACE', 'DURABLE_WORKFLOW_RUNTIME_NAMESPACE'], EnvironmentVariables::NAMESPACE);
        self::assertSame(['DURABLE_WORKFLOW_TASK_QUEUE'], EnvironmentVariables::TASK_QUEUE);
        self::assertSame(['DURABLE_WORKFLOW_AUTH_TOKEN', 'DURABLE_WORKFLOW_TOKEN'], EnvironmentVariables::SHARED_TOKEN);
        self::assertSame('DURABLE_WORKFLOW_CLIENT_TOKEN', EnvironmentVariables::CLIENT_TOKEN);
        self::assertSame('DURABLE_WORKFLOW_WORKER_TOKEN', EnvironmentVariables::WORKER_TOKEN);
    }

    public function testFirstTreatsNullAndEmptyAsUnset(): void
    {
        self::assertSame('canonical', EnvironmentVariables::first('canonical', 'alias', 'default'));
        self::assertSame('alias', EnvironmentVariables::first(null, 'alias', 'default'));
        self::assertSame('alias', EnvironmentVariables::first('', 'alias', 'default'));
        self::assertSame('default', EnvironmentVariables::first('', null, 'default'));
        self::assertNull(EnvironmentVariables::first('', null));
        self::assertSame('0', EnvironmentVariables::first('0', 'alias'));
        self::assertFalse(EnvironmentVariables::first(false, 'alias'));
    }

    /**
     * The published configuration evaluated with Laravel's env() semantics: unset
     * returns the default and an empty value returns the empty string.
     */
    #[RunInSeparateProcess]
    #[PreserveGlobalState(false)]
    public function testPublishedConfigurationResolvesCanonicalNamesThenAliasesThenDefaults(): void
    {
        require_once __DIR__.'/Support/laravel-env-helpers.php';
        $resolve = static function (array $environment): array {
            foreach (self::NAMES as $name) {
                putenv($name);
            }
            foreach ($environment as $name => $value) {
                putenv($name.'='.$value);
            }
            $values = require dirname(__DIR__).'/resources/laravel/durable-workflow.php';

            return [$values['runtime_url'], $values['namespace'], $values['task_queue']];
        };

        self::assertSame(['http://localhost:8080', 'default', 'default'], $resolve([]));
        self::assertSame(['http://canonical:8080', 'canonical-ns', 'canonical-queue'], $resolve([
            'DURABLE_WORKFLOW_SERVER_URL' => 'http://canonical:8080',
            'DURABLE_WORKFLOW_NAMESPACE' => 'canonical-ns',
            'DURABLE_WORKFLOW_TASK_QUEUE' => 'canonical-queue',
        ]));
        self::assertSame(['http://alias:8080', 'alias-ns', 'default'], $resolve([
            'DURABLE_WORKFLOW_RUNTIME_URL' => 'http://alias:8080',
            'DURABLE_WORKFLOW_RUNTIME_NAMESPACE' => 'alias-ns',
        ]));
        // Canonical beats alias when both are set to different values.
        self::assertSame(['http://canonical:8080', 'canonical-ns', 'default'], $resolve([
            'DURABLE_WORKFLOW_SERVER_URL' => 'http://canonical:8080',
            'DURABLE_WORKFLOW_RUNTIME_URL' => 'http://alias:8080',
            'DURABLE_WORKFLOW_NAMESPACE' => 'canonical-ns',
            'DURABLE_WORKFLOW_RUNTIME_NAMESPACE' => 'alias-ns',
        ]));
        // An empty canonical value counts as unset and falls through to the alias.
        self::assertSame(['http://alias:8080', 'alias-ns', 'default'], $resolve([
            'DURABLE_WORKFLOW_SERVER_URL' => '',
            'DURABLE_WORKFLOW_RUNTIME_URL' => 'http://alias:8080',
            'DURABLE_WORKFLOW_NAMESPACE' => '',
            'DURABLE_WORKFLOW_RUNTIME_NAMESPACE' => 'alias-ns',
        ]));
        // Empty everywhere falls through to the default.
        self::assertSame(['http://localhost:8080', 'default', 'default'], $resolve([
            'DURABLE_WORKFLOW_SERVER_URL' => '',
            'DURABLE_WORKFLOW_RUNTIME_URL' => '',
            'DURABLE_WORKFLOW_NAMESPACE' => '',
            'DURABLE_WORKFLOW_RUNTIME_NAMESPACE' => '',
            'DURABLE_WORKFLOW_TASK_QUEUE' => '',
        ]));
    }

    /**
     * @param array<string, string> $environment
     */
    #[DataProvider('tokenEnvironments')]
    public function testRoleTokensResolveRoleSpecificThenSharedThenAlias(
        array $environment,
        string $client,
        string $worker,
        string $workerRole,
    ): void {
        foreach ($environment as $name => $value) {
            putenv($name.'='.$value);
        }
        $configuration = self::configuration();
        $application = new FakeTransport([['version' => '3.33.2']]);
        $workerTransport = new FakeTransport([['registered' => true]]);
        ProcessCredentialResolver::applicationClient($configuration, $application)->clusterInfo();
        ProcessCredentialResolver::workerClient($configuration, $workerTransport)->registerWorker('worker-1', 'default', [], []);

        self::assertSame('Bearer '.$client, $application->requests[0]['headers']['Authorization']);
        self::assertSame('Bearer '.$worker, $workerTransport->requests[0]['headers']['Authorization']);
        self::assertSame($workerRole, ProcessCredentialResolver::workerCredentialRole($configuration));
    }

    /** @return iterable<string, array{array<string, string>, string, string, string}> */
    public static function tokenEnvironments(): iterable
    {
        yield 'canonical shared token serves both roles' => [
            ['DURABLE_WORKFLOW_AUTH_TOKEN' => 'auth'], 'auth', 'auth', 'shared'];
        yield 'shared alias serves both roles' => [
            ['DURABLE_WORKFLOW_TOKEN' => 'legacy'], 'legacy', 'legacy', 'shared'];
        yield 'canonical shared token beats its alias' => [
            ['DURABLE_WORKFLOW_AUTH_TOKEN' => 'auth', 'DURABLE_WORKFLOW_TOKEN' => 'legacy'], 'auth', 'auth', 'shared'];
        yield 'empty canonical shared token falls through to its alias' => [
            ['DURABLE_WORKFLOW_AUTH_TOKEN' => '', 'DURABLE_WORKFLOW_TOKEN' => 'legacy'], 'legacy', 'legacy', 'shared'];
        yield 'scoped tokens alone' => [
            ['DURABLE_WORKFLOW_CLIENT_TOKEN' => 'client', 'DURABLE_WORKFLOW_WORKER_TOKEN' => 'worker'], 'client', 'worker', 'worker'];
        yield 'client token overrides the shared token' => [
            ['DURABLE_WORKFLOW_CLIENT_TOKEN' => 'client', 'DURABLE_WORKFLOW_AUTH_TOKEN' => 'auth'], 'client', 'auth', 'shared'];
        yield 'worker token overrides the shared token' => [
            ['DURABLE_WORKFLOW_WORKER_TOKEN' => 'worker', 'DURABLE_WORKFLOW_AUTH_TOKEN' => 'auth'], 'auth', 'worker', 'worker'];
        yield 'role tokens override the shared alias' => [
            ['DURABLE_WORKFLOW_CLIENT_TOKEN' => 'client', 'DURABLE_WORKFLOW_WORKER_TOKEN' => 'worker',
                'DURABLE_WORKFLOW_TOKEN' => 'legacy'], 'client', 'worker', 'worker'];
        yield 'role tokens override both shared names' => [
            ['DURABLE_WORKFLOW_CLIENT_TOKEN' => 'client', 'DURABLE_WORKFLOW_WORKER_TOKEN' => 'worker',
                'DURABLE_WORKFLOW_AUTH_TOKEN' => 'auth', 'DURABLE_WORKFLOW_TOKEN' => 'legacy'], 'client', 'worker', 'worker'];
        yield 'empty role tokens fall through to the shared token' => [
            ['DURABLE_WORKFLOW_CLIENT_TOKEN' => '', 'DURABLE_WORKFLOW_WORKER_TOKEN' => '',
                'DURABLE_WORKFLOW_AUTH_TOKEN' => 'auth'], 'auth', 'auth', 'shared'];
    }

    public function testRoleTokenOverrideKeepsTheSharedTokenAwayFromThatRole(): void
    {
        putenv('DURABLE_WORKFLOW_CLIENT_TOKEN=client');
        putenv('DURABLE_WORKFLOW_WORKER_TOKEN=worker');
        putenv('DURABLE_WORKFLOW_AUTH_TOKEN=auth');
        $configuration = self::configuration();
        $application = new FakeTransport([]);
        $worker = new FakeTransport([]);

        try {
            ProcessCredentialResolver::applicationClient($configuration, $application)->registerWorker('worker-1', 'default', [], []);
            self::fail('The application client used the shared token for a worker request.');
        } catch (InvalidArgumentException $error) {
            self::assertStringContainsString('worker credential is required', $error->getMessage());
        }
        try {
            ProcessCredentialResolver::workerClient($configuration, $worker)->clusterInfo();
            self::fail('The worker client used the shared token for a control request.');
        } catch (InvalidArgumentException $error) {
            self::assertStringContainsString('control credential is required', $error->getMessage());
        }
        self::assertSame([], $application->requests);
        self::assertSame([], $worker->requests);
    }

    public function testShadowedCredentialAliasIsStillValidated(): void
    {
        putenv('DURABLE_WORKFLOW_AUTH_TOKEN=auth');
        putenv("DURABLE_WORKFLOW_TOKEN=legacy\u{00A0}");

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid static credential setting DURABLE_WORKFLOW_TOKEN.');
        ProcessCredentialResolver::applicationClient(self::configuration(), new FakeTransport([]));
    }

    public function testInvalidCanonicalSharedTokenNamesItsSetting(): void
    {
        putenv("DURABLE_WORKFLOW_AUTH_TOKEN=\u{00A0}auth");

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid static credential setting DURABLE_WORKFLOW_AUTH_TOKEN.');
        ProcessCredentialResolver::workerClient(self::configuration(), new FakeTransport([]));
    }

    public function testProcessHandoffRefusesTheAmbientCanonicalSharedToken(): void
    {
        putenv('DURABLE_WORKFLOW_AUTH_TOKEN=auth');
        putenv('DURABLE_WORKFLOW_PROCESS_ROLE=worker');
        putenv('DURABLE_WORKFLOW_PROCESS_TOKEN=handoff');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('cannot be combined with ambient Durable Workflow credentials');
        ProcessCredentialResolver::workerClient(self::configuration(), new FakeTransport([]));
    }

    public function testCanonicalSharedTokenSuppressesTheLocalDevelopmentCredential(): void
    {
        putenv('DURABLE_WORKFLOW_AUTH_TOKEN=auth');
        $transport = new FakeTransport([['version' => '3.33.2']]);
        $unexpectedFallback = static function (): never {
            self::fail('The canonical shared token was replaced by the development credential.');
        };
        ProcessCredentialResolver::applicationClient(self::configuration('http://localhost:8080'), $transport, 'local',
            $unexpectedFallback)->clusterInfo();

        self::assertSame('Bearer auth', $transport->requests[0]['headers']['Authorization']);
    }

    private static function configuration(string $endpoint = 'https://runtime.example'): ServiceConfiguration
    {
        return ServiceConfiguration::fromArray(['endpoint' => $endpoint, 'namespace' => 'example', 'task_queue' => 'default']);
    }
}
