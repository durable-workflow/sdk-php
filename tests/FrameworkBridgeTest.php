<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\FrameworkRuntimeException;
use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Bridge\Symfony\InheritedConnections;
use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker\ChangedArguments;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunInSeparateProcess;
use PHPUnit\Framework\TestCase;

final class FrameworkBridgeTest extends TestCase
{
    public function testServiceConfigurationSupportsCloudScopedCredentials(): void
    {
        $configuration = ServiceConfiguration::fromArray([
            'endpoint' => 'https://cloud.example/runtime/acme',
            'namespace' => 'orders',
            'task_queue' => 'orders-php',
            'credentials' => [
                'control_token' => 'control-secret',
                'worker_token' => 'worker-secret',
            ],
            'handlers' => [BridgeFixtureHandler::class],
            'poll_timeout_seconds' => 12,
        ]);

        self::assertSame('https://cloud.example/runtime/acme', $configuration->endpoint);
        self::assertSame('orders', $configuration->namespace);
        self::assertSame('orders-php', $configuration->taskQueue);
        self::assertSame(12, $configuration->pollTimeoutSeconds);
        self::assertSame('priority-orders', $configuration->taskQueue('priority-orders'));
        self::assertSame('orders', $configuration->client()->namespace);
    }

    public function testHistoryCacheConfigurationKeepsDefaultsAndAcceptsTheTtlCeiling(): void
    {
        $values = ['endpoint' => 'https://server.example', 'task_queue' => 'php-workers'];
        $defaults = ServiceConfiguration::fromArray($values);
        self::assertSame(100, $defaults->stickyCacheCapacity);
        self::assertSame(300, $defaults->stickyCacheTtlSeconds);

        $configured = ServiceConfiguration::fromArray($values + [
            'worker' => ['sticky_cache' => ['capacity' => 7, 'ttl_seconds' => 3600]],
        ]);
        self::assertSame(7, $configured->stickyCacheCapacity);
        self::assertSame(3600, $configured->stickyCacheTtlSeconds);
    }

    /** server#1435: framework workers can keep the ordinary activity completion. */
    public function testActivityContinuationSettingDefaultsToNegotiatedAndAcceptsAnExplicitChoice(): void
    {
        $values = ['endpoint' => 'https://server.example', 'task_queue' => 'php-workers'];
        self::assertNull(ServiceConfiguration::fromArray($values)->activityContinuation);
        self::assertNull(ServiceConfiguration::fromArray($values + ['worker' => ['activity_continuation' => null]])->activityContinuation);
        self::assertFalse(ServiceConfiguration::fromArray($values + ['worker' => ['activity_continuation' => false]])->activityContinuation);
        self::assertTrue(ServiceConfiguration::fromArray($values + ['worker' => ['activity_continuation' => true]])->activityContinuation);
    }

    /** sdk-php#768 */
    public function testActivitiesRunInTheWorkerUntilActivityProcessesAreTurnedOn(): void
    {
        $values = ['endpoint' => 'https://server.example', 'task_queue' => 'php-workers'];
        self::assertFalse(ServiceConfiguration::fromArray($values)->activityProcesses);
        self::assertTrue(ServiceConfiguration::fromArray($values + ['worker' => ['activity_processes' => true]])->activityProcesses);
        self::assertNull(ServiceConfiguration::fromArray($values)->supportedPatchIds);
        self::assertSame([], ServiceConfiguration::fromArray($values + ['worker' => ['supported_patch_ids' => []]])->supportedPatchIds);
        self::assertSame(['rate'], ServiceConfiguration::fromArray($values + ['worker' => ['supported_patch_ids' => ['rate']]])->supportedPatchIds);
    }

    /** sdk-php#831 */
    public function testAStoppingWorkerWaitsForItsActivityUnlessALimitIsSet(): void
    {
        $values = ['endpoint' => 'https://server.example', 'task_queue' => 'php-workers'];
        self::assertNull(ServiceConfiguration::fromArray($values)->shutdownTimeoutSeconds);
        foreach ([0, 30, 2.5, '30'] as $seconds) {
            self::assertSame((float) $seconds, ServiceConfiguration::fromArray($values + ['worker' => ['shutdown_timeout_seconds' => $seconds]])->shutdownTimeoutSeconds);
        }
    }

    /** .github#879 */
    public function testAWorkerComparesNoArgumentsUnlessSetOtherwise(): void
    {
        $values = ['endpoint' => 'https://server.example', 'task_queue' => 'php-workers'];
        self::assertSame(ChangedArguments::Off, ServiceConfiguration::fromArray($values)->changedArguments);
        foreach (['' => ChangedArguments::Off, 'warn' => ChangedArguments::Warn, 'block' => ChangedArguments::Block] as $setting => $expected) {
            self::assertSame($expected, ServiceConfiguration::fromArray($values + ['worker' => ['changed_arguments' => $setting]])->changedArguments);
        }
    }

    /** .github#911 */
    public function testAWorkerGoesOnForFiveMinutesWithARefusedTokenUnlessSetOtherwise(): void
    {
        $values = ['endpoint' => 'https://server.example', 'task_queue' => 'php-workers'];
        self::assertSame(300.0, ServiceConfiguration::fromArray($values)->refusedTokenTimeout);
        self::assertSame(300.0, ServiceConfiguration::fromArray($values + ['worker' => ['refused_token_timeout' => '']])->refusedTokenTimeout);
        foreach ([0, 30, 2.5, '30'] as $seconds) {
            self::assertSame((float) $seconds, ServiceConfiguration::fromArray($values + ['worker' => ['refused_token_timeout' => $seconds]])->refusedTokenTimeout);
        }
    }

    public function testAnActivityProcessSetsDoctrinesInheritedConnectionsAside(): void
    {
        $connection = static fn (bool $connected, array $params): object => new class($connected, $params) {
            public int $closed = 0;
            public ?object $native;

            /** @param array<string, mixed> $params */
            public function __construct(private readonly bool $connected, private readonly array $params)
            {
                $this->native = new \stdClass();
            }

            public function isConnected(): bool
            {
                return $this->connected;
            }

            /** @return array<string, mixed> */
            public function getParams(): array
            {
                return $this->params;
            }

            public function getNativeConnection(): object
            {
                return $this->native ?? throw new \LogicException('Must not connect.');
            }

            public function close(): void
            {
                ++$this->closed;
                $this->native = null;
            }
        };
        [$open, $unused, $memory] = [$connection(true, []), $connection(false, []), $connection(true, ['memory' => true])];
        $handle = \WeakReference::create($open->native);
        InheritedConnections::replace(new class([$open, $unused, $memory]) {
            /** @param list<object> $connections */
            public function __construct(private readonly array $connections)
            {
            }

            /** @return list<object> */
            public function getConnections(): array
            {
                return $this->connections;
            }
        });
        self::assertSame([1, 0, 0], [$open->closed, $unused->closed, $memory->closed]);
        self::assertNotNull($handle->get(), 'Destroying the handle would close the connection for the worker too.');
    }

    public function testRoleSpecificClientsCannotSendTheOppositeScopedCredential(): void
    {
        $configuration = ServiceConfiguration::fromArray([
            'endpoint' => 'https://cloud.example/runtime/acme',
            'namespace' => 'orders',
            'task_queue' => 'orders-php',
            'credentials' => [
                'control_token' => 'control-secret',
                'worker_token' => 'worker-secret',
            ],
        ]);
        $controlTransport = new FakeTransport([[], []]);
        $workerTransport = new FakeTransport([
            ['registered' => true],
            [
                'worker_id' => 'worker-1',
                'outcome' => 'deregistered',
                'recovered_workflow_task_count' => 0,
            ],
        ]);
        $controlClient = $configuration->controlClient($controlTransport);
        $workerClient = $configuration->workerClient($workerTransport);

        $controlClient->health();
        $controlClient->deregisterWorker('operator-worker');
        $workerClient->registerWorker('worker-1', 'orders-php', [], []);
        $deregistration = $workerClient->deregisterWorkerRegistration('worker-1');

        self::assertSame('Bearer control-secret', $controlTransport->requests[0]['headers']['Authorization']);
        self::assertSame('Bearer control-secret', $controlTransport->requests[1]['headers']['Authorization']);
        self::assertSame(
            'https://cloud.example/runtime/acme/api/workers/operator-worker',
            $controlTransport->requests[1]['uri'],
        );
        self::assertSame(
            '2',
            $controlTransport->requests[1]['headers']['X-Durable-Workflow-Control-Plane-Version'],
        );
        self::assertSame('Bearer worker-secret', $workerTransport->requests[0]['headers']['Authorization']);
        self::assertSame('Bearer worker-secret', $workerTransport->requests[1]['headers']['Authorization']);
        self::assertSame(
            'https://cloud.example/runtime/acme/api/worker/registrations/worker-1',
            $workerTransport->requests[1]['uri'],
        );
        self::assertSame(
            '1.20',
            $workerTransport->requests[1]['headers']['X-Durable-Workflow-Protocol-Version'],
        );
        self::assertSame([
            'worker_id' => 'worker-1',
            'outcome' => 'deregistered',
            'recovered_workflow_task_count' => 0,
        ], $deregistration);

        try {
            $controlClient->registerWorker('worker-2', 'orders-php', [], []);
            self::fail('The control client accepted a worker-plane request.');
        } catch (InvalidArgumentException $exception) {
            self::assertStringContainsString('worker credential is required', $exception->getMessage());
        }
        try {
            $workerClient->health();
            self::fail('The worker client accepted a control-plane request.');
        } catch (InvalidArgumentException $exception) {
            self::assertStringContainsString('control credential is required', $exception->getMessage());
        }
        try {
            $controlClient->deregisterWorkerRegistration('worker-2');
            self::fail('The control client accepted worker registration cleanup.');
        } catch (InvalidArgumentException $exception) {
            self::assertStringContainsString('worker credential is required', $exception->getMessage());
        }
        try {
            $workerClient->deregisterWorker('operator-worker');
            self::fail('The worker client accepted operator worker removal.');
        } catch (InvalidArgumentException $exception) {
            self::assertStringContainsString('control credential is required', $exception->getMessage());
        }

        self::assertCount(2, $controlTransport->requests);
        self::assertCount(2, $workerTransport->requests);
    }

    public function testSharedTokenAuthorizesBothRoleSpecificClients(): void
    {
        $configuration = ServiceConfiguration::fromArray([
            'endpoint' => 'http://localhost:8080',
            'namespace' => 'default',
            'task_queue' => 'php-workers',
            'credentials' => ['token' => 'shared-secret'],
        ]);
        $controlTransport = new FakeTransport([[]]);
        $workerTransport = new FakeTransport([['registered' => true]]);

        $configuration->controlClient($controlTransport)->health();
        $configuration->workerClient($workerTransport)->registerWorker('worker-1', 'php-workers', [], []);

        self::assertSame('Bearer shared-secret', $controlTransport->requests[0]['headers']['Authorization']);
        self::assertSame('Bearer shared-secret', $workerTransport->requests[0]['headers']['Authorization']);
    }

    public function testRoleSpecificClientConstructionFailsClosedWithoutItsCredential(): void
    {
        $controlOnly = ServiceConfiguration::fromArray([
            'endpoint' => 'https://cloud.example/runtime/acme',
            'namespace' => 'orders',
            'task_queue' => 'orders-php',
            'credentials' => ['control_token' => 'control-secret'],
        ]);
        $workerOnly = ServiceConfiguration::fromArray([
            'endpoint' => 'https://cloud.example/runtime/acme',
            'namespace' => 'orders',
            'task_queue' => 'orders-php',
            'credentials' => ['worker_token' => 'worker-secret'],
        ]);
        $controlTransport = new FakeTransport([[]]);
        $workerTransport = new FakeTransport([['registered' => true]]);

        $controlOnly->controlClient($controlTransport)->health();
        $workerOnly->workerClient($workerTransport)->registerWorker('worker-1', 'orders-php', [], []);

        self::assertSame('Bearer control-secret', $controlTransport->requests[0]['headers']['Authorization']);
        self::assertSame('Bearer worker-secret', $workerTransport->requests[0]['headers']['Authorization']);

        try {
            $controlOnly->workerClient();
            self::fail('The worker client was constructed without a worker credential.');
        } catch (InvalidArgumentException $exception) {
            self::assertStringContainsString('worker credential is required', $exception->getMessage());
        }
        try {
            $workerOnly->controlClient();
            self::fail('The application client was constructed without a control credential.');
        } catch (InvalidArgumentException $exception) {
            self::assertStringContainsString('control credential is required', $exception->getMessage());
        }
    }

    /** @param array<string, mixed> $values */
    #[DataProvider('invalidConfiguration')]
    public function testInvalidConfigurationIsActionable(array $values, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage($message);

        ServiceConfiguration::fromArray(array_merge([
            'endpoint' => 'http://localhost:8080',
            'namespace' => 'default',
            'task_queue' => 'php-workers',
            'handlers' => [BridgeFixtureHandler::class],
        ], $values));
    }

    /** @return iterable<string, array{array<string, mixed>, string}> */
    public static function invalidConfiguration(): iterable
    {
        yield 'missing endpoint' => [['endpoint' => ''], 'endpoint is required'];
        yield 'relative endpoint' => [['endpoint' => '/server'], 'absolute http:// or https://'];
        yield 'sdk api suffix' => [['endpoint' => 'https://cloud.example/api'], 'omit the SDK-owned /api suffix'];
        yield 'empty namespace' => [['namespace' => ''], 'namespace must be non-empty'];
        yield 'empty queue' => [['task_queue' => ''], 'task queue must be non-empty'];
        yield 'mixed credentials' => [[
            'credentials' => ['token' => 'shared', 'worker_token' => 'worker'],
        ], 'either the shared Durable Workflow token or scoped'];
        yield 'invalid timeout' => [['poll_timeout_seconds' => 61], 'between 0 and 60'];
        yield 'invalid worker settings' => [['worker' => 'cache'], 'worker settings must be an array'];
        yield 'null worker settings' => [['worker' => null], 'worker settings must be an array'];
        yield 'invalid cache settings' => [[
            'worker' => ['sticky_cache' => false],
        ], 'worker.sticky_cache settings must be an array'];
        foreach (['capacity', 'ttl_seconds'] as $key) {
            foreach (['100', 1.5, true, null] as $index => $value) {
                yield "non-integer cache {$key} {$index}" => [[
                    'worker' => ['sticky_cache' => [$key => $value]],
                ], "worker.sticky_cache.{$key} must be an integer"];
            }
        }
        foreach ([0, -1] as $value) {
            yield "invalid cache capacity {$value}" => [[
                'worker' => ['sticky_cache' => ['capacity' => $value]],
            ], 'worker.sticky_cache.capacity must be a positive integer'];
            yield "invalid cache ttl {$value}" => [[
                'worker' => ['sticky_cache' => ['ttl_seconds' => $value]],
            ], 'worker.sticky_cache.ttl_seconds must be between 1 and 3600'];
        }
        yield 'oversized cache ttl' => [[
            'worker' => ['sticky_cache' => ['ttl_seconds' => 3601]],
        ], 'worker.sticky_cache.ttl_seconds must be between 1 and 3600'];
        foreach (['false', 0, 1, []] as $index => $value) {
            yield "non-boolean activity continuation {$index}" => [[
                'worker' => ['activity_continuation' => $value],
            ], 'worker.activity_continuation must be true, false or null'];
        }
        foreach (['true', 1, []] as $index => $value) {
            yield "non-boolean activity processes {$index}" => [[
                'worker' => ['activity_processes' => $value],
            ], 'worker.activity_processes must be true or false'];
        }
        foreach ([-1, 'soon', true, []] as $index => $value) {
            yield "invalid shutdown timeout {$index}" => [[
                'worker' => ['shutdown_timeout_seconds' => $value],
            ], 'worker.shutdown_timeout_seconds must be zero or more seconds, or null'];
        }
        foreach (['rate', ['rate' => true], [1], [null]] as $index => $value) {
            yield "invalid supported patch IDs {$index}" => [[
                'worker' => ['supported_patch_ids' => $value],
            ], 'worker.supported_patch_ids must be a list of strings, or null'];
        }
        foreach ([-1, 'soon', true, []] as $index => $value) {
            yield "invalid refused token timeout {$index}" => [[
                'worker' => ['refused_token_timeout' => $value],
            ], 'worker.refused_token_timeout must be zero or more seconds'];
        }
        foreach (['maybe', true, 1] as $index => $value) {
            yield "invalid changed arguments {$index}" => [[
                'worker' => ['changed_arguments' => $value],
            ], "worker.changed_arguments must be 'off', 'warn' or 'block'"];
        }
        yield 'invalid handlers' => [['handlers' => ['']], 'Each Durable Workflow handler'];
        yield 'duplicate handlers' => [[
            'handlers' => [BridgeFixtureHandler::class, BridgeFixtureHandler::class],
        ], 'configured more than once'];
    }

    #[DataProvider('runtimeFailures')]
    public function testRuntimeFailuresProvideFrameworkConsoleRemediation(
        ServerException $failure,
        string $message,
    ): void {
        self::assertStringContainsString($message, FrameworkRuntimeException::fromThrowable($failure)->getMessage());
    }

    /** @return iterable<string, array{ServerException, string}> */
    public static function runtimeFailures(): iterable
    {
        yield 'unreachable' => [new ServerException('connection refused', 0), 'runtime is unreachable'];
        yield 'authentication' => [new ServerException('denied', 401), 'authentication failed'];
        yield 'contract' => [new ServerException('mismatch', 409, 'worker_protocol_mismatch'), 'contract is incompatible'];
    }

    public function testComposerMetadataAdvertisesOptionalSupportedFrameworks(): void
    {
        $manifest = json_decode(
            (string) file_get_contents(dirname(__DIR__).'/composer.json'),
            true,
            512,
            JSON_THROW_ON_ERROR,
        );

        self::assertSame(
            ['DurableWorkflow\\Bridge\\Laravel\\DurableWorkflowServiceProvider'],
            $manifest['extra']['laravel']['providers'],
        );
        self::assertSame(
            '^12.77.0|^13.46.0',
            $manifest['extra']['durable-workflow']['frameworks']['laravel'],
        );
        self::assertSame('^6.4|^7.0|^8.0', $manifest['extra']['durable-workflow']['frameworks']['symfony']);
        self::assertArrayHasKey('symfony/console', $manifest['suggest']);
        self::assertArrayNotHasKey('laravel/framework', $manifest['require']);
        self::assertArrayNotHasKey('symfony/framework-bundle', $manifest['require']);
        self::assertArrayNotHasKey('symfony/console', $manifest['require']);
    }

    #[RunInSeparateProcess]
    #[PreserveGlobalState(false)]
    public function testPlainPhpClientDoesNotLoadFrameworkBridgeFiles(): void
    {
        new Client('http://localhost:8080');

        $bridgeFiles = array_values(array_filter(
            get_included_files(),
            static fn (string $file): bool => str_contains($file, '/src/Bridge/Laravel/')
                || str_contains($file, '/src/Bridge/Symfony/'),
        ));

        self::assertSame([], $bridgeFiles);
    }

    public function testPublishedLaravelConfigurationKeepsCredentialsOutOfConfiguration(): void
    {
        $configuration = (string) file_get_contents(
            dirname(__DIR__).'/resources/laravel/durable-workflow.php',
        );

        foreach ([
            'DURABLE_WORKFLOW_AUTH_TOKEN',
            'DURABLE_WORKFLOW_TOKEN',
            'DURABLE_WORKFLOW_CLIENT_TOKEN',
            'DURABLE_WORKFLOW_CONTROL_TOKEN',
            'DURABLE_WORKFLOW_WORKER_TOKEN',
        ] as $environmentVariable) {
            self::assertStringNotContainsString("env('{$environmentVariable}'", $configuration);
        }
        self::assertStringContainsString("env('DURABLE_WORKFLOW_SERVER_URL'", $configuration);
        self::assertStringContainsString("env('DURABLE_WORKFLOW_RUNTIME_URL'", $configuration);
        self::assertStringContainsString("env('DURABLE_WORKFLOW_NAMESPACE'", $configuration);
        self::assertStringContainsString("env('DURABLE_WORKFLOW_RUNTIME_NAMESPACE'", $configuration);
        self::assertStringContainsString("env('DURABLE_WORKFLOW_TASK_QUEUE'", $configuration);
        self::assertStringContainsString("'activity_continuation' => env('DURABLE_WORKFLOW_ACTIVITY_CONTINUATION')", $configuration);
        self::assertStringContainsString("'refused_token_timeout' => env('DURABLE_WORKFLOW_REFUSED_TOKEN_TIMEOUT', 300)", $configuration);
        self::assertStringContainsString("'shutdown_timeout_seconds' => env('DURABLE_WORKFLOW_SHUTDOWN_TIMEOUT')", $configuration);
        self::assertStringContainsString("'activity_processes' => env('DURABLE_WORKFLOW_ACTIVITY_PROCESSES', false)", $configuration);
        self::assertStringNotContainsString('DURABLE_WORKFLOW_ENDPOINT', $configuration);
        self::assertStringNotContainsString("'credentials' =>", $configuration);
    }
}

final class BridgeFixtureHandler
{
}
