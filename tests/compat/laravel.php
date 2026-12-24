<?php

declare(strict_types=1);

require $argv[1];
require __DIR__.'/history-cache.php';
require __DIR__.'/run-limits.php';
require __DIR__.'/cooperative-cancellation.php';
require __DIR__.'/execution-telemetry.php';
require __DIR__.'/interceptors.php';
require __DIR__.'/task-faults.php';
require __DIR__.'/laravel-handler-discovery.php';

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Auth\Authentication;
use DurableWorkflow\Bridge\Event\WorkerDiagnosticEvent;
use DurableWorkflow\Bridge\Laravel\DurableWorkflowServiceProvider;
use DurableWorkflow\Bridge\Laravel\Facades\DurableWorkflow as DurableWorkflowFacade;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowOperationsInterface;
use DurableWorkflow\Bridge\Laravel\WorkerFactory;
use DurableWorkflow\Bridge\Laravel\WorkflowStartOptions;
use DurableWorkflow\Client;
use DurableWorkflow\Testing\TestWorkflowHandle;
use DurableWorkflow\Testing\WorkerTestHarness;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowClientInterface;
use Illuminate\Config\Repository;
use Illuminate\Events\Dispatcher;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Facade;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;

final class LaravelGreetingPrefix
{
    public function __construct(public readonly string $value)
    {
    }
}

final class LaravelInjectedApplicationService
{
    public function __construct(
        public readonly LaravelWorkflowClientInterface $workflows,
        public readonly WorkflowClientInterface $client,
    ) {
    }
}

final class LaravelWorkflowState
{
    public int $invocations = 0;
}

final class LaravelGreetingWorkflow
{
    private readonly LaravelWorkflowState $state;
    public static ?LaravelGreetingPrefix $expectedDependency = null;

    public function __construct(private readonly LaravelGreetingPrefix $prefix)
    {
        $this->state = new LaravelWorkflowState();
    }

    /** @return array{primary: string, secondary: string} */
    #[Workflow('laravel.greeting')]
    public function workflow(WorkflowContext $context, string $name): array
    {
        if (++$this->state->invocations !== 1 || $this->prefix !== self::$expectedDependency) {
            throw new RuntimeException('Laravel must reconstruct local nested state and retain the shared dependency identity.');
        }
        if ($this->prefix->value === '') {
            throw new RuntimeException('Laravel did not inject the workflow application dependency.');
        }
        $version = $context->getVersion('laravel-greeting-format', 1, 2);
        if ($version < 1) {
            throw new RuntimeException('Laravel workflow version replay returned an unsupported decision.');
        }

        [$primary, $secondary] = $context->all([
            static fn () => $context->activity('laravel.greet', [$name]),
            $context->deferActivity('laravel.greet', ["{$name} again"]),
        ]);

        return compact('primary', 'secondary');
    }
}

final class LaravelGreetingActivity
{
    public function __construct(private readonly LaravelGreetingPrefix $prefix)
    {
    }

    #[Activity('laravel.greet')]
    public function activity(ActivityContext $context, string $name): string
    {
        return "{$this->prefix->value}, {$name}";
    }
}

final class LaravelTripWorkflow
{
    public function __construct(private readonly LaravelGreetingPrefix $prefix)
    {
    }

    #[Workflow('laravel.compensated-trip')]
    public function workflow(WorkflowContext $context, string $tripId): string
    {
        if ($this->prefix->value === '') {
            throw new RuntimeException('Laravel did not inject the saga workflow dependency.');
        }

        return $context->saga()->run(static function (Saga $saga) use ($context, $tripId): string {
            $flight = $context->activity('laravel.reserve-flight', [$tripId]);
            $saga->addCompensation('laravel.cancel-flight', [$flight]);

            $hotel = $context->activity('laravel.reserve-hotel', [$tripId]);
            $saga->addCompensation('laravel.cancel-hotel', [$hotel]);

            $context->activity('laravel.charge', [$tripId]);

            return 'booked';
        });
    }
}

final class LaravelTripActivities
{
    public function __construct(private readonly LaravelGreetingPrefix $prefix)
    {
    }

    #[Activity('laravel.reserve-flight')]
    public function reserveFlight(ActivityContext $context, string $tripId): string
    {
        return "{$this->prefix->value}:flight:{$tripId}";
    }

    #[Activity('laravel.reserve-hotel')]
    public function reserveHotel(ActivityContext $context, string $tripId): string
    {
        return "{$this->prefix->value}:hotel:{$tripId}";
    }

    #[Activity('laravel.charge')]
    public function charge(ActivityContext $context, string $tripId): string
    {
        return "{$this->prefix->value}:charged:{$tripId}";
    }

    #[Activity('laravel.cancel-flight')]
    public function cancelFlight(ActivityContext $context, string $reservationId): string
    {
        return "{$this->prefix->value}:cancelled:{$reservationId}";
    }

    #[Activity('laravel.cancel-hotel')]
    public function cancelHotel(ActivityContext $context, string $reservationId): string
    {
        return "{$this->prefix->value}:cancelled:{$reservationId}";
    }
}

final class LaravelBridgeLogger extends AbstractLogger
{
    /** @var list<string> */
    public array $messages = [];
    /** @var list<array<string, mixed>> */
    public array $contexts = [];

    public function log($level, string|Stringable $message, array $context = []): void
    {
        $this->messages[] = (string) $message;
        $this->contexts[] = $context;
    }
}

final class LaravelBridgeTransport implements Transport
{
    /** @var list<array{uri: string, body: array<string, mixed>|null}> */
    public array $requests = [];

    /** @param list<array<string, mixed>> $responses */
    public function __construct(private array $responses)
    {
    }

    public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
    {
        if (str_ends_with($uri, '/cluster/info')) {
            return ['version' => '3.77.0'];
        }
        $this->requests[] = ['uri' => $uri, 'body' => $body];

        return array_shift($this->responses);
    }
}

function laravelClientAuthentication(Client $client): Authentication
{
    $property = (new ReflectionClass($client))->getProperty('authentication');
    $authentication = $property->getValue($client);
    if (!$authentication instanceof Authentication) {
        throw new RuntimeException('Laravel role-specific client did not retain authentication.');
    }

    return $authentication;
}

function laravelAuthenticationRejectsRole(Authentication $authentication, bool $workerRequest): bool
{
    try {
        $authentication->headers($workerRequest);
    } catch (InvalidArgumentException) {
        return true;
    }

    return false;
}

/** sdk-php#755: worker.session_capabilities and the session limit reach the Worker; older SDKs have neither. */
function sessionCapabilitySettingsSupported(): bool
{
    return property_exists(DurableWorkflow\Bridge\ServiceConfiguration::class, 'sessionCapabilities');
}

/** @param list<string> $capabilities */
function assertWorkerSessionSettings(DurableWorkflow\Worker $worker, array $capabilities, ?int $limit, string $bridge): void
{
    if (!sessionCapabilitySettingsSupported()) {
        return;
    }
    if ((new ReflectionProperty($worker, 'sessionCapabilities'))->getValue($worker) !== $capabilities
        || (new ReflectionProperty($worker, 'maxConcurrentWorkerSessions'))->getValue($worker) !== $limit) {
        throw new RuntimeException($bridge.' worker session settings did not reach the worker.');
    }
}

/** sdk-php#768: worker.activity_processes reaches the Worker; older SDKs have no such setting. */
function activityProcessesSettingSupported(): bool
{
    return property_exists(DurableWorkflow\Bridge\ServiceConfiguration::class, 'activityProcesses');
}

function assertWorkerActivityProcesses(DurableWorkflow\Worker $worker, bool $expected, string $bridge): void
{
    if (activityProcessesSettingSupported()
        && (new ReflectionProperty($worker, 'activityProcesses'))->getValue($worker) !== $expected) {
        throw new RuntimeException($bridge.' worker.activity_processes did not reach the worker.');
    }
}

/** sdk-php#768: an activity process gets its own connection, and the worker keeps its open transaction. */
function assertInheritedConnectionsAreSetAside(): void
{
    if (!class_exists(DurableWorkflow\Bridge\Laravel\InheritedConnections::class) || !extension_loaded('pdo_sqlite')) {
        return;
    }
    $file = tempnam(sys_get_temp_dir(), 'inherited-');
    $container = new Illuminate\Container\Container();
    $container->instance('config', new Repository(['database' => ['default' => 'file', 'connections' => [
        'file' => ['driver' => 'sqlite', 'database' => $file, 'prefix' => ''],
        'memory' => ['driver' => 'sqlite', 'database' => ':memory:', 'prefix' => ''],
    ]]]));
    $container->singleton('db', static fn ($app): Illuminate\Database\DatabaseManager
        => new Illuminate\Database\DatabaseManager($app, new Illuminate\Database\Connectors\ConnectionFactory($app)));
    $database = $container->make('db');
    $held = $database->connection();
    $held->statement('create table notes (what text)');
    $memory = $database->connection('memory')->getPdo();
    $worker = $held->getPdo();
    $held->beginTransaction();

    (new DurableWorkflow\Bridge\Laravel\InheritedConnections($container))->replace();

    $fresh = $database->connection();
    if ($fresh->getPdo() === $worker || $fresh->transactionLevel() !== 0 || $held->transactionLevel() !== 0
        || $held->getPdo() === $worker || !$worker->inTransaction() || $database->connection('memory')->getPdo() !== $memory) {
        throw new RuntimeException('Laravel did not give the activity process its own database connection.');
    }
    $worker->exec("insert into notes values ('worker')");
    $worker->commit();
    if ($fresh->table('notes')->count() !== 1) {
        throw new RuntimeException("The worker could not commit the transaction it had open.");
    }
    unlink($file);
}

/** server#1435: worker.activity_continuation reaches the Worker; older SDKs have no such setting. */
function activityContinuationSettingSupported(): bool
{
    return property_exists(DurableWorkflow\Bridge\ServiceConfiguration::class, 'activityContinuation');
}

function assertWorkerActivityContinuation(DurableWorkflow\Worker $worker, ?bool $expected, string $bridge): void
{
    if (!activityContinuationSettingSupported()) {
        return;
    }
    $actual = (new ReflectionProperty($worker, 'enableActivityContinuation'))->getValue($worker);
    if ($actual !== $expected) {
        throw new RuntimeException($bridge.' worker.activity_continuation did not reach the worker.');
    }
}

$values = [
    'runtime_url' => 'http://localhost:8080',
    'namespace' => 'default',
    'task_queue' => 'laravel-workers',
    'credentials' => [
        'client_token' => 'configuration-client-decoy',
        'worker_token' => 'configuration-worker-decoy',
    ],
    'handlers' => [
        LaravelGreetingWorkflow::class,
        LaravelGreetingActivity::class,
        LaravelTripWorkflow::class,
        LaravelTripActivities::class,
    ],
    'poll_timeout_seconds' => 5,
    'worker' => ['sticky_cache' => ['capacity' => 1, 'ttl_seconds' => 37], 'interceptors' => [CompatAuditInterceptor::class]]
        + (activityContinuationSettingSupported() ? ['activity_continuation' => false] : [])
        + (sessionCapabilitySettingsSupported()
            ? ['session_capabilities' => ['gpu:nvidia-l4', 'fs:documents'], 'max_concurrent_worker_sessions' => 3] : []),
];
$app = new Application(sys_get_temp_dir().'/durable-workflow-laravel-compat');
if (defined(\DurableWorkflow\Bridge\ServiceConfiguration::class.'::DEFAULT_TASK_QUEUE')) {
    $defaults = require dirname(__DIR__, 2).'/resources/laravel/durable-workflow.php';
    if ($defaults['task_queue'] !== env('DURABLE_WORKFLOW_TASK_QUEUE', 'default')) {
        throw new RuntimeException('Laravel did not use the shared service queue default.');
    }
}
if (class_exists(\DurableWorkflow\Bridge\Laravel\EnvironmentVariables::class)) {
    // Real Laravel env(): canonical beats alias and an empty value counts as unset.
    putenv('DURABLE_WORKFLOW_SERVER_URL=http://canonical.example:8080');
    putenv('DURABLE_WORKFLOW_RUNTIME_URL=http://alias.example:8080');
    putenv('DURABLE_WORKFLOW_NAMESPACE=');
    putenv('DURABLE_WORKFLOW_RUNTIME_NAMESPACE=alias-namespace');
    $resolved = require dirname(__DIR__, 2).'/resources/laravel/durable-workflow.php';
    if ($resolved['runtime_url'] !== 'http://canonical.example:8080' || $resolved['namespace'] !== 'alias-namespace') {
        throw new RuntimeException('Laravel configuration did not resolve canonical names before aliases.');
    }
    putenv('DURABLE_WORKFLOW_RUNTIME_URL');
    putenv('DURABLE_WORKFLOW_NAMESPACE');
    putenv('DURABLE_WORKFLOW_RUNTIME_NAMESPACE');
    // DURABLE_WORKFLOW_SERVER_URL stays set: the explicit runtime_url below must win over it.
}
$app->instance('config', new Repository(['durable-workflow' => $values]));
$app->instance(LaravelGreetingPrefix::class, new LaravelGreetingPrefix('hello from Laravel'));
$app->instance(CompatAuditSink::class, new CompatAuditSink());
LaravelGreetingWorkflow::$expectedDependency = $app->make(LaravelGreetingPrefix::class);
$events = new Dispatcher($app);
$diagnostics = [];
$events->listen(WorkerDiagnosticEvent::class, static function (WorkerDiagnosticEvent $event) use (&$diagnostics): void {
    $diagnostics[] = $event->name;
});
$logger = new LaravelBridgeLogger();
$app->instance(Illuminate\Contracts\Events\Dispatcher::class, $events);
$app->instance(LoggerInterface::class, $logger);
$provider = new DurableWorkflowServiceProvider($app);
$provider->register();

$applicationService = $app->make(LaravelInjectedApplicationService::class);
if (interface_exists(LaravelWorkflowOperationsInterface::class)) {
    $app->make(LaravelWorkflowOperationsInterface::class);
}
if ($app->resolved(Client::class)
    || $app->make(WorkflowClientInterface::class) !== $applicationService->client
    || $applicationService->client instanceof Client
) {
    throw new RuntimeException('Laravel interface injection eagerly resolved the application client.');
}
$registeredClient = $app->make(Client::class);
if ($app->make(\DurableWorkflow\Bridge\ServiceConfiguration::class)->endpoint !== 'http://localhost:8080') {
    throw new RuntimeException('Laravel explicit runtime_url configuration did not win over the environment.');
}
putenv('DURABLE_WORKFLOW_SERVER_URL');
$handle = $applicationService->client->workflowHandle('laravel-interface-probe');
$handleClient = (new ReflectionClass($handle))->getProperty('client')->getValue($handle);
if (!$handleClient instanceof Client || $handleClient !== $registeredClient) {
    throw new RuntimeException('Laravel generic interface did not resolve the registered application client on use.');
}
$applicationService->workflows->handle(LaravelGreetingWorkflow::class, 'laravel-interface-probe');
$factory = $app->make(WorkerFactory::class);
$workerClientProperty = (new ReflectionClass($factory))->getProperty('client');
$workerClient = $workerClientProperty->getValue($factory);
if (!$workerClient instanceof Client) {
    throw new RuntimeException('Laravel worker factory did not receive a client.');
}
$clientAuthentication = laravelClientAuthentication($registeredClient);
$workerAuthentication = laravelClientAuthentication($workerClient);
if (($clientAuthentication->headers(false)['Authorization'] ?? null) !== 'Bearer client-secret'
    || !laravelAuthenticationRejectsRole($clientAuthentication, true)
    || ($workerAuthentication->headers(true)['Authorization'] ?? null) !== 'Bearer worker-secret'
    || !laravelAuthenticationRejectsRole($workerAuthentication, false)
) {
    throw new RuntimeException('Laravel provider did not preserve role-specific client credentials.');
}
$worker = $factory->make();
assertWorkerActivityContinuation($worker, false, 'Laravel');
assertWorkerActivityProcesses($worker, false, 'Laravel default');
if (activityProcessesSettingSupported()) {
    $cooperative = DurableWorkflow\Bridge\ServiceConfiguration::fromArray([
        'endpoint' => 'http://localhost:8080',
        'task_queue' => 'laravel-workers',
        'handlers' => [LaravelGreetingActivity::class],
        'worker' => ['activity_processes' => true],
    ]);
    assertWorkerActivityProcesses(
        (new WorkerFactory($app, $cooperative, $cooperative->workerClient(), $logger))->make(),
        true,
        'Laravel',
    );
}
assertWorkerSessionSettings($worker, ['gpu:nvidia-l4', 'fs:documents'], 3, 'Laravel');
verifyConfiguredInterceptors($worker, $app->make(CompatAuditSink::class));
verifyFrameworkExecutionTelemetry(static function (Client $client, ?\DurableWorkflow\Telemetry\ExecutionTelemetry $telemetry) use ($app): \DurableWorkflow\Worker {
    $configuration = new \DurableWorkflow\Bridge\ServiceConfiguration('https://framework.invalid', 'framework-namespace',
        'framework-queue', [FrameworkTelemetryHandler::class]);

    $worker = (new WorkerFactory($app, $configuration, $client, new LaravelBridgeLogger(), telemetry: $telemetry))->make();
    assertWorkerActivityContinuation($worker, null, 'Laravel default');
    assertWorkerSessionSettings($worker, [], null, 'Laravel default');

    return $worker;
}, static function (\Monolog\Logger $logger): void {
    (new \DurableWorkflow\Bridge\Laravel\LogContext())(new \Illuminate\Log\Logger($logger));
});
$cacheStoppedContext = null;
$cacheEvents = new Dispatcher($app);
$cacheEvents->listen(WorkerDiagnosticEvent::class, static function (WorkerDiagnosticEvent $event) use (&$cacheStoppedContext): void {
    if ($event->name === 'worker.stopped') {
        $cacheStoppedContext = $event->context;
    }
});
$cacheMetrics = verifyConfiguredHistoryCache(static function (Transport $transport) use ($app, $cacheEvents): DurableWorkflow\Worker {
    $configuration = $app->make(DurableWorkflow\Bridge\ServiceConfiguration::class);

    return (new WorkerFactory(
        $app,
        $configuration,
        $configuration->workerClient($transport),
        new LaravelBridgeLogger(),
        $cacheEvents,
    ))->make();
});
if (($cacheStoppedContext['sticky_cache'] ?? null) !== $cacheMetrics) {
    throw new RuntimeException('Laravel stopped event omitted the actual lifetime history-cache counters.');
}
if ($worker->contracts()['workflows'] !== ['laravel.greeting', 'laravel.compensated-trip']
    || $worker->contracts()['activities'] !== [
        'laravel.greet',
        'laravel.reserve-flight',
        'laravel.reserve-hotel',
        'laravel.charge',
        'laravel.cancel-flight',
        'laravel.cancel-hotel',
    ]
) {
    throw new RuntimeException('Laravel container handlers were not registered.');
}
assertInheritedConnectionsAreSetAside();
verifyFrameworkCancellation(
    static fn (DurableWorkflow\Bridge\ServiceConfiguration $configuration, Transport $transport): DurableWorkflow\Worker
        => (new WorkerFactory($app, $configuration, $configuration->workerClient($transport), new LaravelBridgeLogger()))->make(),
    'Laravel',
);
$harness = new WorkerTestHarness($worker);
$harness->assertActivityResult('laravel.greet', 'hello from Laravel, Ada', ['Ada']);
$harness->assertActivityResult(
    'laravel.reserve-flight',
    'hello from Laravel:flight:trip-1',
    ['trip-1'],
);
$codec = $registeredClient->payloadCodec();
$initial = $harness->runWorkflow('laravel.greeting', ['Ada'])->commands;
$parallelCommands = array_values(array_filter(
    $initial,
    static fn (array $command): bool => ($command['type'] ?? null) === 'schedule_activity',
));
if (count($parallelCommands) !== 2
    || array_column($parallelCommands, 'parallel_group_id') !== ['parallel-activities:2:2', 'parallel-activities:2:2']
    || array_column($parallelCommands, 'parallel_group_index') !== [0, 1]
) {
    throw new RuntimeException('Laravel container-resolved workflow did not emit its complete parallel group.');
}
$parallelEntry = static fn (int $index): array => [
    'parallel_group_id' => 'parallel-activities:2:2',
    'parallel_group_kind' => 'activity',
    'parallel_group_base_sequence' => 2,
    'parallel_group_size' => 2,
    'parallel_group_index' => $index,
];
$completed = $harness->runWorkflow('laravel.greeting', ['Ada'], [
    [
        'event_type' => 'VersionMarkerRecorded',
        'payload' => [
            'sequence' => 1,
            'change_id' => 'laravel-greeting-format',
            'version' => 1,
            'min_supported' => 1,
            'max_supported' => 1,
        ],
    ],
    [
        'event_type' => 'ActivityScheduled',
        'payload' => [
            'sequence' => 2,
            'activity_type' => 'laravel.greet',
            ...$parallelEntry(0),
            'parallel_group_path' => [$parallelEntry(0)],
        ],
    ],
    [
        'event_type' => 'ActivityScheduled',
        'payload' => [
            'sequence' => 3,
            'activity_type' => 'laravel.greet',
            ...$parallelEntry(1),
            'parallel_group_path' => [$parallelEntry(1)],
        ],
    ],
    [
        'event_type' => 'ActivityCompleted',
        'payload' => [
            'sequence' => 3,
            'activity_type' => 'laravel.greet',
            'result' => $codec->envelope('hello from Laravel, Ada again'),
            ...$parallelEntry(1),
            'parallel_group_path' => [$parallelEntry(1)],
        ],
    ],
    [
        'event_type' => 'ActivityCompleted',
        'payload' => [
            'sequence' => 2,
            'activity_type' => 'laravel.greet',
            'result' => $codec->envelope('hello from Laravel, Ada'),
            ...$parallelEntry(0),
            'parallel_group_path' => [$parallelEntry(0)],
        ],
    ],
]);
if (($completed->commands[0]['type'] ?? null) !== 'complete_workflow'
    || $codec->decodeEnvelope($completed->commands[0]['result'] ?? []) !== [
        'primary' => 'hello from Laravel, Ada',
        'secondary' => 'hello from Laravel, Ada again',
    ]
) {
    throw new RuntimeException('Laravel container-resolved workflow did not join injected activities in declaration order.');
}
$sagaHistory = [
    [
        'event_type' => 'ActivityCompleted',
        'payload' => [
            'sequence' => 1,
            'activity_type' => 'laravel.reserve-flight',
            'result' => $codec->envelope('flight-1'),
        ],
    ],
    [
        'event_type' => 'ActivityCompleted',
        'payload' => [
            'sequence' => 2,
            'activity_type' => 'laravel.reserve-hotel',
            'result' => $codec->envelope('hotel-1'),
        ],
    ],
    [
        'event_type' => 'ActivityFailed',
        'payload' => [
            'sequence' => 3,
            'activity_type' => 'laravel.charge',
            'message' => 'card declined',
            'exception_type' => 'CardDeclined',
            'non_retryable' => true,
        ],
    ],
];
$hotelCompensation = $harness->runWorkflow('laravel.compensated-trip', ['trip-1'], $sagaHistory)->commands;
$flightCompensation = $harness->runWorkflow('laravel.compensated-trip', ['trip-1'], [
    ...$sagaHistory,
    [
        'event_type' => 'ActivityCompleted',
        'payload' => [
            'sequence' => 4,
            'activity_type' => 'laravel.cancel-hotel',
            'result' => $codec->envelope('cancelled-hotel-1'),
        ],
    ],
])->commands;
if (($hotelCompensation[0]['activity_type'] ?? null) !== 'laravel.cancel-hotel'
    || $codec->decodeEnvelope($hotelCompensation[0]['arguments'] ?? []) !== ['hotel-1']
    || ($flightCompensation[0]['activity_type'] ?? null) !== 'laravel.cancel-flight'
    || $codec->decodeEnvelope($flightCompensation[0]['arguments'] ?? []) !== ['flight-1']
) {
    throw new RuntimeException('Laravel container-resolved saga did not compensate in reverse order.');
}
$worker->requestShutdown();
if ($diagnostics !== ['worker.shutdown_requested']
    || $logger->messages !== ['worker.shutdown_requested']
) {
    throw new RuntimeException('Laravel logging and event diagnostics were not connected.');
}

$readinessDiagnostics = [];
$events->listen(WorkerDiagnosticEvent::class, static function (WorkerDiagnosticEvent $event) use (&$readinessDiagnostics): void {
    $readinessDiagnostics[$event->name] = $event->context;
});
$readinessLogger = new LaravelBridgeLogger();
$readinessFactory = new WorkerFactory(
    $app,
    $app->make(DurableWorkflow\Bridge\ServiceConfiguration::class),
    DurableWorkflow\Bridge\Laravel\ProcessCredentialResolver::workerClient(
        $app->make(DurableWorkflow\Bridge\ServiceConfiguration::class),
        new LaravelBridgeTransport([
            ['registered' => true],
            ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'],
        ]),
    ),
    $readinessLogger,
    $events,
    'worker',
);
$readinessFactory->make()->run(0);
$readiness = $readinessDiagnostics['worker.registered_and_polling'] ?? null;
if ($readiness !== [
    'runtime_host' => 'localhost:8080',
    'namespace' => 'default',
    'task_queue' => 'laravel-workers',
    'workflow_types' => ['laravel.greeting', 'laravel.compensated-trip'],
    'activity_types' => [
        'laravel.greet',
        'laravel.reserve-flight',
        'laravel.reserve-hotel',
        'laravel.charge',
        'laravel.cancel-flight',
        'laravel.cancel-hotel',
    ],
    'credential_role' => 'worker',
] || !in_array('worker.registered_and_polling', $readinessLogger->messages, true)) {
    throw new RuntimeException('Laravel worker readiness did not identify its runtime and registered contracts.');
}

Facade::setFacadeApplication($app);
$fake = DurableWorkflowFacade::fake();
if ($app->make(LaravelWorkflowClientInterface::class) !== $fake
    || $app->make(WorkflowClientInterface::class) !== $fake->workflowClient()
) {
    throw new RuntimeException('Laravel testing fake did not replace both injectable workflow client layers.');
}
$fakeApplicationService = $app->make(LaravelInjectedApplicationService::class);
if ($fakeApplicationService->workflows !== $fake
    || $fakeApplicationService->client !== $fake->workflowClient()
) {
    throw new RuntimeException('Laravel testing fake leaked a network client through interface injection.');
}
$fake->setWorkflowResult('laravel-greeting-1', [
    'primary' => 'hello from Laravel, Ada',
    'secondary' => 'hello from Laravel, Ada again',
]);
$fakeHandle = DurableWorkflowFacade::start(
    LaravelGreetingWorkflow::class,
    ['Ada'],
    workflowId: 'laravel-greeting-1',
);
if ($fakeHandle->result() !== [
    'primary' => 'hello from Laravel, Ada',
    'secondary' => 'hello from Laravel, Ada again',
]) {
    throw new RuntimeException('Laravel testing fake did not return the configured workflow result.');
}
if ($app->make(LaravelWorkflowClientInterface::class)
    ->handle(LaravelGreetingWorkflow::class, 'laravel-greeting-1')
    ->result() !== [
        'primary' => 'hello from Laravel, Ada',
        'secondary' => 'hello from Laravel, Ada again',
    ]
) {
    throw new RuntimeException('Laravel class-shaped workflow handle did not return the configured result.');
}
$fake->assertWorkflowStarted(
    LaravelGreetingWorkflow::class,
    ['Ada'],
    workflowId: 'laravel-greeting-1',
);
$fake->assertResultRequested('laravel-greeting-1');
$fake->setWorkflowResult('laravel-trip-1', [
    'status' => 'compensated',
    'compensations' => ['laravel.cancel-hotel', 'laravel.cancel-flight'],
]);
$fakeSaga = DurableWorkflowFacade::start(
    LaravelTripWorkflow::class,
    ['trip-1'],
    workflowId: 'laravel-trip-1',
);
if (($fakeSaga->result()['status'] ?? null) !== 'compensated') {
    throw new RuntimeException('Laravel fake did not return the configured saga result.');
}
$fake->assertWorkflowStarted(
    LaravelTripWorkflow::class,
    ['trip-1'],
    workflowId: 'laravel-trip-1',
);
$fake->assertResultRequested('laravel-trip-1');
$app->make(LaravelWorkflowClientInterface::class)->start(
    LaravelGreetingWorkflow::class,
    ['Grace'],
    workflowId: 'laravel-greeting-priority',
    options: new WorkflowStartOptions(taskQueue: 'priority-laravel-workers'),
);
$fake->assertWorkflowStarted(
    LaravelGreetingWorkflow::class,
    ['Grace'],
    workflowId: 'laravel-greeting-priority',
    options: new WorkflowStartOptions(taskQueue: 'priority-laravel-workers'),
);

if (interface_exists(LaravelWorkflowOperationsInterface::class)) {
    if ($app->make(LaravelWorkflowOperationsInterface::class) !== $fake) {
        throw new RuntimeException('Laravel testing fake did not replace the workflow operations interface.');
    }
    $id = 'invoice-close';
    $fake->setQueryResult($id, 'status', 'open')->setUpdateResult($id, 'revise', 'revised');
    DurableWorkflowFacade::start('billing.close_invoice', ['invoice-1'], workflowId: $id);
    DurableWorkflowFacade::signal($id, 'approve', ['Grace']);
    /** @var TestWorkflowHandle $selected */
    $selected = DurableWorkflowFacade::workflow($id, 'invoice-run');
    if ($selected->selectedRunId !== 'invoice-run'
        || DurableWorkflowFacade::query($id, 'status') !== 'open'
        || DurableWorkflowFacade::update($id, 'revise', ['new-date']) !== 'revised'
    ) {
        throw new RuntimeException('Laravel facade did not expose ID-addressed operations.');
    }
    DurableWorkflowFacade::cancel($id, 'reopened');
    $fake->assertWorkflowStarted('billing.close_invoice', ['invoice-1'], workflowId: $id);
    $fake->assertSignalSent($id, 'approve', ['Grace']);
    $fake->assertQueryRequested($id, 'status', []);
    $fake->assertUpdateRequested($id, 'revise', ['new-date']);
    $fake->assertCancellationRequested($id, 'reopened');
    // Published SDKs before 3.70.0 have no terminate() here.
    if ((new ReflectionClass($fake))->hasMethod('terminate')) {
        $order = DurableWorkflowFacade::start('billing.close_invoice', workflowId: 'invoice-cleanup');
        if (!$order instanceof DurableWorkflow\CancellableWorkflowHandle) {
            throw new RuntimeException('Laravel facade did not return a handle that can be cancelled.');
        }
        $order->cancel('reopened', cleanupTimeoutSeconds: 60);
        DurableWorkflowFacade::terminate('invoice-stuck', 'stuck');
        $fake->assertCancellationRequested('invoice-cleanup', 'reopened');
        $fake->assertTerminated('invoice-stuck', 'stuck');
    }
}

// The installed compatibility probe also runs against published SDKs that predate the worker ID option.
if ((new ReflectionMethod(WorkerFactory::class, 'make'))->getNumberOfParameters() > 1) {
    $app->make('config')->set('durable-workflow.poll_timeout_seconds', '7');
    $app->forgetInstance(\DurableWorkflow\Bridge\ServiceConfiguration::class);
    $configuration = $app->make(\DurableWorkflow\Bridge\ServiceConfiguration::class);
    foreach ([
        ['durable-workflow:work', [], 'configured-worker', 7],
        ['durable-workflow:worker', ['--worker-id' => 'flag-worker', '--poll-timeout' => '9'], 'flag-worker', 9],
    ] as [$name, $flags, $workerId, $timeout]) {
        $transport = new LaravelBridgeTransport([
            ['registered' => true],
            ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'],
        ]);
        $consoleEvents = new Dispatcher($app);
        $app->instance(WorkerFactory::class, new WorkerFactory(
            $app, $configuration, $configuration->workerClient($transport),
            new LaravelBridgeLogger(), $consoleEvents, workerId: 'configured-worker',
        ));
        $command = new \DurableWorkflow\Bridge\Laravel\WorkerCommand($app, $consoleEvents);
        $artisan = new \Illuminate\Console\Application($app, $consoleEvents, 'compat');
        $artisan->addCommands([$command]);
        $status = $artisan->call($name, $flags);
        if ($status !== 0 || ($transport->requests[0]['body']['worker_id'] ?? null) !== $workerId
            || ($transport->requests[1]['body']['timeout_seconds'] ?? null) !== $timeout) {
            throw new RuntimeException('Laravel Artisan worker did not use the configured or overridden worker options.');
        }
        if ($command->getName() !== 'durable-workflow:work' || ! str_contains($command->getHelp(), 'durable-workflow:worker alias is deprecated')) {
            throw new RuntimeException('Laravel Artisan worker did not advertise the canonical command and deprecated alias.');
        }
    }
    verifyTaskFaultsAreContained('Laravel', static function (TaskFaultTransport $transport) use ($app): void {
        $configuration = \DurableWorkflow\Bridge\ServiceConfiguration::fromArray([
            'endpoint' => 'http://localhost:8080', 'task_queue' => 'laravel-workers',
            'handlers' => [TaskFaultHealthyWorkflow::class, TaskFaultRefusedWorkflow::class, TaskFaultActivities::class],
        ]);
        $events = new Dispatcher($app);
        $app->instance(WorkerFactory::class, new WorkerFactory(
            $app, $configuration, $configuration->workerClient($transport), new LaravelBridgeLogger(), $events));
        $artisan = new \Illuminate\Console\Application($app, $events, 'compat');
        $artisan->addCommands([new \DurableWorkflow\Bridge\Laravel\WorkerCommand($app, $events)]);
        if ($artisan->call('durable-workflow:work', []) !== 0) {
            throw new RuntimeException('The Laravel worker command failed.');
        }
    });
    verifyWorkerCommandRunLimits(static function (Transport $transport, array $flags) use ($app, $configuration): int {
        $events = new Dispatcher($app);
        $app->instance(WorkerFactory::class, new WorkerFactory(
            $app, $configuration, $configuration->workerClient($transport), new LaravelBridgeLogger(), $events));
        $artisan = new \Illuminate\Console\Application($app, $events, 'compat');
        $artisan->addCommands([new \DurableWorkflow\Bridge\Laravel\WorkerCommand($app, $events)]);

        return $artisan->call('durable-workflow:work', $flags);
    }, 'Laravel');
    $app->make('config')->set('durable-workflow.poll_timeout_seconds', '61');
    $app->forgetInstance(\DurableWorkflow\Bridge\ServiceConfiguration::class);
    try {
        $app->make(\DurableWorkflow\Bridge\ServiceConfiguration::class);
        throw new RuntimeException('Laravel accepted an out-of-range poll timeout.');
    } catch (Throwable $error) {
        if (!$error instanceof InvalidArgumentException
            || !str_contains($error->getMessage(), 'DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS')) {
            throw $error;
        }
    }
}

qualifyLaravelHandlerDiscovery($values);
fwrite(STDOUT, 'Laravel bridge compatibility passed.'.PHP_EOL);
