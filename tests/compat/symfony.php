<?php

declare(strict_types=1);

require $argv[1];
require __DIR__.'/history-cache.php';
require __DIR__.'/run-limits.php';
require __DIR__.'/cooperative-cancellation.php';
require __DIR__.'/execution-telemetry.php';
require __DIR__.'/interceptors.php';
require __DIR__.'/task-faults.php';

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Query;
use DurableWorkflow\Attribute\Update;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Auth\Authentication;
use DurableWorkflow\Bridge\Event\WorkerDiagnosticEvent;
use DurableWorkflow\Bridge\Symfony\DependencyInjection\DurableWorkflowExtension;
use DurableWorkflow\Bridge\Symfony\DurableWorkflowBundle;
use DurableWorkflow\Bridge\Symfony\Testing\InteractsWithDurableWorkflow;
use DurableWorkflow\Bridge\Symfony\WorkerFactory;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Testing\WorkerTestHarness;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\Worker\WorkflowFactory;
use DurableWorkflow\WorkflowClientInterface;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Contracts\EventDispatcher\EventDispatcherInterface;

final class SymfonyGreetingDependency
{
}

final class SymfonyWorkflowState
{
    public int $invocations = 0;
}

final class SymfonyGreetingHandler
{
    private readonly SymfonyWorkflowState $state;
    public static ?SymfonyGreetingDependency $expectedDependency = null;

    public function __construct(public readonly SymfonyGreetingDependency $dependency)
    {
        $this->state = new SymfonyWorkflowState();
    }

    #[Workflow('symfony.greeting')]
    public function workflow(WorkflowContext $context, string $name): string
    {
        if (++$this->state->invocations !== 1 || $this->dependency !== self::$expectedDependency) {
            throw new RuntimeException('Symfony must reconstruct local nested state and retain the shared dependency identity.');
        }
        return $context->activity('symfony.greet', [$name]);
    }

    #[Query('state')]
    public function state(QueryContext $context): int
    {
        return $this->state->invocations;
    }

    #[Update('increment')]
    public function increment(QueryContext $context): int
    {
        return ++$this->state->invocations;
    }

    #[Activity('symfony.greet')]
    public function activity(ActivityContext $context, string $name): string
    {
        return "hello, {$name}";
    }
}

final class SymfonyBridgeLogger extends AbstractLogger
{
    /** @var list<string> */
    public array $messages = [];

    public function log($level, string|Stringable $message, array $context = []): void
    {
        $this->messages[] = (string) $message;
    }
}

function symfonyClientAuthentication(Client $client): Authentication
{
    $property = (new ReflectionClass($client))->getProperty('authentication');
    $authentication = $property->getValue($client);
    if (!$authentication instanceof Authentication) {
        throw new RuntimeException('Symfony role-specific client did not retain authentication.');
    }

    return $authentication;
}

function symfonyAuthenticationRejectsRole(Authentication $authentication, bool $workerRequest): bool
{
    try {
        $authentication->headers($workerRequest);
    } catch (InvalidArgumentException) {
        return true;
    }

    return false;
}

final class SymfonyBridgeTestingContainer
{
    public ?object $workflowClient = null;

    public function set(string $id, object $service): void
    {
        if ($id === WorkflowClientInterface::class) {
            $this->workflowClient = $service;
        }
    }
}

final class SymfonyBridgeKernelTest
{
    use InteractsWithDurableWorkflow;

    public static SymfonyBridgeTestingContainer $container;

    public static function getContainer(): SymfonyBridgeTestingContainer
    {
        return self::$container;
    }

    public function fake(): WorkflowClientFake
    {
        return $this->fakeDurableWorkflow();
    }
}

$logger = new SymfonyBridgeLogger();
$events = new EventDispatcher();
$diagnostics = [];
$events->addListener('worker.shutdown_requested', static function (WorkerDiagnosticEvent $event) use (&$diagnostics): void {
    $diagnostics[] = $event->name;
});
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

/** sdk-php#768: worker.cooperative_cancellation reaches the Worker; older SDKs have no such setting. */
function cooperativeCancellationSettingSupported(): bool
{
    return property_exists(DurableWorkflow\Bridge\ServiceConfiguration::class, 'cooperativeCancellation');
}

function assertWorkerCooperativeCancellation(DurableWorkflow\Worker $worker, bool $expected, string $bridge): void
{
    if (cooperativeCancellationSettingSupported()
        && (new ReflectionProperty($worker, 'enableCooperativeCancellation'))->getValue($worker) !== $expected) {
        throw new RuntimeException($bridge.' worker.cooperative_cancellation did not reach the worker.');
    }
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

if (defined(\DurableWorkflow\Bridge\ServiceConfiguration::class.'::DEFAULT_TASK_QUEUE')) {
    $config = new \DurableWorkflow\Bridge\Symfony\DependencyInjection\Configuration();
    $processor = new \Symfony\Component\Config\Definition\Processor();
    if ($processor->processConfiguration($config, [[]])['task_queue'] !== 'default'
        || $processor->processConfiguration($config, [['task_queue' => 'php-workers']])['task_queue'] !== 'php-workers') {
        throw new RuntimeException('Symfony did not retain the shared default and explicit queue settings.');
    }
}

$container = new ContainerBuilder();
$container->register(SymfonyGreetingDependency::class, SymfonyGreetingDependency::class)->setPublic(true);
$container->register(CompatAuditSink::class, CompatAuditSink::class)->setPublic(true);
$container->register(LoggerInterface::class)->setSynthetic(true)->setPublic(true);
$container->register(EventDispatcherInterface::class)->setSynthetic(true)->setPublic(true);
$bundle = new DurableWorkflowBundle();
$bundle->build($container);
$extension = new DurableWorkflowExtension();
$extension->load([[
    'endpoint' => 'http://localhost:8080',
    'namespace' => 'default',
    'task_queue' => 'symfony-workers',
    'worker' => ['sticky_cache' => ['capacity' => 1, 'ttl_seconds' => 37], 'interceptors' => [CompatAuditInterceptor::class]]
        + (activityContinuationSettingSupported() ? ['activity_continuation' => false] : [])
        + (cooperativeCancellationSettingSupported() ? ['cooperative_cancellation' => true] : [])
        + (sessionCapabilitySettingsSupported()
            ? ['session_capabilities' => ['gpu:nvidia-l4', 'fs:documents'], 'max_concurrent_worker_sessions' => 3] : []),
    'credentials' => [
        'control_token' => 'control-secret',
        'worker_token' => 'worker-secret',
    ],
]], $container);
$container->register(SymfonyGreetingHandler::class, SymfonyGreetingHandler::class)
    ->setAutowired(true)
    ->setAutoconfigured(true);
$container->compile();
$container->set(LoggerInterface::class, $logger);
$container->set(EventDispatcherInterface::class, $events);
SymfonyGreetingHandler::$expectedDependency = $container->get(SymfonyGreetingDependency::class);

$bundleExtension = $bundle->getContainerExtension();
if (!$bundleExtension instanceof DurableWorkflowExtension || !trait_exists(InteractsWithDurableWorkflow::class)) {
    throw new RuntimeException('Symfony Bundle or testing helper could not be discovered.');
}
$testingContainer = new SymfonyBridgeTestingContainer();
SymfonyBridgeKernelTest::$container = $testingContainer;
$testingFake = (new SymfonyBridgeKernelTest())->fake();
if ($testingContainer->workflowClient !== $testingFake) {
    throw new RuntimeException('Symfony testing helper did not replace the workflow client.');
}

$registeredClient = $container->get(Client::class);
if (!$registeredClient instanceof Client || $container->get(WorkflowClientInterface::class) !== $registeredClient) {
    throw new RuntimeException('Symfony extension did not register autowired client services.');
}
$factory = $container->get(WorkerFactory::class);
if (!$factory instanceof WorkerFactory) {
    throw new RuntimeException('Symfony extension did not register the worker factory.');
}
$workerClientProperty = (new ReflectionClass($factory))->getProperty('client');
$workerClient = $workerClientProperty->getValue($factory);
if (!$workerClient instanceof Client) {
    throw new RuntimeException('Symfony worker factory did not receive a client.');
}
$controlAuthentication = symfonyClientAuthentication($registeredClient);
$workerAuthentication = symfonyClientAuthentication($workerClient);
if (($controlAuthentication->headers(false)['Authorization'] ?? null) !== 'Bearer control-secret'
    || !symfonyAuthenticationRejectsRole($controlAuthentication, true)
    || ($workerAuthentication->headers(true)['Authorization'] ?? null) !== 'Bearer worker-secret'
    || !symfonyAuthenticationRejectsRole($workerAuthentication, false)
) {
    throw new RuntimeException('Symfony extension did not preserve role-specific client credentials.');
}
$worker = $factory->make();
assertWorkerActivityContinuation($worker, false, 'Symfony');
assertWorkerCooperativeCancellation($worker, true, 'Symfony');
assertWorkerSessionSettings($worker, ['gpu:nvidia-l4', 'fs:documents'], 3, 'Symfony');
verifyConfiguredInterceptors($worker, $container->get(CompatAuditSink::class));
verifyFrameworkExecutionTelemetry(static function (Client $client, ?\DurableWorkflow\Telemetry\ExecutionTelemetry $telemetry): \DurableWorkflow\Worker {
    $configuration = new \DurableWorkflow\Bridge\ServiceConfiguration('https://framework.invalid', 'framework-namespace',
        'framework-queue', [FrameworkTelemetryHandler::class]);

    $worker = (new WorkerFactory($configuration, $client, [new FrameworkTelemetryHandler()], telemetry: $telemetry))->make();
    assertWorkerActivityContinuation($worker, null, 'Symfony default');
    assertWorkerSessionSettings($worker, [], null, 'Symfony default');

    return $worker;
});
$cacheStoppedContext = null;
$cacheEvents = new EventDispatcher();
$cacheEvents->addListener('worker.stopped', static function (WorkerDiagnosticEvent $event) use (&$cacheStoppedContext): void {
    $cacheStoppedContext = $event->context;
});
$cacheMetrics = verifyConfiguredHistoryCache(static function (Transport $transport) use ($cacheEvents): DurableWorkflow\Worker {
    $configuration = DurableWorkflow\Bridge\ServiceConfiguration::fromArray([
        'endpoint' => 'http://localhost:8080',
        'task_queue' => 'symfony-workers',
        'worker' => ['sticky_cache' => ['capacity' => 1, 'ttl_seconds' => 37]],
    ]);
    $dependency = new SymfonyGreetingDependency();

    return (new WorkerFactory(
        $configuration,
        $configuration->workerClient($transport),
        [new WorkflowFactory(static fn (): SymfonyGreetingHandler => new SymfonyGreetingHandler($dependency))],
        events: $cacheEvents,
    ))->make();
});
if (($cacheStoppedContext['sticky_cache'] ?? null) !== $cacheMetrics) {
    throw new RuntimeException('Symfony stopped event omitted the actual lifetime history-cache counters.');
}
if ($worker->contracts()['workflows'] !== ['symfony.greeting']
    || $worker->contracts()['activities'] !== ['symfony.greet']
) {
    throw new RuntimeException('Symfony autowired handlers were not registered.');
}
verifyFrameworkCooperativeCancellation(
    static fn (DurableWorkflow\Bridge\ServiceConfiguration $configuration, Transport $transport): DurableWorkflow\Worker
        => (new WorkerFactory($configuration, $configuration->workerClient($transport), [new WorkflowFactory(static fn (): CompatCancelledWorkflow => new CompatCancelledWorkflow())]))->make(),
    'Symfony',
);
$harness = new WorkerTestHarness($worker);
$codec = new AvroPayloadCodec();
$history = [
    ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 1, 'activity_type' => 'symfony.greet']],
    ['event_type' => 'ActivityCompleted', 'payload' => ['sequence' => 1, 'activity_type' => 'symfony.greet', 'result' => $codec->envelope('hello, Ada')]],
];
foreach (['workflow-a', 'workflow-b', 'workflow-a'] as $id) {
    $result = $harness->runWorkflow('symfony.greeting', ['Ada'], $history, ['workflow_id' => $id, 'run_id' => $id.'-run']);
    if ($codec->decodeEnvelope($result->commands[0]['result'] ?? null) !== 'hello, Ada') {
        throw new RuntimeException('Symfony replay did not preserve the recorded result across workflow instances.');
    }
}
if ($harness->runQuery('symfony.greeting', 'state') !== 0
    || $harness->runUpdate('symfony.greeting', 'increment') !== 1
    || $harness->runQuery('symfony.greeting', 'state') !== 0) {
    throw new RuntimeException('Symfony queries and updates shared workflow execution state.');
}
$worker->requestShutdown();
if ($diagnostics !== ['worker.shutdown_requested']
    || $logger->messages !== ['worker.shutdown_requested']
) {
    throw new RuntimeException('Symfony logging and event diagnostics were not connected.');
}

verifyTaskFaultsAreContained('Symfony', static function (TaskFaultTransport $transport): void {
    $configuration = DurableWorkflow\Bridge\ServiceConfiguration::fromArray([
        'endpoint' => 'http://localhost:8080', 'task_queue' => 'symfony-workers',
    ]);
    (new WorkerFactory($configuration, $configuration->workerClient($transport), [
        new WorkflowFactory(static fn (): TaskFaultHealthyWorkflow => new TaskFaultHealthyWorkflow()),
        new WorkflowFactory(static fn (): TaskFaultRefusedWorkflow => new TaskFaultRefusedWorkflow()),
        new TaskFaultActivities(),
    ]))->make()->run(0);
});

verifyWorkerCommandRunLimits(static function (Transport $transport, array $flags): int {
    $configuration = DurableWorkflow\Bridge\ServiceConfiguration::fromArray([
        'endpoint' => 'http://localhost:8080', 'task_queue' => 'symfony-workers',
    ]);
    $command = new DurableWorkflow\Bridge\Symfony\WorkerCommand(new WorkerFactory($configuration, $configuration->workerClient($transport), [
        new WorkflowFactory(static fn (): TaskFaultHealthyWorkflow => new TaskFaultHealthyWorkflow()),
    ]));

    return $command->run(new Symfony\Component\Console\Input\ArrayInput($flags), new Symfony\Component\Console\Output\NullOutput());
}, 'Symfony');

fwrite(STDOUT, 'Symfony bridge compatibility passed.'.PHP_EOL);
