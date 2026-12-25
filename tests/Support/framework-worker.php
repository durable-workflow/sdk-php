<?php

declare(strict_types=1);

// framework-worker.php AUTOLOAD laravel|symfony URL TOKEN QUEUE PATCHES
// The worker of an application, with the settings where the framework has them. PATCHES is the setting as JSON.

namespace DurableWorkflow\Tests\Support\FrameworkWorker;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Bridge\Laravel\DurableWorkflowServiceProvider;
use DurableWorkflow\Bridge\Laravel\WorkerFactory as LaravelWorkerFactory;
use DurableWorkflow\Bridge\Symfony\DependencyInjection\DurableWorkflowExtension;
use DurableWorkflow\Bridge\Symfony\DurableWorkflowBundle;
use DurableWorkflow\Bridge\Symfony\WorkerFactory as SymfonyWorkerFactory;
use DurableWorkflow\Worker\WorkflowContext;
use Illuminate\Config\Repository;
use Illuminate\Contracts\Events\Dispatcher as LaravelEvents;
use Illuminate\Events\Dispatcher;
use Illuminate\Foundation\Application;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Contracts\EventDispatcher\EventDispatcherInterface;

[, $autoload, $framework, $url, $token, $queue, $patches] = $argv;
require $autoload;

final class StagedWorkflow
{
    #[Workflow('staged.framework')]
    public function run(WorkflowContext $context): bool
    {
        return $context->patched('framework-rate');
    }
}

$logger = new class extends AbstractLogger {
    public function log($level, string|\Stringable $message, array $context = []): void
    {
        echo "{$level} {$message} ".(($context['exception'] ?? null)?->getMessage() ?? '')."\n";
    }
};
$patches = json_decode($patches, true, flags: JSON_THROW_ON_ERROR);

if ($framework === 'laravel') {
    // Laravel reads the namespace of an application from its composer.json.
    $base = sys_get_temp_dir().'/durable-workflow-laravel-live';
    is_dir($base.'/app') || mkdir($base.'/app', recursive: true);
    file_put_contents($base.'/composer.json', '{"autoload": {"psr-4": {"App\\\\": "app/"}}}');
    $app = new Application($base);
    $settings = require dirname(__DIR__, 2).'/resources/laravel/durable-workflow.php';
    $settings['runtime_url'] = $url;
    $settings['task_queue'] = $queue;
    $settings['credentials'] = ['client_token' => $token, 'worker_token' => $token];
    $settings['handlers'] = [StagedWorkflow::class];
    if ($patches !== null) {
        $settings['worker']['supported_patch_ids'] = $patches;
    }
    $app->instance('config', new Repository(['durable-workflow' => $settings]));
    $app->instance(LaravelEvents::class, new Dispatcher($app));
    $app->instance(LoggerInterface::class, $logger);
    (new DurableWorkflowServiceProvider($app))->register();
    $worker = $app->make(LaravelWorkerFactory::class)->make();
} else {
    $container = new ContainerBuilder();
    $container->register(LoggerInterface::class)->setSynthetic(true)->setPublic(true);
    $container->register(EventDispatcherInterface::class)->setSynthetic(true)->setPublic(true);
    (new DurableWorkflowBundle())->build($container);
    (new DurableWorkflowExtension())->load([[
        'endpoint' => $url,
        'task_queue' => $queue,
        'credentials' => ['token' => $token],
        ...($patches === null ? [] : ['worker' => ['supported_patch_ids' => $patches]]),
    ]], $container);
    $container->register(StagedWorkflow::class, StagedWorkflow::class)->setAutowired(true)->setAutoconfigured(true);
    $container->compile();
    $container->set(LoggerInterface::class, $logger);
    $container->set(EventDispatcherInterface::class, new EventDispatcher());
    $worker = $container->get(SymfonyWorkerFactory::class)->make();
}
$worker->run(1);
