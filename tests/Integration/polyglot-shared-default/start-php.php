<?php

declare(strict_types=1);

use App\DurableWorkflowFixture\SharedQueueWorkflow;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface;
use Illuminate\Contracts\Console\Kernel;

if ($argc !== 2) {
    fwrite(STDERR, "Usage: php start-php.php LARAVEL_APP\n");
    exit(2);
}

$directory = rtrim($argv[1], '/');
require $directory.'/vendor/autoload.php';
$app = require $directory.'/bootstrap/app.php';
$app->make(Kernel::class)->bootstrap();
if ($app->make('config')->get('durable-workflow.task_queue') !== 'default') {
    throw new RuntimeException('The published Laravel integration did not select the shared default queue.');
}

$id = 'shared-default-php-'.bin2hex(random_bytes(8));
$result = $app->make(LaravelWorkflowClientInterface::class)
    ->start(SharedQueueWorkflow::class, workflowId: $id)
    ->result(30, 0.2);
if ($result !== 'rust') {
    throw new RuntimeException('The PHP workflow did not receive the Rust activity result.');
}

echo json_encode(['workflow_id' => $id, 'queue' => 'default', 'result' => $result], JSON_THROW_ON_ERROR), PHP_EOL;
