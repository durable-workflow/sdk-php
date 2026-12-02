<?php

declare(strict_types=1);

if ($argc !== 2) {
    fwrite(STDERR, "Usage: php configure-php-app.php LARAVEL_APP\n");
    exit(2);
}

$app = rtrim($argv[1], '/');
$config = $app.'/config/durable-workflow.php';
if (!is_file($config)) {
    throw new RuntimeException('Publish the installed SDK configuration before adding fixture handlers.');
}

$source = file_get_contents($config);
if ($source === false) {
    throw new RuntimeException('Could not read the installed SDK configuration.');
}
$handlers = <<<'CONFIG'
'handlers' => [
        App\DurableWorkflowFixture\SharedQueueWorkflow::class,
        App\DurableWorkflowFixture\SharedQueueActivity::class,
CONFIG;
$updated = str_replace("'handlers' => [", $handlers, $source, $occurrences);
if ($occurrences !== 1 || $updated === $source) {
    throw new RuntimeException('Expected one handler list in the published configuration.');
}

$directory = $app.'/app/DurableWorkflowFixture';
if (file_exists($directory) || is_link($directory) || !mkdir($directory)) {
    throw new RuntimeException('Use a clean Laravel application for the shared queue fixture.');
}
foreach (['SharedQueueWorkflow.php', 'SharedQueueActivity.php'] as $file) {
    if (!copy(__DIR__.'/'.$file, $directory.'/'.$file)) {
        throw new RuntimeException('Could not install fixture handler '.$file.'.');
    }
}
if (file_put_contents($config, $updated) !== strlen($updated)) {
    throw new RuntimeException('Could not save the fixture handler list.');
}
