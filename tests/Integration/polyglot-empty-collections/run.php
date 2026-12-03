<?php

declare(strict_types=1);

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;

require $argv[1];

$fixture = json_decode(
    (string) file_get_contents(__DIR__ . '/../../fixtures/php-rust-empty-collections-v1.json'),
    true,
    flags: JSON_THROW_ON_ERROR,
);
$expected = $fixture['wire_base64'];
$php = $fixture['expected']['php'];
$codec = new AvroPayloadCodec();
$arguments = $codec->decode($expected);

$url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
$queue = getenv('DURABLE_WORKFLOW_TASK_QUEUE');
$worker = Worker::create(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN')), $queue)
    ->registerActivity(
        'empty-collections.php-activity',
        static function (
            ActivityContext $_context,
            array $list,
            array $map,
            ?string $none,
            AvroMapValue $numeric,
            array $nested,
        ) use ($arguments, $codec, $php): array {
            if (
                $list !== [] || $map !== $php['array_parameter'] || $none !== null
                || $numeric->pairs !== $php['numeric_map_pairs']
                || array_keys($numeric->toArray()) !== $php['numeric_array_keys']
                || $codec->encode($nested) !== $codec->encode($arguments[4])
            ) {
                throw new RuntimeException('Unexpected Rust activity arguments');
            }

            return [$list, $map, $none, $numeric, $nested];
        },
    )
    ->registerWorkflow(
        'empty-collections.php-workflow',
        static function (WorkflowContext $context) use ($arguments, $codec, $expected): array {
            $result = $context->activity('empty-collections.rust-activity', $arguments);
            if ($codec->encode($result) !== $expected) {
                throw new RuntimeException('The Rust result did not match the shared collection frame');
            }

            return ['round_trip' => 'php_to_rust'];
        },
    );

$pid = pcntl_fork();
if ($pid === -1) {
    throw new RuntimeException('Could not start the PHP worker');
}
if ($pid === 0) {
    $worker->run(1);
    exit(0);
}
try {
    $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN'));
    foreach (['php' => 'php_to_rust', 'rust' => 'rust_to_php'] as $caller => $direction) {
        $id = 'empty-collections-' . $caller . '-' . bin2hex(random_bytes(8));
        $handle = $client->startWorkflow('empty-collections.' . $caller . '-workflow', $id, $queue);
        if ($handle->result(30, 0.2) !== ['round_trip' => $direction]) {
            throw new RuntimeException($direction . ' returned an unexpected result');
        }
        echo $direction, ' passed', PHP_EOL;
    }
} finally {
    posix_kill($pid, SIGTERM);
    pcntl_waitpid($pid, $status);
}
