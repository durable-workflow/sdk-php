<?php

// What the next task of a run that stands still would do: next.php DIR SEED [NUMBER OF EVENTS]

declare(strict_types=1);

require __DIR__.'/shared.php';

use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;

$codec = new AvroPayloadCodec();
foreach (json_decode((string) file_get_contents("{$argv[1]}/runs.json"), true) as $run) {
    if ($run['program']['seed'] !== (int) $argv[2]) {
        continue;
    }
    $events = $run['before'] ?? $run['history'];
    $history = array_map(static fn (array $event): array => $event + ['event_type' => $event['type'], 'namespace' => 'default'], array_slice($events['history_events'] ?? $events, 0, (int) ($argv[3] ?? 1_000_000)));
    try {
        $result = (new Replayer($codec))->replay(static fn (WorkflowContext $context, array $program): array => Interpreter::run($context, $program), $history, [$run['program']], QUEUE,
            ['workflow_id' => $run['id'], 'workflow_type' => 'program', 'run_id' => $run['run']]);
        echo json_encode(array_filter(['commands' => array_map(static fn (array $command): array => array_diff_key($command, ['arguments' => 1]), $result->commands), 'run' => $result->cancellationDelivery, 'scope' => $result->cancellationScopeDelivery?->boundary, 'of' => $result->cancellationScopeDelivery?->context->scopeId, 'open' => $result->cancellationScopeOpening, 'failure' => $result->terminalFailure?->getMessage()])), "\n";
    } catch (Throwable $error) {
        echo mb_substr((string) $error, 0, 3500), "\n";
    }
}
