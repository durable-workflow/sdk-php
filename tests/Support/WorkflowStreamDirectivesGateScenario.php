<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/** Shared by the replay corpus test and its official consumer. */
final class WorkflowStreamDirectivesGateScenario
{
    /**
     * sdk-php#727: a completion carrying a workflow_stream directive reaches only a Server
     * that advertises workflow_stream_directives (server#1870).
     *
     * @return list<array<string, mixed>>
     */
    public static function run(): array
    {
        $commands = (new Replayer(new AvroPayloadCodec()))->replay(static function (WorkflowContext $context): string {
            $context->appendWorkflowStream('output', [new WorkflowStreamAppendItem(['step' => 1])]);
            $context->closeWorkflowStream('output');

            return 'done';
        }, [], [], 'regression-corpus', ['workflow_command_id' => 'command-1'])->commands;
        $observed = [];
        foreach ([null, false, true] as $advertised) {
            $info = $advertised === null ? ['version' => '3.61.0']
                : ['version' => '3.62.0', 'capabilities' => ['workflow_stream_directives' => $advertised]];
            $transport = new FakeTransport(handler: static fn (string $method, string $uri): array => match (true) {
                str_contains($uri, '/cluster/info') => $info,
                str_ends_with($uri, '/complete'), str_ends_with($uri, '/fail') => ['recorded' => true],
                default => throw new RuntimeException("Unexpected stream gate request {$method} {$uri}."),
            });
            (new Client('https://replay.invalid', transport: $transport))
                ->completeWorkflowTask('claim', 'fixture-worker', 1, $commands);
            $last = $transport->requests[array_key_last($transport->requests)];
            $body = $last['body'] ?? [];
            $observed[] = str_ends_with($last['uri'], '/fail') ? [
                'advertised' => $advertised, 'endpoint' => 'fail',
                'failure_type' => $body['failure']['type'] ?? null,
                'reason' => explode(':', (string) ($body['failure']['message'] ?? ''), 2)[0],
            ] : [
                'advertised' => $advertised, 'endpoint' => 'complete',
                'stream_operations' => array_values(array_map(
                    static fn (array $command): mixed => $command['workflow_stream']['operation'],
                    array_filter($body['commands'] ?? [], static fn (array $command): bool => isset($command['workflow_stream'])),
                )),
            ];
        }

        return [['type' => 'workflow_stream_directives_gate', 'observed' => $observed]];
    }
}
