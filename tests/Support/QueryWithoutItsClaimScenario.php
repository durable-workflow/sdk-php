<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Transport\Transport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\QueryContext;

/**
 * The Server says with each query who has it and for how long. A worker can't tell whether a query
 * without that is still its own, so it never answers one.
 */
final class QueryWithoutItsClaimScenario
{
    /** @return list<array{type: string, handler_calls?: int}> */
    public static function run(): array
    {
        $transport = new class implements Transport {
            /** @var list<array{type: string}> */
            public array $sent = [];
            private bool $delivered = false;

            public function send(string $method, string $uri, array $headers, ?array $body = null): array
            {
                if (preg_match('~/query-tasks/query/(complete|fail)$~', $uri, $match) === 1) {
                    $this->sent[] = ['type' => "{$match[1]}_query"];
                } elseif (str_ends_with($uri, '/query-tasks/poll') && !$this->delivered) {
                    $this->delivered = true;

                    return ['task' => ['query_task_id' => 'query', 'query_task_attempt' => 1, 'lease_owner' => 'corpus-worker',
                        'workflow_id' => 'workflow', 'run_id' => 'run', 'workflow_type' => 'golden.query-without-its-claim',
                        'query_name' => 'state', 'payload_codec' => 'avro', 'history_events' => [],
                        'query_arguments' => (new AvroPayloadCodec())->envelope([])], 'poll_status' => 'leased'];
                } elseif (str_ends_with($uri, '/poll')) {
                    return ['task' => null, 'poll_status' => 'empty'];
                }

                return Registration::accepted();
            }
        };
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport), 'corpus-queue', workerId: 'corpus-worker');
        $handled = 0;
        $worker->registerQuery('golden.query-without-its-claim', 'state', static function (QueryContext $context) use (&$handled): string {
            ++$handled;

            return 'answer';
        });
        $worker->tick(0);

        return $transport->sent === [] ? [['type' => 'no_answer', 'handler_calls' => $handled]] : $transport->sent;
    }
}
