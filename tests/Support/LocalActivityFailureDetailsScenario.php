<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Transport\BoundedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;
use Throwable;

final class LocalActivityFailureDetailsScenario
{
    public const FAILURE_TYPE = 'ledger.period_closed';

    /** @param array<array-key, mixed> $details
     * @return array{commands: list<array<string, mixed>>, cold_commands: list<array<string, mixed>>}
     */
    public static function run(
        array $details,
        ?int $advertisedVersion = 1,
        int $maximum = 65536,
        ?int $requestLimit = null,
        bool $cooperative = false,
    ): array {
        return self::runFailure(
            ActivityFailure::nonRetryable(self::FAILURE_TYPE, 'Period closed.', $details),
            $advertisedVersion,
            $maximum,
            $requestLimit,
            $cooperative,
        );
    }

    /** @return array{commands: list<array<string, mixed>>, cold_commands: list<array<string, mixed>>} */
    public static function runFailure(
        Throwable|Closure $activity,
        ?int $advertisedVersion = 1,
        int $maximum = 65536,
        ?int $requestLimit = null,
        bool $cooperative = false,
    ): array {
        $capabilities = $advertisedVersion === null ? [] : ['local_activities' => ['command' => [
            'failure_details' => ['version' => $advertisedVersion, 'max_envelope_bytes' => $maximum],
        ]]];
        $commands = self::task($capabilities, [], $activity instanceof Closure ? $activity : static function (ActivityContext $context) use ($activity): never {
            throw $activity;
        }, $requestLimit, $cooperative);
        $local = $commands[0];
        $failure = [
            ...array_intersect_key($local, array_flip(['activity_type', 'message', 'exception_type', 'non_retryable'])),
            'sequence' => 1, 'execution_mode' => 'local',
        ];
        if (isset($local['failure_details'])) {
            $failure['exception'] = ['details' => $local['failure_details'], 'details_payload_codec' => 'avro'];
        }
        $history = [
            ['event_type' => 'ActivityScheduled', 'payload' => [
                'sequence' => 1, 'activity_type' => 'ledger.close', 'execution_mode' => 'local',
                'arguments' => $local['arguments'],
            ]],
            ['event_type' => 'ActivityFailed', 'payload' => $failure],
        ];
        $cold = self::task([], $history, static function (ActivityContext $context): never {
            throw new RuntimeException('Cold replay executed a recorded local activity.');
        }, $requestLimit, $cooperative);

        return ['commands' => $commands, 'cold_commands' => $cold];
    }

    /** @param array<string, mixed> $capabilities
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function task(array $capabilities, array $history, Closure $activity, ?int $requestLimit, bool $cooperative): array
    {
        $completion = null;
        $fake = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body)
            use ($capabilities, $history, &$completion): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['poll_status' => 'leased', 'server_capabilities' => $capabilities, 'task' => [
                    'task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1',
                    'workflow_id' => 'ledger-1', 'run_id' => 'run-1', 'workflow_type' => 'ledger.run',
                    'payload_codec' => 'avro', 'history_events' => $history,
                ]];
            }
            if (str_ends_with($uri, '/workflow-tasks/task-1/heartbeat')) {
                return ['task_id' => 'task-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1', 'renewed' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/task-1/complete')) {
                $completion = $body['commands'];

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }

            throw new RuntimeException('Unexpected request '.$method.' '.$uri);
        });
        $transport = new class ($fake) implements BoundedTransport {
            public function __construct(private readonly FakeTransport $transport) {}

            public function supportsBoundedRequests(): bool
            {
                return true;
            }

            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                return $this->transport->send($method, $uri, $headers, $body);
            }

            public function sendBounded(string $method, string $uri, array $headers, ?array $body, int $timeoutSeconds): ?array
            {
                return $this->send($method, $uri, $headers, $body);
            }
        };
        $client = new Client('https://replay.invalid', transport: $transport);
        if ($requestLimit !== null) {
            $client = $client->withFailureReportLimit($requestLimit);
        }
        $worker = new Worker($client, 'ledger', workerId: 'worker-1', activityProcesses: $cooperative);
        $worker->registerWorkflow('ledger.run', static function (WorkflowContext $context): array {
            try {
                $context->localActivity('ledger.close', options: ['retry_policy' => ['max_attempts' => 3]]);
            } catch (ActivityFailed $failure) {
                $details = $failure->failure['exception']['details'] ?? null;
                $codec = new AvroPayloadCodec();
                $decoded = $codec->decodeEnvelope($details);
                $text = is_array($decoded) ? ($decoded['text'] ?? null) : null;

                return [
                    'class' => $failure::class, 'type' => $failure->failureType, 'non_retryable' => $failure->nonRetryable,
                    'message' => $failure->getMessage(),
                    'codec' => $failure->failure['exception']['details_payload_codec'] ?? null,
                    'details_hash' => is_string($text) ? hash('sha256', $text) : null,
                    'details_avro_hash' => $details === null ? null : hash('sha256', $codec->encode($decoded)),
                ];
            }

            throw new RuntimeException('The local activity unexpectedly returned.');
        });
        $worker->registerActivity('ledger.close', $activity);
        if (!$worker->tick(0) || !is_array($completion)) {
            throw new RuntimeException('The worker did not complete the task.');
        }

        return $completion;
    }
}
