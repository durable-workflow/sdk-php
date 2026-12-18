<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use RuntimeException;

/**
 * sdk-php#737 / server#1878: a worker's `SignalReceived` gains `workflow_sequence` once the
 * view holds the signal's application. An undeclared signal is consumed by a condition wait,
 * which Native records as a `ConditionWaitSatisfied` naming it and no `SignalApplied`. One
 * worker caches the receipt before that application and replays the rest from sticky suffixes;
 * another replays the full history cold. Both must observe the signal.
 */
final class StickySignalSequenceScenario
{
    public const WORKFLOW_TYPE = 'golden.sticky-late-signal-sequence';

    /** @return array{commands: list<array<string, mixed>>, cold_commands: list<array<string, mixed>>, authoritative_fetches: int} */
    public static function run(): array
    {
        $codec = new AvroPayloadCodec();
        $sticky = self::runWorker($codec, [
            self::task('first', 'cold_replay', 0, 1, self::history($codec, 1, 1, false)),
            self::task('second', 'sticky_hit_expected', 1, 3, self::history($codec, 2, 3, false), self::signalTask()),
            self::task('third', 'sticky_hit_expected', 3, 7, self::history($codec, 4, 7, true)),
        ]);
        $cold = self::runWorker($codec, [self::task('third', 'cold_replay', 0, 7, self::history($codec, 1, 7, true))]);
        if (!isset($sticky['third'], $cold['third'])) {
            throw new RuntimeException('The late signal sequence scenario did not complete its last workflow task.');
        }

        return ['commands' => self::decoded($codec, $sticky['third']), 'cold_commands' => self::decoded($codec, $cold['third']),
            'authoritative_fetches' => $sticky['fetches']];
    }

    /** @return array<string, mixed> the signal task that delivers signal-1 */
    public static function signalTask(): array
    {
        return ['resume_source_kind' => 'workflow_signal', 'resume_source_id' => 'signal-1',
            'workflow_signal_id' => 'signal-1', 'workflow_command_id' => 'command-1', 'signal_name' => 'nudge'];
    }

    /**
     * One worker claims each task in turn and completes it.
     *
     * @param list<array<string, mixed>> $tasks
     * @param list<array<string, mixed>>|null $authoritative the full history a refetch from token 0 reads
     * @return array<string, mixed> each task's completed commands by task ID, and `fetches`
     */
    public static function runWorker(AvroPayloadCodec $codec, array $tasks, ?array $authoritative = null): array
    {
        $polls = $fetches = 0;
        $completions = [];
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (
            $tasks, $authoritative, &$polls, &$fetches, &$completions,
        ): array {
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                $task = $tasks[$polls++] ?? null;

                return $task === null ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                    : ['poll_status' => 'leased', 'task' => $task + ['workflow_task_attempt' => 1, 'workflow_id' => 'workflow',
                        'run_id' => 'run', 'workflow_type' => self::WORKFLOW_TYPE, 'lease_owner' => 'sticky-worker',
                        'payload_codec' => 'avro']];
            }
            if (preg_match('#/workflow-tasks/(\w+)/history$#', $uri) === 1) {
                ++$fetches;
                if ($authoritative === null || ($body['next_history_page_token'] ?? null) !== base64_encode('0')) {
                    throw new RuntimeException('This scenario has no authoritative history to fetch.');
                }

                return ['history_events' => $authoritative, 'next_history_page_token' => ''];
            }
            if (preg_match('#/workflow-tasks/(\w+)/complete$#', $uri, $match) === 1) {
                $completions[$match[1]] = $body['commands'] ?? [];

                return ['completed' => true];
            }
            if (preg_match('#/workflow-tasks/(\w+)/heartbeat$#', $uri, $match) === 1) {
                return ['task_id' => $match[1], 'workflow_task_attempt' => 1, 'lease_owner' => 'sticky-worker', 'renewed' => true];
            }
            if (str_ends_with($uri, '/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            throw new RuntimeException("Unexpected late signal sequence request {$method} {$uri}");
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport, codec: $codec), 'sticky-queue',
            workerId: 'sticky-worker', buildId: 'sticky-build', clock: static fn (): float => 0.0);
        $worker->registerWorkflow(self::WORKFLOW_TYPE, static function (WorkflowContext $context): array {
            $context->waitCondition(static fn (): bool => $context->signals('nudge') !== [], key: 'nudged');
            $context->activity('work');

            return ['nudges' => $context->signals('nudge')];
        });
        // Registration is what learns the Server's sticky_history_suffix capability.
        (new \ReflectionProperty($worker, 'stickyHistorySuffixSupported'))->setValue($worker, true);
        foreach ($tasks as $_) {
            $worker->tick(0);
        }

        return $completions + ['fetches' => $fetches];
    }

    /**
     * @param list<array<string, mixed>> $events
     * @param array<string, mixed> $extra
     * @return array<string, mixed>
     */
    public static function task(string $id, string $mode, int $after, int $last, array $events, array $extra = []): array
    {
        return ['task_id' => $id, 'sticky_replay_mode' => $mode, 'history_after_sequence' => $after,
            'history_last_sequence' => $last, 'history_events' => $events] + $extra;
    }

    /**
     * @param array<string, mixed> $payload
     * @return array<string, mixed>
     */
    public static function event(int $sequence, string $type, array $payload): array
    {
        return ['sequence' => $sequence, 'event_type' => $type, 'payload' => $payload];
    }

    /**
     * The run's history as a worker reads it. Once the view holds the application, the receipt
     * carries the consuming wait's sequence.
     *
     * @return list<array<string, mixed>>
     */
    public static function history(AvroPayloadCodec $codec, int $from, int $to, bool $applied): array
    {
        $received = ['signal_id' => 'signal-1', 'workflow_command_id' => 'command-1', 'signal_name' => 'nudge',
            'arguments' => $codec->envelope(['go'])];
        if ($applied) {
            $received['workflow_sequence'] = 1;
        }
        $events = [
            1 => ['WorkflowStarted', ['workflow_type' => self::WORKFLOW_TYPE]],
            2 => ['ConditionWaitOpened', ['sequence' => 1, 'condition_wait_id' => 'wait-1', 'condition_key' => 'nudged']],
            3 => ['SignalReceived', $received],
            4 => ['MessageCursorAdvanced', ['stream_key' => 'instance:workflow', 'previous_position' => 0, 'new_position' => 1]],
            5 => ['ConditionWaitSatisfied', ['sequence' => 1, 'condition_wait_id' => 'wait-1', 'condition_key' => 'nudged',
                'workflow_signal_id' => 'signal-1', 'signal_name' => 'nudge']],
            6 => ['ActivityScheduled', ['sequence' => 2, 'activity_type' => 'work', 'activity_execution_id' => 'a1']],
            7 => ['ActivityCompleted', ['sequence' => 2, 'activity_type' => 'work', 'activity_execution_id' => 'a1',
                'result' => $codec->envelope('done')]],
        ];
        $history = [];
        for ($sequence = $from; $sequence <= $to; ++$sequence) {
            [$type, $payload] = $events[$sequence];
            $history[] = self::event($sequence, $type, $payload);
        }

        return $history;
    }

    /**
     * @param list<array<string, mixed>> $commands
     * @return list<array<string, mixed>>
     */
    private static function decoded(AvroPayloadCodec $codec, array $commands): array
    {
        return array_map(static function (array $command) use ($codec): array {
            if (isset($command['result']) && is_array($command['result'])) {
                $command['result'] = $codec->decodeEnvelope($command['result']);
            }

            return $command;
        }, $commands);
    }
}
