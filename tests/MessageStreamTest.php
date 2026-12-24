<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroBinaryValue;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

final class MessageStreamTest extends TestCase
{
    public function testReplayConsumesAnOrderedBoundedBatchAndAcknowledgesItsCursor(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static function (WorkflowContext $context): array {
            return array_map(
                static fn ($message): array => [$message->messageId, $message->position, $message->arguments],
                $context->messageStream('orders')->receive(2),
            );
        };

        $result = (new Replayer($codec))->replay($workflow, [
            self::messageEvent($codec, 'message-1', 1, ['one']),
            self::messageEvent($codec, 'message-2', 2, ['two']),
        ], [], 'php-workers');

        self::assertSame([
            ['message-1', 1, ['one']],
            ['message-2', 2, ['two']],
        ], $codec->decodeEnvelope($result->commands[array_key_last($result->commands)]['result']));
        self::assertSame([
            ['stream_name' => 'orders', 'through_position' => 2],
        ], $result->messageStreamCursors);
        self::assertSame([], $result->messageStreamWaits);
    }

    public function testReplayDeduplicatesRepeatedInternalDelivery(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static fn (WorkflowContext $context): int => count(
            $context->messageStream('orders')->receive(2),
        );

        $result = (new Replayer($codec))->replay($workflow, [
            self::messageEvent($codec, 'message-1', 1, ['one']),
            self::messageEvent($codec, 'message-1', 1, ['one']),
            self::messageEvent($codec, 'message-2', 2, ['two']),
        ], [], 'php-workers');

        self::assertSame(2, $codec->decodeEnvelope($result->commands[array_key_last($result->commands)]['result']));
        self::assertSame(2, $result->messageStreamCursors[0]['through_position']);
    }

    public function testEmptyStreamReportsPendingDurableWait(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static fn (WorkflowContext $context): array => $context->messageStream('orders')->receive();

        $result = (new Replayer($codec))->replay($workflow, [], [], 'php-workers');

        self::assertSame('open_condition_wait', $result->commands[0]['type']);
        self::assertSame('message-stream:orders:0', $result->commands[0]['condition_key']);
        self::assertSame([
            ['stream_name' => 'orders', 'after_position' => 0],
        ], $result->messageStreamWaits);
    }

    public function testArrivingMessageReplaysPendingWaitAcrossWorkerReplacement(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static fn (WorkflowContext $context): array => array_map(
            static fn ($message): string => $message->messageId,
            $context->messageStream('orders')->receive(),
        );
        $replayer = new Replayer($codec);
        $waiting = $replayer->replay($workflow, [], [], 'php-workers');
        $history = [
            [
                'event_type' => 'ConditionWaitOpened',
                'payload' => [
                    'sequence' => 1,
                    'condition_wait_id' => 'message-stream-wait-1',
                    'condition_key' => $waiting->commands[0]['condition_key'],
                    'condition_definition_fingerprint' => $waiting->commands[0]['condition_definition_fingerprint'],
                ],
            ],
            self::messageEvent($codec, 'message-1', 1, ['one']),
        ];

        $resumedWorker = $replayer->replay($workflow, $history, [], 'php-workers');
        $replacementWorker = (new Replayer($codec))->replay($workflow, $history, [], 'php-workers');

        self::assertSame(['resolve_condition_wait', 'complete_workflow'], array_column($resumedWorker->commands, 'type'));
        self::assertSame(['message-1'], $codec->decodeEnvelope($resumedWorker->commands[array_key_last($resumedWorker->commands)]['result']));
        self::assertSame($resumedWorker->commands, $replacementWorker->commands);
        self::assertSame([
            ['stream_name' => 'orders', 'through_position' => 1],
        ], $replacementWorker->messageStreamCursors);
        self::assertSame([], $replacementWorker->messageStreamWaits);
    }

    public function testContinueAsNewCursorCheckpointPreservesTheGlobalPendingPosition(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static fn (WorkflowContext $context): array => $context->messageStream('orders')->receive();

        $result = (new Replayer($codec))->replay($workflow, [
            self::cursorEvent($codec, 2),
        ], [], 'php-workers');

        self::assertSame('message-stream:orders:2', $result->commands[0]['condition_key']);
        self::assertSame([
            ['stream_name' => 'orders', 'through_position' => 2],
        ], $result->messageStreamCursors);
        self::assertSame([
            ['stream_name' => 'orders', 'after_position' => 2],
        ], $result->messageStreamWaits);
    }

    /** The Server hands a run's position over with its start. Nothing has applied it when the first task begins. */
    public function testARunThatContinuesAnotherOneReadsBehindThePositionItWasGiven(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static fn (WorkflowContext $context): array => $context->messageStream('orders')->receiveOne()->arguments;
        $start = [self::arrived(self::cursorEvent($codec, 1), 'position'), self::arrived(self::messageEvent($codec, 'message-2', 2, ['two']), 'message-2')];

        $first = (new Replayer($codec))->replay($workflow, $start, [], 'php-workers');
        self::assertSame(['message-stream:orders:1'], array_column($first->commands, 'condition_key'));
        self::assertSame([['stream_name' => 'orders', 'after_position' => 1]], $first->messageStreamWaits);

        $opened = self::waitOpened($first->commands[0], 1);
        $result = (new Replayer($codec))->replay($workflow, [...$start, $opened, self::applied('position'), self::applied('message-2')], [], 'php-workers');
        self::assertSame(['two'], $codec->decodeEnvelope($result->commands[1]['result']));
        self::assertSame([['stream_name' => 'orders', 'through_position' => 2]], $result->messageStreamCursors);
    }

    /** Until Server 3.78.0: PHP SDK 3.69 read messages that the Server hadn't applied. Only the stream's cursor tells. */
    public function testAMessageThatTheReleaseBeforeReadUnappliedIsReadAgain(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static function (WorkflowContext $context): array {
            $read = $context->messageStream('orders')->receiveOne()->messageId;
            $context->sleep(60);

            return [$read, ...array_map(static fn ($message): string => $message->messageId, $context->messageStream('orders')->receive(5))];
        };
        $history = [self::arrived(self::messageEvent($codec, 'message-1', 1, ['one']), 'message-1'), self::timerScheduled(1), self::cursorAdvanced(1),
            self::arrived(self::messageEvent($codec, 'message-2', 2, ['two']), 'message-2'), self::timerFired(1)];

        $waiting = (new Replayer($codec))->replay($workflow, $history, [], 'php-workers');
        self::assertSame(['message-stream:orders:1'], array_column($waiting->commands, 'condition_key'));

        $result = (new Replayer($codec))->replay($workflow, [...$history, self::waitOpened($waiting->commands[0], 2),
            self::applied('message-1'), self::applied('message-2')], [], 'php-workers');
        self::assertSame(['message-1', 'message-2'], $codec->decodeEnvelope($result->commands[1]['result']));
    }

    /** Until Server 3.78.0: PHP SDK 3.69 filled a batch up when it replayed it. Its later waits count from there. */
    public function testABatchOfTheReleaseBeforeHasWhatItReadLast(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static function (WorkflowContext $context): array {
            $read = array_map(static fn ($message): string => $message->messageId, $context->messageStream('orders')->receive(2));
            $context->sleep(60);

            return [...$read, $context->messageStream('orders')->receiveOne()->messageId];
        };
        $history = [self::arrived(self::messageEvent($codec, 'message-1', 1, ['one']), 'message-1'), self::timerScheduled(1), self::cursorAdvanced(1),
            self::arrived(self::messageEvent($codec, 'message-2', 2, ['two']), 'message-2'), self::timerFired(1)];
        $waiting = (new Replayer($codec))->replay($workflow, [...$history, self::cursorAdvanced(2)], [], 'php-workers');
        self::assertSame(['message-stream:orders:2'], array_column($waiting->commands, 'condition_key'));

        $opened = self::waitOpened($waiting->commands[0], 2);
        $opened['payload']['condition_wait_occurrence_id'] = 'php:condition-wait:1';
        $history = [...$history, $opened, self::cursorAdvanced(2),
            self::arrived(self::messageEvent($codec, 'message-3', 3, ['three']), 'message-3'), self::applied('message-3')];
        $result = (new Replayer($codec))->replay($workflow, $history, [], 'php-workers');
        self::assertSame(['message-1', 'message-2', 'message-3'], $codec->decodeEnvelope($result->commands[1]['result']));
    }

    /** Until Server 3.78.0: a wait that the release before opened can end in this one. What it reads then isn't an earlier read. */
    public function testAWaitOfTheReleaseBeforeEndsInThisOne(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static function (WorkflowContext $context): array {
            $read = array_map(static fn ($message): string => $message->messageId, $context->messageStream('orders')->receive(2));

            return [$read, $context->messageStream('orders')->receiveOne()->messageId];
        };
        $replay = static fn (array $history): array => (new Replayer($codec))->replay($workflow, $history, [], 'php-workers')->commands;
        $earlier = static function (array $event): array {
            $event['payload']['condition_wait_occurrence_id'] = "php:condition-wait:{$event['payload']['sequence']}";

            return $event;
        };
        $satisfied = static fn (int $sequence): array => ['event_type' => 'ConditionWaitSatisfied', 'payload' => ['sequence' => $sequence,
            'condition_wait_id' => "wait-{$sequence}"]];
        $history = [$earlier(self::waitOpened($replay([])[0], 1)), self::arrived(self::messageEvent($codec, 'message-1', 1, ['one']), 'message-1'), $earlier($satisfied(1))];
        // A task history shows that 3.76.0 applied the message. An exported one doesn't.
        $applied = $history;
        $applied[1]['payload']['workflow_sequence'] = 1;
        $second = $earlier(self::waitOpened($replay($applied)[0], 2));
        $after = [$second, self::cursorAdvanced(1), self::arrived(self::messageEvent($codec, 'message-2', 2, ['two']), 'message-2'), self::applied('message-2'),
            $satisfied(2), self::cursorAdvanced(2)];

        foreach ([$applied, $history] as $start) {
            $result = $replay([...$start, ...$after]);
            self::assertSame([['message-1'], 'message-2'], $codec->decodeEnvelope($result[0]['result']));
        }
    }

    /** What this release has read says nothing about the size of an earlier batch. */
    public function testABatchKeepsItsSize(): void
    {
        $codec = new AvroPayloadCodec();
        $workflow = static function (WorkflowContext $context): array {
            $read = array_map(static fn ($message): string => $message->messageId, $context->messageStream('orders')->receive(2));
            $context->sleep(60);

            return [$read, $context->messageStream('orders')->receiveOne()->messageId];
        };
        $opened = self::waitOpened((new Replayer($codec))->replay($workflow, [], [], 'php-workers')->commands[0], 1);
        $satisfied = static fn (int $sequence): array => ['event_type' => 'ConditionWaitSatisfied', 'payload' => ['sequence' => $sequence,
            'condition_wait_id' => "wait-{$sequence}"]];
        $history = [$opened, self::arrived(self::messageEvent($codec, 'message-1', 1, ['one']), 'message-1'), self::applied('message-1'), $satisfied(1),
            self::timerScheduled(2), self::cursorAdvanced(1), self::arrived(self::messageEvent($codec, 'message-2', 2, ['two']), 'message-2'), self::timerFired(2)];
        $waiting = (new Replayer($codec))->replay($workflow, $history, [], 'php-workers');
        self::assertSame(['message-stream:orders:1'], array_column($waiting->commands, 'condition_key'));

        $result = (new Replayer($codec))->replay($workflow, [...$history, self::waitOpened($waiting->commands[0], 3), self::applied('message-2'),
            $satisfied(3), self::cursorAdvanced(2)], [], 'php-workers');
        self::assertSame([['message-1'], 'message-2'], $codec->decodeEnvelope($result->commands[0]['result']));
    }

    public function testTypedAvroArgumentsSurviveDuplicateDeliveryAndWorkerReplacement(): void
    {
        $codec = new AvroPayloadCodec();
        $values = [
            AvroBinaryValue::fromBytes("\x00bytes"),
            1,
            1.0,
            [],
            AvroMapValue::fromPairs([]),
            ['nested' => [AvroBinaryValue::fromBytes('value')]],
        ];
        $workflow = static fn (WorkflowContext $context): array => array_map(
            static fn ($message): array => $message->arguments,
            $context->messageStream('orders')->receive(2),
        );
        $history = [
            self::messageEvent($codec, 'message-1', 1, $values),
            self::messageEvent($codec, 'message-1', 1, $values),
            self::messageEvent($codec, 'message-2', 2, ['two']),
        ];
        $replayer = new Replayer($codec);

        $firstWorker = $replayer->replay($workflow, $history, [], 'php-workers');
        $replacementWorker = $replayer->replay($workflow, $history, [], 'php-workers');
        $firstResult = $codec->decodeEnvelope($firstWorker->commands[array_key_last($firstWorker->commands)]['result']);
        $replacementResult = $codec->decodeEnvelope($replacementWorker->commands[array_key_last($replacementWorker->commands)]['result']);

        self::assertEquals($firstResult, $replacementResult);
        self::assertEquals($values, $replacementResult[0]);
        self::assertIsInt($replacementResult[0][1]);
        self::assertIsFloat($replacementResult[0][2]);
    }

    public function testClientAndHandleAppendStableMessageIdentityWithAvroInput(): void
    {
        $transport = new FakeTransport([['accepted' => true, 'position' => 3]]);
        $codec = new AvroPayloadCodec();
        $client = new Client('http://server.test', namespace: 'default', transport: $transport, codec: $codec);

        $result = $client->workflowHandle('workflow-1')->appendMessage(
            'orders',
            'message-3',
            [['n' => 3]],
        );

        self::assertSame(3, $result['position']);
        self::assertSame(
            'http://server.test/api/workflows/workflow-1/message-streams/orders/messages',
            $transport->requests[0]['uri'],
        );
        self::assertSame('message-3', $transport->requests[0]['body']['message_id']);
        self::assertSame([['n' => 3]], $codec->decodeEnvelope($transport->requests[0]['body']['input']));
    }

    public function testWorkerCompletionCarriesCursorAndWaitMetadata(): void
    {
        $transport = new FakeTransport([['outcome' => 'completed']]);
        $client = new Client('http://server.test', namespace: 'default', transport: $transport);

        $client->completeWorkflowTask(
            'task-1',
            'worker-1',
            1,
            [['type' => 'complete_workflow']],
            [['stream_name' => 'orders', 'through_position' => 2]],
            [['stream_name' => 'approval', 'after_position' => 0]],
        );

        self::assertSame(
            [['stream_name' => 'orders', 'through_position' => 2]],
            $transport->requests[0]['body']['message_stream_cursors'],
        );
        self::assertSame(
            [['stream_name' => 'approval', 'after_position' => 0]],
            $transport->requests[0]['body']['message_stream_waits'],
        );
    }

    public function testWorkflowClientFakeRecordsIdempotentMessageAppends(): void
    {
        $client = new WorkflowClientFake();
        $handle = $client->workflowHandle('workflow-1');

        $first = $handle->appendMessage('orders', 'message-1', [['n' => 1]]);
        $duplicate = $handle->appendMessage('orders', 'message-1', [['n' => 1]]);

        self::assertSame(1, $first['position']);
        self::assertFalse($first['duplicate']);
        self::assertSame(1, $duplicate['position']);
        self::assertTrue($duplicate['duplicate']);
        $client->assertMessageAppended('workflow-1', 'orders', 'message-1', [['n' => 1]]);
    }

    public function testWorkflowClientFakeRejectsMessageIdentityConflict(): void
    {
        $client = new WorkflowClientFake();
        $handle = $client->workflowHandle('workflow-1');

        $handle->appendMessage('orders', 'message-1', [['n' => 1]]);
        $conflict = $handle->appendMessage('orders', 'message-1', [['n' => 2]]);

        self::assertSame([
            'accepted' => false,
            'duplicate' => false,
            'outcome' => 'rejected',
            'reason' => 'message_identity_conflict',
            'position' => 1,
        ], $conflict);
        $client->assertMessageAppended('workflow-1', 'orders', 'message-1', [['n' => 1]]);
    }

    /**
     * @param list<mixed> $arguments
     * @return array<string, mixed>
     */
    private static function messageEvent(
        AvroPayloadCodec $codec,
        string $messageId,
        int $position,
        array $arguments,
    ): array {
        return [
            'event_type' => 'SignalReceived',
            'payload' => [
                'signal_name' => WorkflowContext::MESSAGE_STREAM_SIGNAL,
                'value' => $codec->envelope([[
                    'schema' => WorkflowContext::MESSAGE_STREAM_SCHEMA,
                    'stream_name' => 'orders',
                    'message_id' => $messageId,
                    'position' => $position,
                    'payload_envelope' => $codec->envelope($arguments),
                ]]),
                'payload_codec' => 'avro',
            ],
        ];
    }

    /**
     * @param array<string, mixed> $event
     * @return array<string, mixed>
     */
    private static function arrived(array $event, string $id): array
    {
        $event['payload']['signal_id'] = $id;

        return $event;
    }

    /** @return array<string, mixed> */
    private static function cursorAdvanced(int $position): array
    {
        return ['event_type' => 'MessageCursorAdvanced', 'payload' => ['stream_key' => 'orders', 'previous_position' => $position - 1, 'new_position' => $position]];
    }

    /** @return array<string, mixed> */
    private static function timerScheduled(int $sequence): array
    {
        return ['event_type' => 'TimerScheduled', 'payload' => ['sequence' => $sequence, 'timer_id' => "timer-{$sequence}", 'delay_seconds' => 60]];
    }

    /** @return array<string, mixed> */
    private static function timerFired(int $sequence): array
    {
        return ['event_type' => 'TimerFired', 'payload' => ['sequence' => $sequence, 'timer_id' => "timer-{$sequence}", 'delay_seconds' => 60]];
    }

    /** @return array<string, mixed> */
    private static function applied(string $id): array
    {
        return ['event_type' => 'SignalApplied', 'payload' => ['signal_id' => $id, 'signal_name' => WorkflowContext::MESSAGE_STREAM_SIGNAL]];
    }

    /**
     * @param array<string, mixed> $command
     * @return array<string, mixed>
     */
    private static function waitOpened(array $command, int $sequence): array
    {
        return ['event_type' => 'ConditionWaitOpened', 'payload' => ['sequence' => $sequence, 'condition_wait_id' => "wait-{$sequence}",
            'condition_key' => $command['condition_key'], 'condition_definition_fingerprint' => $command['condition_definition_fingerprint']]];
    }

    /** @return array<string, mixed> */
    private static function cursorEvent(AvroPayloadCodec $codec, int $throughPosition): array
    {
        return [
            'event_type' => 'SignalReceived',
            'payload' => [
                'signal_name' => WorkflowContext::MESSAGE_STREAM_SIGNAL,
                'value' => $codec->envelope([[
                    'schema' => WorkflowContext::MESSAGE_STREAM_CURSOR_SCHEMA,
                    'stream_name' => 'orders',
                    'through_position' => $throughPosition,
                ]]),
                'payload_codec' => 'avro',
            ],
        ];
    }
}
