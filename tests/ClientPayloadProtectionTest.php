<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\ActivityResultTypeMismatch;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\HistoryPayloadTypeMismatch;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Exception\SignalWithStartFailed;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Model\ScheduleAction;
use DurableWorkflow\Model\ScheduleSpec;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\PreparedPayloadCommand;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityResultKind;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ClientPayloadProtectionTest extends TestCase
{
    private function protection(bool $write = true): PayloadProtection
    {
        if (! function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            self::markTestSkipped('The optional payload protection transform requires ext-sodium.');
        }

        return new PayloadProtection(['unit' => str_repeat('k', 32)], $write ? 'unit' : null);
    }

    public function testProtectsWorkflowAndScheduleInputInTheSelectedNamespace(): void
    {
        $protection = $this->protection();
        $transport = new FakeTransport([['workflow_id' => 'wf'], ['schedule_id' => 'daily']]);
        $client = (new Client('https://runtime.test', transport: $transport, payloadProtection: $protection))
            ->withNamespace('billing');
        $args = [PHP_INT_MAX, null, 'é'];
        $client->startWorkflow('test', 'wf', 'q', $args);
        $client->createSchedule(new ScheduleSpec(['0 * * * *']), new ScheduleAction('test', 'q', $args), 'daily');

        foreach ([$transport->requests[0]['body']['input'], $transport->requests[1]['body']['action']['input']] as $input) {
            self::assertSame($args, $protection->open($input['blob'], new PayloadProtectionContext('billing', 'workflow_input')));
        }
        self::assertSame('billing', $transport->requests[0]['headers']['X-Namespace']);
    }

    public function testWorkerValidatesProtectedSignalWithoutExecutingTheDeclaredSignature(): void
    {
        $protection = $this->protection();
        $transport = new FakeTransport(handler: static fn (): array => ['outcome' => 'done']);
        $client = new Client('https://runtime.test', namespace: 'billing', transport: $transport,
            payloadProtection: $protection);
        $worker = new Worker($client, 'workers', workerId: 'worker-1');
        $worker->registerWorkflow('orders', static fn (WorkflowContext $context): string => 'waiting')
            ->declareSignal('orders', 'assign', static function (array $items, ?string $note = null): void {
                self::fail('Validation must not invoke the signature.');
            });
        $declarations = (new \ReflectionMethod($worker, 'workflowCommandContracts'))->invoke($worker);
        $task = [
            'update_validation_task_id' => 'claim', 'update_validation_attempt' => 2,
            'lease_owner' => 'worker-1', 'workflow_type' => 'orders', 'signal_name' => 'assign',
            'namespace' => 'billing', 'payload_codec' => 'avro',
            'protected_signal' => ['contract' => $declarations['orders']['signal_contracts'][0]],
        ];
        $validate = new \ReflectionMethod($worker, 'executeUpdateValidationTask');
        $failures = [null, null, 'invalid_signal_arguments', 'invalid_signal_arguments', 'invalid_signal_arguments',
            'protected_signal_validation_failed', 'protected_signal_validation_failed'];
        $cases = [
            [[AvroMapValue::fromPairs([])], 'signal_input', []],
            [[AvroMapValue::fromPairs([['42', 'answer']])], 'signal_input', []],
            [['private signal value'], 'signal_input', []],
            [[], 'signal_input', []],
            [[[], null, 'extra'], 'signal_input', []],
            [[[]], 'update_input', []],
            [[[]], 'signal_input', ['lease_owner' => 'other-worker']],
        ];
        foreach ($cases as $index => [$arguments, $boundary, $changes]) {
            $validate->invoke($worker, $changes + $task + [
                'signal_arguments' => $client->encodePayload($arguments, $boundary),
            ]);
            $request = $transport->requests[$index];
            self::assertSame('worker-1', $request['body']['lease_owner']);
            self::assertSame(2, $request['body']['update_validation_attempt']);
            if ($failures[$index] === null) {
                self::assertStringEndsWith('/claim/approve', $request['uri']);
            } else {
                self::assertStringEndsWith('/claim/reject', $request['uri']);
                self::assertSame($failures[$index], $request['body']['failure']['reason']);
                self::assertStringNotContainsString('private signal value', json_encode($request['body'], JSON_THROW_ON_ERROR));
            }
        }
    }

    public function testObservationShowsProtectedPreviewsEvenOnAClientWithKeys(): void
    {
        $protection = $this->protection();
        $codec = new AvroPayloadCodec();
        $response = [
            'workflow_id' => 'wf', 'run_id' => 'run', 'namespace' => 'orders',
            'input_envelope' => ['codec' => 'avro', 'blob' => $protection->protect(
                ['sensitive input'], new PayloadProtectionContext('orders', 'workflow_input'),
            )],
            'output_envelope' => ['codec' => 'avro', 'blob' => $protection->protect(
                'sensitive output', new PayloadProtectionContext('orders', 'workflow_result'),
            )],
        ];
        $plain = ['output_envelope' => $codec->envelope(false)] + $response;
        $transport = new FakeTransport([$response, $response, $response, $plain]);
        $application = new Client('https://runtime.test', namespace: 'orders', transport: $transport, payloadProtection: $protection);
        $keyless = new Client('https://runtime.test', namespace: 'orders', transport: $transport);

        $marker = ['$type' => 'protected', 'version' => 1];
        foreach ([$keyless, $application] as $client) {
            $observation = $client->describeWorkflowForObservation('wf', 'run');
            self::assertSame('run', $observation->runId);
            self::assertSame($marker, $observation->input);
            self::assertSame($marker, $observation->output);
            self::assertArrayNotHasKey('input_envelope', $observation->raw);
            self::assertArrayNotHasKey('output_envelope', $observation->raw);
        }
        self::assertSame('sensitive output', $application->describeWorkflow('wf', 'run')->output);
        self::assertFalse($keyless->describeWorkflowForObservation('wf', 'run')->output);
    }

    public function testProtectedActivityResultMismatchKeepsOnlySafeFailureDiagnostics(): void
    {
        $privateResult = 'private activity result sentinel';
        $protection = $this->protection();
        $transport = self::workflowFailureTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $protection);
        $worker = new Worker($client, 'orders', workerId: 'worker-1');
        $worker->registerWorkflow('orders', static fn (WorkflowContext $context): mixed =>
            $context->activity('echo', resultKind: ActivityResultKind::Long));
        $task = self::protectedWorkflowTask($client) + ['history_events' => [
            ['event_type' => 'ActivityScheduled', 'payload' => ['sequence' => 1, 'activity_type' => 'echo']],
            ['event_type' => 'ActivityCompleted', 'sequence' => 5, 'payload' => [
                'sequence' => 1,
                'result' => $client->encodePayload($privateResult, 'activity_result'),
            ]],
        ]];

        (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke($worker, $task);

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/worker/workflow-tasks/claim/fail', $request['uri']);
        self::assertSame('worker-1', $request['body']['lease_owner']);
        self::assertSame(2, $request['body']['workflow_task_attempt']);
        self::assertSame([
            'message' => 'Protected activity result could not be bound to declared kind long.',
            'type' => ActivityResultTypeMismatch::class,
            'reason' => 'payload_type_mismatch',
            'sequence' => 5,
            'codec_error' => 'value_kind_mismatch',
        ], $request['body']['failure']);
        self::assertStringNotContainsString($privateResult, json_encode($request['body'], JSON_THROW_ON_ERROR));
    }

    public function testProtectedWorkflowCannotSendApplicationTextAsACodecError(): void
    {
        $privateInput = 'private codec error sentinel';
        $transport = self::workflowFailureTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $worker = new Worker($client, 'orders', workerId: 'worker-1');
        $worker->registerWorkflow('orders', static function (WorkflowContext $context, string $input): never {
            throw new HistoryPayloadTypeMismatch('SignalReceived', 4, $input);
        });

        (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke(
            $worker, self::protectedWorkflowTask($client, [$privateInput]),
        );

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/worker/workflow-tasks/claim/fail', $request['uri']);
        self::assertSame([
            'message' => 'Protected PHP workflow task execution failed.',
            'type' => HistoryPayloadTypeMismatch::class,
            'reason' => HistoryPayloadTypeMismatch::REASON,
            'sequence' => 4,
            'codec_error' => HistoryPayloadTypeMismatch::PAYLOAD_DECODE_FAILED,
        ], $request['body']['failure']);
        self::assertStringNotContainsString($privateInput, json_encode($transport->requests, JSON_THROW_ON_ERROR));
    }

    public function testDirectTaskFailureReportOmitsAnUnrecognizedCodecError(): void
    {
        $privateInput = 'private direct report sentinel';
        $transport = new FakeTransport([['recorded' => true]]);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());

        $client->failWorkflowTask('claim', 'worker-1', 2, 'Protected PHP workflow task execution failed.',
            reason: HistoryPayloadTypeMismatch::REASON, codecError: $privateInput);

        self::assertCount(1, $transport->requests);
        self::assertArrayNotHasKey('codec_error', $transport->requests[0]['body']['failure']);
        self::assertStringNotContainsString($privateInput, json_encode($transport->requests, JSON_THROW_ON_ERROR));
    }

    public function testProtectedWorkflowConversionFailureOmitsConverterMessageAndTrace(): void
    {
        $privateInput = 'private workflow input sentinel';
        $protection = $this->protection();
        $transport = self::workflowFailureTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $protection);
        $worker = new Worker($client, 'orders', workerId: 'worker-1');
        $worker->registerWorkflow('orders', static function (WorkflowContext $context, string $input): never {
            throw new CodecException("Application converter could not decode {$input}.");
        });

        (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke(
            $worker, self::protectedWorkflowTask($client, [$privateInput]),
        );

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/worker/workflow-tasks/claim/complete', $request['uri']);
        self::assertSame([
            'type' => 'fail_workflow',
            'message' => 'Protected workflow failed.',
            'exception_type' => CodecException::class,
        ], $request['body']['commands'][0]);
        self::assertStringNotContainsString($privateInput, json_encode($request['body'], JSON_THROW_ON_ERROR));
    }

    public function testProtectedActivityFailureKeepsTheTypeAndRetryFlag(): void
    {
        $privateInput = 'private activity input sentinel';
        $transport = new FakeTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $worker = new Worker($client, 'orders', workerId: 'worker-1');
        $worker->registerActivity('convert', static function (ActivityContext $context, string $value): never {
            throw ActivityFailure::nonRetryable('orders.invalid', "Could not convert {$value}.");
        });

        (new \ReflectionMethod($worker, 'executeActivityTask'))->invoke($worker, [
            'task_id' => 'claim',
            'activity_attempt_id' => 'attempt',
            'lease_owner' => 'worker-1',
            'activity_type' => 'convert',
            'arguments' => $client->encodePayload([$privateInput], 'activity_input'),
        ]);

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/worker/activity-tasks/claim/fail', $request['uri']);
        self::assertSame('attempt', $request['body']['activity_attempt_id']);
        self::assertSame([
            'message' => 'Protected activity task failed.',
            'type' => 'orders.invalid',
            'non_retryable' => true,
        ], $request['body']['failure']);
        self::assertStringNotContainsString($privateInput, json_encode($request['body'], JSON_THROW_ON_ERROR));
    }

    public function testDetailsOfAnActivityStayInTheWorkerAndThatIsLoggedOnce(): void
    {
        $private = 'private details sentinel';
        $transport = new FakeTransport(handler: static fn (): array => ['can_continue' => true, 'cancel_requested' => false]);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $logged = [];
        $worker = new Worker($client, 'orders', workerId: 'worker-1',
            diagnosticListener: static function (string $event) use (&$logged): void {
                $logged[] = $event;
            });
        $worker->registerActivity('copy', static function (ActivityContext $context) use ($private): never {
            $context->heartbeat(['row' => $private]);
            $context->heartbeat(['row' => $private]);
            throw new ActivityFailure('orders.invalid', 'No.', [$private]);
        });
        $execute = new \ReflectionMethod($worker, 'executeActivityTask');
        foreach (['one', 'two'] as $task) {
            $execute->invoke($worker, ['task_id' => $task, 'activity_attempt_id' => 'attempt', 'lease_owner' => 'worker-1',
                'activity_type' => 'copy', 'arguments' => $client->encodePayload([], 'activity_input')]);
        }

        self::assertStringNotContainsString($private, json_encode($transport->requests, JSON_THROW_ON_ERROR));
        self::assertSame(['heartbeat', 'heartbeat', 'fail', 'heartbeat', 'heartbeat', 'fail'],
            array_map(static fn (array $request): string => basename($request['uri']), $transport->requests));
        self::assertSame(['worker.heartbeat_details_left_out', 'worker.failure_details_left_out'],
            array_values(array_filter($logged, static fn (string $event): bool => str_ends_with($event, '_left_out'))));
    }

    public function testProtectedUpdateFailureOmitsConverterMessage(): void
    {
        $privateInput = 'private update input sentinel';
        $transport = self::workflowFailureTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $worker = new Worker($client, 'orders', workerId: 'worker-1');
        $worker->registerWorkflow('orders', static fn (WorkflowContext $context): string => 'waiting');
        $worker->registerUpdate('orders', 'convert', static function (QueryContext $context, string $value): never {
            throw new \RuntimeException("Could not convert {$value}.");
        });

        (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke($worker, [
            'history_events' => [['event_type' => 'UpdateApplied', 'payload' => ['update_id' => 'change', 'update_name' => 'convert',
                'arguments' => $client->encodePayload([$privateInput], 'update_input')]]],
        ] + self::protectedWorkflowTask($client));

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/worker/workflow-tasks/claim/complete', $request['uri']);
        self::assertSame([
            'type' => 'fail_update',
            'update_id' => 'change',
            'message' => 'Protected update failed.',
            'exception_type' => \RuntimeException::class,
            'non_retryable' => true,
        ], $request['body']['commands'][0]);
        self::assertStringNotContainsString($privateInput, json_encode($request['body'], JSON_THROW_ON_ERROR));
    }

    #[DataProvider('stepsThatProtectionDoesNotCover')]
    public function testAStepThatProtectionDoesNotCoverEndsTheRunAtOnce(\Closure $step, string $message): void
    {
        $transport = new FakeTransport(handler: static fn (): array => ['task_id' => 'claim', 'lease_owner' => 'worker-1',
            'workflow_task_attempt' => 2, 'renewed' => true, 'recorded' => true, 'outcome' => 'completed']);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $worker = new Worker($client, 'orders', workerId: 'worker-1');
        $ran = false;
        $worker->registerActivity('charge', static function (ActivityContext $context) use (&$ran): void {
            $ran = true;
        });
        $caught = false;
        $worker->registerWorkflow('orders', static function (WorkflowContext $context) use ($step, &$caught): string {
            try {
                $step($context);
            } catch (\Throwable $exception) {
                $caught = true;
            }

            return 'went on';
        });

        (new \ReflectionMethod($worker, 'executeWorkflowTask'))->invoke($worker, self::protectedWorkflowTask($client));

        $request = $transport->requests[array_key_last($transport->requests)];
        self::assertStringEndsWith('/worker/workflow-tasks/claim/complete', $request['uri']);
        self::assertSame([['type' => 'fail_workflow', 'message' => $message, 'exception_type' => PayloadProtectionException::class]],
            $request['body']['commands']);
        self::assertFalse($caught, 'The workflow must not be able to catch the refusal and go on.');
        self::assertFalse($ran);
        self::assertStringNotContainsString('private', json_encode($transport->requests, JSON_THROW_ON_ERROR));
    }

    /** @return iterable<string, array{\Closure, string}> */
    public static function stepsThatProtectionDoesNotCover(): iterable
    {
        yield 'local activity' => [static fn (WorkflowContext $context): mixed => $context->localActivity('charge', ['private'], ['start_to_close_timeout' => 5]),
            "Payload protection doesn't cover local activities, so this workflow can't run one while protection is on."];
        yield 'signal to another workflow' => [
            static fn (WorkflowContext $context): mixed => $context->signalExternalWorkflow('other', 'paid', ['private']),
            "Payload protection doesn't cover signals to other workflows, so this workflow can't send one while protection is on."];
        yield 'Nexus operation' => [
            static fn (WorkflowContext $context): mixed => $context->serviceOperation('billing', 'cards', 'charge', 'private'),
            "Payload protection doesn't cover Nexus operations, so this workflow can't start one while protection is on."];
        yield 'message stream' => [
            static fn (WorkflowContext $context): mixed => $context->messageStream('orders')->receive(),
            "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on."];
        yield 'workflow stream' => [
            static fn (WorkflowContext $context): mixed => $context->appendWorkflowStream('progress', [new WorkflowStreamAppendItem('private')]),
            "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on."];
    }

    private static function workflowFailureTransport(): FakeTransport
    {
        return new FakeTransport([[
            'task_id' => 'claim',
            'lease_owner' => 'worker-1',
            'workflow_task_attempt' => 2,
            'renewed' => true,
        ], ['recorded' => true]]);
    }

    /**
     * @param list<mixed> $input
     * @return array<string, mixed>
     */
    private static function protectedWorkflowTask(Client $client, array $input = []): array
    {
        return [
            'task_id' => 'claim',
            'lease_owner' => 'worker-1',
            'workflow_task_attempt' => 2,
            'workflow_id' => 'wf',
            'run_id' => 'run',
            'workflow_type' => 'orders',
            'arguments' => $client->encodePayload($input, 'workflow_input'),
        ];
    }

    public function testPreparedUpdateCanBeRestoredAndSentWithoutAWriter(): void
    {
        $transport = new FakeTransport([['update_status' => 'accepted'], ['update_status' => 'accepted', 'retained' => true]]);
        $writer = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $command = $writer->prepareUpdate('wf', 'set', ['opaque'], 'accepted', requestId: 'once', runId: 'run');
        self::assertSame([], $transport->requests);
        $first = $writer->sendPreparedCommand($command);
        $reader = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection(false));
        $restored = PreparedPayloadCommand::fromArray(json_decode(json_encode($command->toArray()), true));
        $again = $reader->sendPreparedCommand($restored);

        self::assertSame('once', $first['request_id']);
        self::assertTrue($again['retained']);
        self::assertSame($transport->requests[0], $transport->requests[1]);
        self::assertStringEndsWith('/api/workflows/wf/runs/run/update/set', $transport->requests[1]['uri']);
        self::assertStringNotContainsString('opaque', json_encode($transport->requests[1]['body']));
    }

    public function testPreparedSignalRefusesANamespaceChangeBeforeTransport(): void
    {
        $transport = new FakeTransport();
        $writer = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $prepared = $writer->prepareSignal('wf', 'go', ['payload'], requestId: 'once');

        try {
            $writer->withNamespace('other')->sendPreparedCommand($prepared);
            self::fail('A prepared signal changed namespace.');
        } catch (PayloadProtectionException $exception) {
            self::assertSame('payload_authentication_failed', $exception->getMessage());
            self::assertSame([], $transport->requests);
        }
    }

    public function testPreparedSignalWithStartRestoresBothInputsAfterALostReply(): void
    {
        $transport = new FakeTransport([new TransportException('lost response'),
            ['namespace' => 'default', 'retained' => true, 'request_id' => 'atomic-once']]);
        $writer = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $arguments = [PHP_INT_MIN, null, 'private λ'];
        $prepared = $writer->prepareSignalWithStart('echo', 'wf', 'q', 'go', input: $arguments,
            requestId: 'atomic-once', closedRunPolicy: 'start_new_run', businessKey: 'order-42');
        $saved = json_encode($prepared->toArray(), JSON_THROW_ON_ERROR);
        self::assertStringNotContainsString('private', $saved);
        try {
            $writer->sendPreparedCommand($prepared);
            self::fail('The first reply was lost.');
        } catch (SignalWithStartFailed $error) {
            self::assertSame('atomic-once', $error->requestId());
        }

        $reader = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection(false));
        $record = json_decode($saved, true, flags: JSON_THROW_ON_ERROR);
        $retained = $reader->sendPreparedCommand(PreparedPayloadCommand::fromArray($record));
        self::assertTrue($retained['retained']);
        self::assertSame($transport->requests[0], $transport->requests[1]);
        $body = $transport->requests[1]['body'];
        self::assertSame($arguments, $reader->decodePayload($body['input'], 'workflow_input'));
        self::assertSame([], $reader->decodePayload($body['signal_input'], 'signal_input'));
        self::assertSame('start_new_run', $body['closed_run_policy']);
        self::assertSame('order-42', $body['business_key']);
        self::assertArrayNotHasKey('execution_timeout_seconds', $body);
        self::assertArrayNotHasKey('run_timeout_seconds', $body);

        $record['signal_input'] = $record['input'];
        try {
            $reader->sendPreparedCommand(PreparedPayloadCommand::fromArray($record));
            self::fail('The restored signal frame belongs to the start slot.');
        } catch (PayloadProtectionException $error) {
            self::assertSame('payload_authentication_failed', $error->getMessage());
            self::assertCount(2, $transport->requests);
        }
    }

    public function testOnlyAStreamsNameAndPositionLeaveTheWorker(): void
    {
        $transport = new FakeTransport(handler: static fn (): array => ['outcome' => 'completed']);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        $send = static fn (array $cursors, array $waits): array => $client->completeWorkflowTask(
            'claim', 'worker-1', 1, [['type' => 'start_timer', 'delay_seconds' => 1]], messageStreamCursors: $cursors, messageStreamWaits: $waits);
        $send([['stream_name' => 'orders', 'through_position' => 3]], [['stream_name' => 'orders', 'after_position' => 0]]);
        self::assertSame([['stream_name' => 'orders', 'through_position' => 3]], $transport->requests[0]['body']['message_stream_cursors']);
        self::assertSame([['stream_name' => 'orders', 'after_position' => 0]], $transport->requests[0]['body']['message_stream_waits']);

        foreach (['negative' => -1, 'fractional' => 1.5, 'too large for a whole number' => 1e30, 'text' => '3', 'missing' => null] as $case => $position) {
            foreach (['through_position', 'after_position'] as $field) {
                $wrong = [['stream_name' => 'orders', $field => $position]];
                self::assertRefusesStream($send, $field, $wrong, $case);
                self::assertRefusesStream($send, $field, [['stream_name' => 'orders', $field => 1, 'note' => 'private']], 'a further field');
                self::assertRefusesStream($send, $field, [['stream_name' => 7, $field => 1]], 'a name that is no text');
            }
        }
        self::assertCount(1, $transport->requests);
    }

    /** @param list<mixed> $wrong */
    private static function assertRefusesStream(\Closure $send, string $field, array $wrong, string $case): void
    {
        try {
            $field === 'through_position' ? $send($wrong, []) : $send([], $wrong);
        } catch (PayloadProtectionException $refused) {
            self::assertSame('payload_envelope_unsupported', $refused->getMessage());

            return;
        }
        self::fail("{$field}: {$case} left the worker.");
    }

    /** @param array<string, mixed> $changes */
    #[DataProvider('protectedAnswers')]
    public function testAResultComesOnlyFromItsEncryptedEnvelope(string $read, array $changes, ?string $refusal): void
    {
        $protection = $this->protection();
        $slot = ['query' => 'query_result', 'workflow' => 'workflow_result'][$read] ?? 'update_result';
        $field = $read === 'workflow' ? 'output' : 'result';
        $seal = static fn (string $namespace, string $slot): array => ['codec' => 'avro',
            'blob' => $protection->protect('private', new PayloadProtectionContext($namespace, $slot))];
        $answer = [
            'namespace' => 'default', 'workflow_id' => 'wf', 'run_id' => 'run', 'query_name' => 'state', 'update_name' => 'rename',
            'update_id' => 'update-1', 'request_id' => 'once', 'update_status' => 'completed', 'status' => 'completed',
            $field => ['$type' => 'protected', 'version' => 1], $field.'_envelope' => $seal('default', $slot),
        ];
        foreach ($changes as $name => $value) {
            match ($name) {
                'readable' => $answer[$field] = $value,
                'envelope' => $answer[$field.'_envelope'] = is_array($value) ? $seal(...$value) : $value,
                'plain envelope' => $answer[$field.'_envelope'] = (new AvroPayloadCodec())->envelope($value),
                default => $answer[$name] = $value,
            };
        }
        $client = new Client('https://runtime.test', transport: new FakeTransport(handler: static fn (): array => $answer), payloadProtection: $protection);
        if ($refusal !== null) {
            $this->expectException(PayloadProtectionException::class);
            $this->expectExceptionMessage($refusal);
        }

        self::assertSame('private', match ($read) {
            'query' => $client->queryWorkflow('wf', 'state'),
            'update' => $client->updateWorkflow('wf', 'rename', requestId: 'once'),
            'update outcome' => $client->updateOutcome('wf', 'update-1'),
            default => $client->workflowResult('wf', 'run'),
        });
    }

    /** @return iterable<string, array{string, array<string, mixed>, ?string}> */
    public static function protectedAnswers(): iterable
    {
        foreach (['query', 'update', 'update outcome', 'workflow'] as $read) {
            yield "{$read}: placeholder" => [$read, [], null];
            yield "{$read}: no readable value" => [$read, ['readable' => null], null];
            yield "{$read}: a readable value" => [$read, ['readable' => 'private'], 'payload_protection_required'];
            yield "{$read}: a value in the placeholder" => [$read,
                ['readable' => ['$type' => 'protected', 'version' => 1, 'value' => 'private']], 'payload_protection_required'];
            yield "{$read}: another version" => [$read, ['readable' => ['$type' => 'protected', 'version' => 2]], 'payload_protection_required'];
            yield "{$read}: no envelope" => [$read, ['envelope' => null], 'payload_protection_required'];
            yield "{$read}: an envelope without protection" => [$read, ['plain envelope' => 'private'], 'payload_protection_required'];
            yield "{$read}: an envelope of a workflow's input" => [$read, ['envelope' => ['default', 'workflow_input']], 'payload_authentication_failed'];
            yield "{$read}: an envelope of another namespace" => [$read,
                ['envelope' => ['other', ['query' => 'query_result', 'workflow' => 'workflow_result'][$read] ?? 'update_result']], 'payload_authentication_failed'];
        }
        foreach (['query' => 'query_name', 'update' => 'update_name', 'update outcome' => 'update_id'] as $read => $name) {
            yield "{$read}: another workflow" => [$read, ['workflow_id' => 'other'], 'payload_authentication_failed'];
            yield "{$read}: another {$name}" => [$read, [$name => 'other'], 'payload_authentication_failed'];
        }
    }

    public function testQueryReadsOnlyItsAuthenticatedResultAndRefusesAPlainProjection(): void
    {
        $protection = $this->protection();
        $response = ['result_envelope' => ['codec' => 'avro', 'blob' =>
            $protection->protect(PHP_INT_MAX, new PayloadProtectionContext('default', 'query_result'))]];
        $transport = new FakeTransport([$response, $response + ['control_plane' => ['result' => 'exposed']]]);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $protection);

        self::assertSame(PHP_INT_MAX, $client->queryWorkflow('wf', 'state', [null, 'é']));
        $input = $transport->requests[0]['body']['input'];
        self::assertSame([null, 'é'], $protection->open($input['blob'], new PayloadProtectionContext('default', 'query_input')));
        $this->expectException(PayloadProtectionException::class);
        $this->expectExceptionMessage('payload_protection_required');

        $client->queryWorkflow('wf', 'state');
    }

    public function testProtectedSignalWithStartAuthenticatesAnEmptySignalArgumentVector(): void
    {
        $protection = $this->protection();
        $transport = new FakeTransport([
            ['workflow_id' => 'wf', 'run_id' => 'run', 'start_outcome' => 'started_new'],
        ]);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $protection);
        $client->signalWithStart('type', 'wf', 'queue', 'go');
        self::assertStringEndsWith('/workflows/wf/signal-with-start/go', $transport->requests[0]['uri']);
        self::assertSame([], $protection->open($transport->requests[0]['body']['signal_input']['blob'],
            new PayloadProtectionContext('default', 'signal_input')));
    }

    public function testUnsupportedMessageStreamIsRefusedBeforeTransport(): void
    {
        $transport = new FakeTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        try {
            $client->appendMessageStream('wf', 'stream', 'one', ['business data']);
            self::fail('Unsupported stream payload traveled to transport.');
        } catch (PayloadProtectionException $exception) {
            self::assertSame('payload_envelope_unsupported', $exception->getMessage());
            self::assertSame([], $transport->requests);
        }
    }
}
