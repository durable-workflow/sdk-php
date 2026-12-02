<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Exception\SignalWithStartFailed;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Model\ScheduleAction;
use DurableWorkflow\Model\ScheduleSpec;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\PreparedPayloadCommand;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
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
        $discovery = ['capabilities' => ['signal_with_start' => true]];
        $transport = new FakeTransport([$discovery, new TransportException('lost response'), $discovery,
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
        self::assertSame($transport->requests[1], $transport->requests[3]);
        $body = $transport->requests[3]['body'];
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
            self::assertCount(4, $transport->requests);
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
            ['capabilities' => ['signal_with_start' => true]],
            ['workflow_id' => 'wf', 'run_id' => 'run', 'start_outcome' => 'started_new'],
        ]);
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $protection);
        $client->signalWithStart('type', 'wf', 'queue', 'go');
        self::assertStringEndsWith('/workflows/wf/signal-with-start/go', $transport->requests[1]['uri']);
        self::assertSame([], $protection->open($transport->requests[1]['body']['signal_input']['blob'],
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
