<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\PayloadProtectionException;
use DurableWorkflow\Model\ScheduleAction;
use DurableWorkflow\Model\ScheduleSpec;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\PreparedPayloadCommand;
use DurableWorkflow\Tests\Support\FakeTransport;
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

    public function testProtectedSignalWithStartCannotSilentlyOmitItsSignalBoundary(): void
    {
        $transport = new FakeTransport();
        $client = new Client('https://runtime.test', transport: $transport, payloadProtection: $this->protection());
        try {
            $client->signalWithStart('wf', 'go', 'type', 'queue');
            self::fail('A protected signal-with-start omitted the signal boundary.');
        } catch (PayloadProtectionException $exception) {
            self::assertSame('payload_envelope_unsupported', $exception->getMessage());
            self::assertSame([], $transport->requests);
        }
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
