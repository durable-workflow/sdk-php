<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Bridge\ServiceConfiguration;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroJsonCodec;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Transport\AvroJsonPayloads;
use DurableWorkflow\Transport\JsonDocument;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Optional Avro JSON payloads at the Client boundary (server#1598).
 *
 * These drive the public Client and Worker methods against a fake Server and
 * read the request bodies on the wire: each covered route sends Avro JSON only
 * with the opt-in and its advertised discovery member, everything else stays
 * binary, a `422 unsupported_payload_codec` is resent once as binary, and every
 * Avro JSON payload in an answer reaches the SDK as canonical binary.
 */
final class AvroJsonClientTest extends TestCase
{
    private const TOKEN = '0123456789abcdef0123456789abcdef';
    private const ADVERTISED = ['supported' => true, 'version' => 1];
    /** What Native 3.57.0 advertises for W2: both descriptors (server#1794). */
    private const RESPONSES = [
        AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1 => ['supported' => true, 'version' => 1],
        AvroJsonPayloads::WORKFLOW_TASK_RESPONSES => ['supported' => true, 'version' => 2],
    ];
    private const INGRESS = [
        AvroJsonPayloads::SIGNAL_INPUT,
        AvroJsonPayloads::SELECTED_RUN_SIGNAL_INPUT,
        AvroJsonPayloads::SIGNAL_WITH_START_INPUT,
        AvroJsonPayloads::UPDATE_INPUT,
        AvroJsonPayloads::MESSAGE_STREAM_INPUT,
        AvroJsonPayloads::ACTIVITY_WORKER_INPUT,
        AvroJsonPayloads::WORKFLOW_WORKER_INPUT,
    ];

    /** @var list<array{method: string, path: string, body: ?array<string, mixed>}> */
    private array $requests = [];
    /** @var list<string> */
    private array $members = self::INGRESS;
    /** @var array<string, mixed> W2 descriptors in discovery */
    private array $responses = self::RESPONSES;
    /** @var array<string, mixed>|null W2 descriptors in the registration receipt; null repeats discovery */
    private ?array $confirmed = null;
    /** @var list<string>|null the receipt's echoed `capabilities`, if any */
    private ?array $receiptCapabilities = null;
    private int $payloadLimit = 2 * 1024 * 1024;
    /** @var (\Closure(string, ?array<string, mixed>, bool): ?\Throwable)|null */
    private ?\Closure $refuse = null;
    /** @var array<string, array<string, mixed>> */
    private array $answers = [];

    private static function codec(): AvroPayloadCodec
    {
        return new AvroPayloadCodec();
    }

    private function client(bool $avroJson = true): Client
    {
        $transport = new FakeTransport(handler: function (string $method, string $uri, array $headers, ?array $body): ?array {
            $path = substr($uri, strlen('https://server.example/api'));
            // What the Server receives: maps written as JSON objects.
            $wire = $body === null ? null : json_decode(JsonDocument::encode($body), true, 512, JSON_THROW_ON_ERROR);
            $this->requests[] = ['method' => $method, 'path' => $path, 'body' => $wire];
            $converted = $wire !== null && str_contains(JsonDocument::encode($wire), '"codec":"avro-json"');
            $refusal = $this->refuse === null ? null : ($this->refuse)($path, $wire, $converted);
            if ($refusal !== null) {
                throw $refusal;
            }
            if ($method === 'GET' && $path === '/cluster/info') {
                return [
                    'version' => '3.77.0',
                    'capabilities' => array_fill_keys($this->members, self::ADVERTISED) + ['signal_with_start' => true],
                    'worker_protocol' => ['version' => '1.20', 'server_capabilities' => $this->responses],
                    'limits' => ['max_payload_bytes' => $this->payloadLimit],
                ];
            }
            if ($path === '/worker/register') {
                return ['registered' => true, 'worker_id' => $wire['worker_id'], 'registration_token' => self::TOKEN,
                    'server_capabilities' => ['worker_deregistration_fencing' => [
                        'schema' => 'durable-workflow.v2.worker-deregistration.v1', 'supported' => true,
                        'endpoint' => '/worker/registrations/{workerId}/deregister', 'receipt_retention_seconds' => 600,
                    ]] + ($this->confirmed ?? $this->responses)]
                    + ($this->receiptCapabilities === null ? [] : ['capabilities' => $this->receiptCapabilities]);
            }
            if (preg_match('~\A/worker/registrations/([^/]+)/deregister\z~', $path, $match) === 1) {
                return ['worker_id' => $match[1], 'registration_token' => $wire['registration_token'] ?? null,
                    'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
            }

            return $this->answers[$path] ?? ['ok' => true];
        });

        return new Client('https://server.example', transport: $transport, avroJson: $avroJson);
    }

    /** @return list<array{method: string, path: string, body: ?array<string, mixed>}> */
    private function sent(string $path): array
    {
        return array_values(array_filter($this->requests, static fn (array $request): bool => $request['path'] === $path));
    }

    private function discoveryReads(): int
    {
        return count($this->sent('/cluster/info'));
    }

    /** @param list<int|string> $slot */
    private static function at(mixed $body, array $slot): mixed
    {
        foreach ($slot as $step) {
            $body = is_array($body) ? ($body[$step] ?? null) : null;
        }

        return $body;
    }

    /** @param array<string, mixed>|null $envelope */
    private static function assertAvroJson(?array $envelope, string $blob): void
    {
        self::assertIsArray($envelope);
        self::assertSame(['codec', 'value'], array_keys($envelope));
        self::assertSame('avro-json', $envelope['codec']);
        self::assertSame($blob, AvroJsonCodec::datumToBlob($envelope['value']));
    }

    /** @param array<string, mixed>|null $envelope */
    private static function assertBinary(mixed $envelope): void
    {
        self::assertIsArray($envelope);
        self::assertSame('avro', $envelope['codec'] ?? null);
        self::assertIsString($envelope['blob'] ?? null);
    }

    /** @return iterable<string, array{string, \Closure(Client): mixed, list<int|string>, string}> */
    public static function routes(): iterable
    {
        $value = ['b' => [1, 2.5], 'a' => null];
        $envelope = self::codec()->envelope($value);
        yield 'signal' => ['/workflows/wf/signal/go',
            static fn (Client $client) => $client->signalWorkflow('wf', 'go', [$value]), ['input'],
            AvroJsonPayloads::SIGNAL_INPUT];
        yield 'selected-run signal' => ['/workflows/wf/runs/run-1/signal/go',
            static fn (Client $client) => $client->signalWorkflow('wf', 'go', [$value], 'run-1'), ['input'],
            AvroJsonPayloads::SELECTED_RUN_SIGNAL_INPUT];
        yield 'signal-with-start' => ['/workflows/wf/signal-with-start/go',
            static fn (Client $client) => $client->signalWithStart('greeter', 'wf', 'q', 'go', [$value], [$value]),
            ['signal_input'], AvroJsonPayloads::SIGNAL_WITH_START_INPUT];
        yield 'update' => ['/workflows/wf/update/set',
            static fn (Client $client) => $client->updateWorkflowReceipt('wf', 'set', [$value], 'accepted'), ['input'],
            AvroJsonPayloads::UPDATE_INPUT];
        yield 'selected-run update' => ['/workflows/wf/runs/run-1/update/set',
            static fn (Client $client) => $client->updateWorkflowReceipt('wf', 'set', [$value], 'accepted', runId: 'run-1'),
            ['input'], AvroJsonPayloads::UPDATE_INPUT];
        yield 'message-stream append' => ['/workflows/wf/message-streams/inbox/messages',
            static fn (Client $client) => $client->appendMessageStream('wf', 'inbox', 'message-1', [$value]), ['input'],
            AvroJsonPayloads::MESSAGE_STREAM_INPUT];
        yield 'activity complete' => ['/worker/activity-tasks/at-1/complete',
            static fn (Client $client) => $client->completeActivityTask('at-1', 'attempt-1', 'worker-1', $value), ['result'],
            AvroJsonPayloads::ACTIVITY_WORKER_INPUT];
        yield 'activity fail' => ['/worker/activity-tasks/at-1/fail',
            static fn (Client $client) => $client->failActivityTask('at-1', 'attempt-1', 'worker-1', 'boom', details: $value),
            ['failure', 'details'], AvroJsonPayloads::ACTIVITY_WORKER_INPUT];
        yield 'activity heartbeat' => ['/worker/activity-tasks/at-1/heartbeat',
            static fn (Client $client) => $client->heartbeatActivityTask('at-1', 'attempt-1', 'worker-1', $envelope),
            ['details'], AvroJsonPayloads::ACTIVITY_WORKER_INPUT];
        yield 'workflow-task complete' => ['/worker/workflow-tasks/wt-1/complete',
            static fn (Client $client) => $client->completeWorkflowTask('wt-1', 'worker-1', 1,
                [['type' => 'start_timer', 'delay_seconds' => 5], ['type' => 'complete_workflow', 'result' => $envelope]]),
            ['commands', 1, 'result'], AvroJsonPayloads::WORKFLOW_WORKER_INPUT];
        yield 'activity continuation' => ['/worker/activity-tasks/at-1/continuation/complete',
            static fn (Client $client) => $client->completeActivityTaskWithContinuation('at-1', 'attempt-1', 'worker-1', $value,
                ['worker_id' => 'worker-1', 'task_queue' => 'q', 'poll_request_id' => 'poll-1', 'timeout_seconds' => 0,
                    'history_page_size' => 100, 'task_kinds' => ['workflow']],
                ['version' => 1, 'history_through_sequence' => 3, 'history_last_event_id' => 'e-3',
                    'commands' => [['type' => 'schedule_activity', 'activity_type' => 'next', 'arguments' => $envelope]]]),
            ['continuation', 'commands', 0, 'arguments'], AvroJsonPayloads::WORKFLOW_WORKER_INPUT];
        yield 'query-task complete' => ['/worker/query-tasks/qt-1/complete',
            static fn (Client $client) => $client->completeQueryTask('qt-1', 'worker-1', 1, $value), ['result_envelope'],
            AvroJsonPayloads::WORKFLOW_WORKER_INPUT];
    }

    /**
     * @param \Closure(Client): mixed $call
     * @param list<int|string> $slot
     */
    #[DataProvider('routes')]
    public function testEachCoveredRouteSendsAvroJsonOnlyWhenItsMemberIsAdvertised(
        string $path, \Closure $call, array $slot, string $member,
    ): void {
        // The Avro JSON reads back to the SDK's own bytes: members in PHP order, `b` before `a` (server#1794).
        $own = self::codec()->encode(['b' => [1, 2.5], 'a' => null]);

        $call($this->client());
        $body = $this->sent($path)[0]['body'];
        $sent = self::at($body, $slot);
        $expected = $slot === ['details'] || $slot === ['commands', 1, 'result'] || $slot === ['result_envelope']
            || $slot === ['continuation', 'commands', 0, 'arguments'] || $slot === ['result'] || $slot === ['failure', 'details']
            ? $own : self::codec()->encode([['b' => [1, 2.5], 'a' => null]]);
        self::assertAvroJson($sent, $expected);
        self::assertNotSame(AvroPayloadCodec::canonicalize($expected), $expected);
        self::assertMatchesRegularExpression('/"entries":\{"b":.*,"a":/', JsonDocument::encode($sent));
        // One discovery read; signal-with-start's own capability read serves both.
        self::assertSame(1, $this->discoveryReads());
        if ($member === AvroJsonPayloads::SIGNAL_WITH_START_INPUT) {
            self::assertBinary($body['input']);
        }
        if ($slot === ['result_envelope']) {
            // The plain display projection stays plain JSON.
            self::assertSame(['b' => [1, 2.5], 'a' => null], $body['result']);
        }
        if ($path === '/worker/activity-tasks/at-1/continuation/complete') {
            // Its speculative replay already read the SDK's own bytes.
            self::assertBinary($body['result']);
        }

        // Advertised members other than this route's do not count.
        $this->requests = [];
        $this->members = array_values(array_diff(self::INGRESS, [$member]));
        $call($this->client());
        self::assertBinary(self::at($this->sent($path)[0]['body'], $slot));

        // Without the opt-in nothing converts and discovery is never read for it.
        $this->requests = [];
        $this->members = self::INGRESS;
        $call($this->client(false));
        self::assertBinary(self::at($this->sent($path)[0]['body'], $slot));
        self::assertSame($member === AvroJsonPayloads::SIGNAL_WITH_START_INPUT ? 1 : 0, $this->discoveryReads());
    }

    public function testPayloadsWithoutAReviewedGateStayBinary(): void
    {
        $client = $this->client();
        $client->startWorkflow('greeter', 'wf', 'q', [['a' => 1]]);
        $this->answers['/workflows/wf/query/state'] = ['result_envelope' => self::codec()->envelope('ok')];
        $client->queryWorkflow('wf', 'state', [['a' => 1]]);
        $this->answers['/workflows/wf/runs/run-1/streams/events/items'] = ['stream' => [], 'accepted_offsets' => [0]];
        $client->appendWorkflowStream('wf', 'run-1', 'events', [new WorkflowStreamAppendItem(['a' => 1])]);
        foreach ($this->requests as $request) {
            self::assertStringNotContainsString('avro-json', JsonDocument::encode($request['body']), $request['path']);
        }
        self::assertSame(0, $this->discoveryReads());
        // Schedules and other routes have no member at all.
        self::assertNull(AvroJsonPayloads::route('POST', '/schedules', ['action' => ['input' => self::codec()->envelope(1)]]));
        self::assertNull(AvroJsonPayloads::route('POST', '/workflows/wf/query/state', ['input' => self::codec()->envelope(1)]));
        self::assertNull(AvroJsonPayloads::route('GET', '/workflows/wf/signal/go', ['input' => self::codec()->envelope(1)]));
    }

    public function testUnkeyedCommandsAndExternalOrProtectedPayloadsStayBinary(): void
    {
        $envelope = self::codec()->envelope(1);
        self::assertNull(AvroJsonPayloads::route('POST', '/workflows/wf/signal/go', ['input' => $envelope]));
        self::assertNull(AvroJsonPayloads::route('POST', '/workflows/wf/update/u', ['input' => $envelope, 'request_id' => '']));
        self::assertNull(AvroJsonPayloads::route('POST', '/workflows/wf/message-streams/s/messages', ['input' => $envelope]));
        self::assertNull(AvroJsonPayloads::route('POST', '/workflows/wf/signal-with-start/go', ['signal_input' => $envelope]));
        $protected = ['codec' => 'avro', 'blob' => base64_encode("\xc3\x01".hex2bin('0ba70c3fd6c311ca')."\x00")];
        $external = ['codec' => 'avro', 'reference' => ['schema' => 'durable-workflow.v2.external-payload-reference.v1']];
        $slots = [['commands', 0, 'result'], ['commands', 1, 'result'], ['commands', 2, 'result'], ['commands', 3, 'result']];
        [$body, $count] = AvroJsonPayloads::convert(['commands' => [
            ['type' => 'complete_workflow', 'result' => $protected],
            ['type' => 'complete_workflow', 'result' => $external],
            ['type' => 'complete_workflow', 'result' => $envelope['blob']],
            ['type' => 'complete_workflow', 'result' => $envelope + ['extra' => true]],
        ]], $slots, AvroJsonPayloads::DEFAULT_PAYLOAD_LIMIT);
        self::assertSame(0, $count);
        self::assertSame($protected, $body['commands'][0]['result']);
        // Values workflow code reads back before the Server stores them keep the SDK's own bytes.
        self::assertSame([['commands', 0, 'arguments'], ['commands', 2, 'request_payload']],
            AvroJsonPayloads::route('POST', '/worker/workflow-tasks/t/cancellation-scopes/checkpoint', ['commands' => [
                ['type' => 'record_local_activity', 'arguments' => $envelope, 'result' => $envelope],
                ['type' => 'record_side_effect', 'result' => $envelope],
                ['type' => 'start_service_operation', 'request_payload' => $envelope],
            ]])[1]);
        // A payload-named member of a command type without that member is not admitted.
        self::assertSame([['commands', 1, 'result']], AvroJsonPayloads::route('POST', '/worker/workflow-tasks/t/complete',
            ['commands' => [['type' => 'start_timer', 'result' => $envelope], ['type' => 'complete_update', 'result' => $envelope]]])[1]);
    }

    public function testAPayloadWhoseAvroJsonIsTooLargeStaysBinary(): void
    {
        $this->payloadLimit = 400;
        $client = $this->client();
        $client->signalWorkflow('wf', 'go', [str_repeat('x', 300)]);
        $client->signalWorkflow('wf', 'go', ['small']);
        self::assertBinary($this->sent('/workflows/wf/signal/go')[0]['body']['input']);
        self::assertSame('avro-json', $this->sent('/workflows/wf/signal/go')[1]['body']['input']['codec']);
    }

    public function testAConvertedRequestMayNotOutgrowItsBudget(): void
    {
        $binary = ['input' => self::codec()->envelope([1])];
        [$converted] = AvroJsonPayloads::convert($binary, [['input']], AvroJsonPayloads::DEFAULT_PAYLOAD_LIMIT);
        self::assertTrue(AvroJsonPayloads::fits($binary, $converted, 10_000));
        self::assertFalse(AvroJsonPayloads::fits($binary, $converted, 10));
        self::assertTrue(AvroJsonPayloads::fits($converted, $converted, 10));
    }

    public function testDiscoveryIsReadOnceForEveryRouteAndRefreshedByClusterInfo(): void
    {
        $client = $this->client();
        $client->signalWorkflow('wf', 'go', [1]);
        $client->updateWorkflowReceipt('wf', 'u', [1], 'accepted');
        $client->appendMessageStream('wf', 's', 'm-1', [1]);
        self::assertSame(1, $this->discoveryReads());
        $this->members = [];
        $client->clusterInfo();
        $client->signalWorkflow('wf', 'go', [1]);
        self::assertSame(2, $this->discoveryReads());
        self::assertBinary(array_reverse($this->sent('/workflows/wf/signal/go'))[0]['body']['input']);
    }

    /** @return iterable<string, array{mixed}> */
    public static function descriptors(): iterable
    {
        yield 'true' => [true];
        yield 'version 2' => [['supported' => true, 'version' => 2]];
        yield 'string version' => [['supported' => true, 'version' => '1']];
        yield 'supported 1' => [['supported' => 1, 'version' => 1]];
        yield 'unsupported' => [['supported' => false, 'version' => 1]];
        yield 'null' => [null];
    }

    #[DataProvider('descriptors')]
    public function testOnlyAnExactVersion1DescriptorCounts(mixed $descriptor): void
    {
        self::assertTrue(AvroJsonPayloads::advertised(self::ADVERTISED));
        self::assertTrue(AvroJsonPayloads::advertised(['supported' => true, 'version' => 1, 'extra' => 'kept']));
        self::assertFalse(AvroJsonPayloads::advertised($descriptor));
        self::assertFalse(AvroJsonPayloads::ingressAdvertised(['capabilities' => [AvroJsonPayloads::SIGNAL_INPUT => $descriptor]],
            AvroJsonPayloads::SIGNAL_INPUT));
    }

    public function testTheOptionIsOffByDefaultAndReachesDerivedAndFrameworkClients(): void
    {
        self::assertFalse((new Client('https://server.example'))->avroJson);
        $client = new Client('https://server.example', avroJson: true);
        self::assertTrue($client->withNamespace('other')->avroJson);
        self::assertTrue($client->withMetrics(new \DurableWorkflow\Metrics\NoopMetricsRecorder())->avroJson);
        $configuration = ServiceConfiguration::fromArray(['endpoint' => 'https://server.example', 'task_queue' => 'q',
            'credentials' => ['token' => 'shared-token'], 'avro_json' => true]);
        self::assertTrue($configuration->controlClient()->avroJson);
        self::assertTrue($configuration->workerClient()->avroJson);
        self::assertFalse(ServiceConfiguration::fromArray(['endpoint' => 'https://server.example', 'task_queue' => 'q'])
            ->controlClient()->avroJson);
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('avro_json must be true or false');
        ServiceConfiguration::fromArray(['endpoint' => 'https://server.example', 'task_queue' => 'q', 'avro_json' => '1']);
    }

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function codecRefusals(): iterable
    {
        yield 'reason' => [['reason' => 'unsupported_payload_codec', 'message' => 'The payload codec is not supported.']];
        yield 'validation_failed message' => [['reason' => 'validation_failed',
            'message' => 'unsupported_payload_codec: avro-json is not enabled.', 'errors' => []]];
        yield 'validation_failed errors' => [['reason' => 'validation_failed', 'message' => 'The given data was invalid.',
            'errors' => ['input.codec' => ['unsupported_payload_codec: avro-json is not enabled.']]]];
        yield 'validation_errors' => [['reason' => 'validation_failed', 'message' => 'The given data was invalid.',
            'validation_errors' => ['commands.0.result.codec' => 'unsupported_payload_codec']]];
    }

    /** @param array<string, mixed> $details */
    #[DataProvider('codecRefusals')]
    public function testACodecRefusalIsResentOnceAsBinaryAndTheRouteWaitsForDiscovery(array $details): void
    {
        $refusals = 0;
        $this->refuse = static function (string $path, ?array $body, bool $converted) use (&$refusals, $details): ?\Throwable {
            if ($converted && $refusals === 0) {
                ++$refusals;

                return new TransportException('refused', 422, $details);
            }

            return null;
        };
        $client = $this->client();
        $receipt = $client->signalWorkflow('wf', 'go', [['a' => 1]], requestId: 'signal-1');
        self::assertSame('signal-1', $receipt['request_id']);
        [$first, $resend] = $this->sent('/workflows/wf/signal/go');
        self::assertSame('avro-json', $first['body']['input']['codec']);
        self::assertBinary($resend['body']['input']);
        self::assertSame('signal-1', $resend['body']['request_id']);
        self::assertSame(self::codec()->encode([['a' => 1]]), $resend['body']['input']['blob']);

        // The member stays binary, with no second refusal, until discovery is read again.
        $client->signalWorkflow('wf', 'go', [1]);
        self::assertBinary($this->sent('/workflows/wf/signal/go')[2]['body']['input']);
        $client->updateWorkflowReceipt('wf', 'u', [1], 'accepted');
        self::assertSame('avro-json', $this->sent('/workflows/wf/update/u')[0]['body']['input']['codec']);
        $client->clusterInfo();
        $client->signalWorkflow('wf', 'go', [1]);
        self::assertSame('avro-json', $this->sent('/workflows/wf/signal/go')[3]['body']['input']['codec']);
        self::assertSame(1, $refusals);
    }

    public function testAWorkerOutcomeRefusalIsResentUnderTheSameLease(): void
    {
        $this->refuse = static fn (string $path, ?array $body, bool $converted): ?\Throwable => $converted
            ? new TransportException('refused', 422, ['reason' => 'validation_failed', 'message' => 'The given data was invalid.',
                'errors' => ['commands.0.result.codec' => ['unsupported_payload_codec: avro-json is not enabled.']]])
            : null;
        $client = $this->client();
        $client->completeWorkflowTask('wt-1', 'worker-1', 3, [['type' => 'complete_workflow', 'result' => self::codec()->envelope('done')]]);
        [$first, $resend] = $this->sent('/worker/workflow-tasks/wt-1/complete');
        self::assertSame('avro-json', $first['body']['commands'][0]['result']['codec']);
        self::assertBinary($resend['body']['commands'][0]['result']);
        self::assertSame(['worker-1', 3], [$resend['body']['lease_owner'], $resend['body']['workflow_task_attempt']]);

        // A member refused on one route keeps its other routes binary too.
        $client->completeQueryTask('qt-1', 'worker-1', 1, 'answer');
        self::assertBinary($this->sent('/worker/query-tasks/qt-1/complete')[0]['body']['result_envelope']);
        self::assertCount(1, $this->sent('/worker/query-tasks/qt-1/complete'));
    }

    /** @return iterable<string, array{TransportException}> */
    public static function otherRefusals(): iterable
    {
        yield 'other validation' => [new TransportException('invalid', 422, ['reason' => 'validation_failed',
            'message' => 'The input field is required.', 'errors' => ['input' => ['The input field is required.']]])];
        yield 'invalid avro json' => [new TransportException('invalid', 422, ['reason' => 'invalid_avro_json_request'])];
        yield 'too large' => [new TransportException('too large', 413, ['reason' => 'avro_json_payload_too_large'])];
        yield 'codec unavailable' => [new TransportException('unavailable', 503, ['reason' => 'avro_json_codec_unavailable'])];
        yield 'conflict' => [new TransportException('conflict', 409, ['reason' => 'unsupported_payload_codec'])];
    }

    #[DataProvider('otherRefusals')]
    public function testOtherRefusalsAreReportedWithoutAResend(TransportException $refusal): void
    {
        $this->refuse = static fn (string $path, ?array $body, bool $converted): ?\Throwable => $converted ? $refusal : null;
        try {
            $this->client()->signalWorkflow('wf', 'go', [1]);
            self::fail('The refusal was not reported.');
        } catch (ServerException $error) {
            self::assertSame($refusal->status, $error->status);
        }
        self::assertCount(1, $this->sent('/workflows/wf/signal/go'));
    }

    public function testABinaryRequestRefusedForItsCodecIsNotResent(): void
    {
        $this->refuse = static fn (): \Throwable => new TransportException('refused', 422, ['reason' => 'unsupported_payload_codec']);
        foreach ([false, true] as $avroJson) {
            $this->requests = [];
            $this->members = $avroJson ? [] : self::INGRESS;
            try {
                $this->client($avroJson)->heartbeatActivityTask('at-1', 'attempt-1', 'worker-1', self::codec()->envelope(1));
                self::fail('The refusal was not reported.');
            } catch (ServerException $error) {
                self::assertSame('unsupported_payload_codec', $error->reason);
            }
            self::assertCount(1, $this->sent('/worker/activity-tasks/at-1/heartbeat'));
        }
    }

    public function testPlainJsonHeartbeatDetailsStayPlain(): void
    {
        $this->client()->heartbeatActivityTask('at-1', 'attempt-1', 'worker-1', ['progress' => 3]);
        self::assertSame(['progress' => 3], $this->sent('/worker/activity-tasks/at-1/heartbeat')[0]['body']['details']);
        self::assertSame(0, $this->discoveryReads());
    }

    public function testTheNormalizerReplacesEveryAvroJsonEnvelopeWithTheStoredBinary(): void
    {
        $codec = self::codec();
        $datum = AvroJsonCodec::blobToDatum($codec->encode(['z' => 1, 'a' => [true]]));
        $answer = json_decode(JsonDocument::encode([
            'task' => ['arguments' => ['codec' => 'avro-json', 'value' => $datum],
                'history_events' => [['payload' => ['result' => ['codec' => 'avro-json', 'value' => $datum],
                    'kept' => $codec->envelope(['z' => 1, 'a' => [true]]), 'memo' => ['codec' => 'json-ish']]]]],
            'server_capabilities' => ['x' => true],
        ]), true);
        $normalized = AvroJsonPayloads::normalize($answer);
        // Members in the order received, not sorted: the frame the Server stored (server#1794).
        $stored = $codec->encode(['z' => 1, 'a' => [true]]);
        self::assertNotSame($codec->encode(['a' => [true], 'z' => 1]), $stored);
        self::assertSame(['codec' => 'avro', 'blob' => $stored], $normalized['task']['arguments']);
        self::assertSame(['codec' => 'avro', 'blob' => $stored], $normalized['task']['history_events'][0]['payload']['result']);
        self::assertSame($answer['task']['history_events'][0]['payload']['kept'], $normalized['task']['history_events'][0]['payload']['kept']);
        self::assertSame(['codec' => 'json-ish'], $normalized['task']['history_events'][0]['payload']['memo']);
        self::assertSame($answer['server_capabilities'], $normalized['server_capabilities']);
    }

    public function testAnInvalidAvroJsonAnswerIsRefusedBeforeTheSdkReadsIt(): void
    {
        foreach ([['codec' => 'avro-json', 'value' => ['value' => 7]], ['codec' => 'avro-json', 'value' => ['value' => null], 'x' => 1],
            ['codec' => 'avro-json']] as $payload) {
            $this->answers['/worker/workflow-tasks/poll'] = ['poll_status' => 'leased', 'task' => ['arguments' => $payload]];
            try {
                $this->client()->pollWorkflowTaskResponse('worker-1', 'q', 0);
                self::fail('An invalid Avro JSON answer was accepted.');
            } catch (ServerException $error) {
                self::assertSame('invalid_avro_json_payload', $error->reason);
            }
        }
    }

    /**
     * server#1794: a worker lists `avro_json_workflow_task_responses_v2` where discovery advertises it with
     * version 2, never the v1 flag, and proves the confirmed registration with its token.
     */
    public function testAWorkerAsksForAvroJsonResponsesV2AndProvesItsRegistration(): void
    {
        $client = $this->client();
        $client->registerWorker('worker-1', 'q', ['greeter'], ['greet']);
        $registration = $this->sent('/worker/register')[0]['body'];
        self::assertContains('avro_json_workflow_task_responses_v2', $registration['capabilities']);
        self::assertNotContains('avro_json_workflow_task_responses_v1', $registration['capabilities']);
        self::assertArrayNotHasKey(AvroJsonPayloads::WORKFLOW_TASK_RESPONSES, $registration['capability_manifest']);
        self::assertArrayNotHasKey(AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1, $registration['capability_manifest']);

        $client->pollWorkflowTaskResponse('worker-1', 'q', 0);
        $client->workflowTaskHistory('wt-1', 'worker-1', 1, 'page-2');
        $client->completeWorkflowTask('wt-1', 'worker-1', 1, [['type' => 'complete_workflow', 'result' => self::codec()->envelope(1)]]);
        $client->completeActivityTask('at-1', 'attempt-1', 'worker-1', 1);
        $client->activityContinuationHistory('at-1', 'attempt-1', 'worker-1');
        $client->pollQueryTaskResponse('worker-1', 'q', 0);
        foreach (['/worker/workflow-tasks/poll', '/worker/workflow-tasks/wt-1/history', '/worker/workflow-tasks/wt-1/complete',
            '/worker/activity-tasks/at-1/complete', '/worker/activity-tasks/at-1/continuation/history', '/worker/query-tasks/poll'] as $path) {
            self::assertSame(self::TOKEN, $this->sent($path)[0]['body']['registration_token'] ?? null, $path);
        }
        // Requests whose answers carry no workflow task never carry it, and other workers' requests neither.
        $client->heartbeatActivityTask('at-1', 'attempt-1', 'worker-1', []);
        $client->pollActivityTaskResponse('worker-1', 'q', 0);
        $client->pollWorkflowTaskResponse('worker-2', 'q', 0);
        self::assertArrayNotHasKey('registration_token', $this->sent('/worker/activity-tasks/at-1/heartbeat')[0]['body']);
        self::assertArrayNotHasKey('registration_token', $this->sent('/worker/activity-tasks/poll')[0]['body']);
        self::assertArrayNotHasKey('registration_token', $this->sent('/worker/workflow-tasks/poll')[1]['body']);
    }

    /** @return iterable<string, array{string, bool, bool}> case => [case, lists v2, keeps the token] */
    public static function registrationCases(): iterable
    {
        yield 'advertised and confirmed' => ['advertised and confirmed', true, true];
        yield 'caller lists v1' => ['caller lists v1', true, true];
        yield 'not opted in' => ['not opted in', false, false];
        yield 'only v1 advertised' => ['only v1 advertised', false, false];
        yield 'v2 advertised as version 1' => ['v2 advertised as version 1', false, false];
        yield 'v2 not supported' => ['v2 not supported', false, false];
        yield 'not advertised' => ['not advertised', false, false];
        yield 'not confirmed' => ['not confirmed', true, false];
        yield 'confirmed only for v1' => ['confirmed only for v1', true, false];
        yield 'receipt does not list v2' => ['receipt does not list v2', true, false];
        yield 'no workflows' => ['no workflows', false, false];
    }

    #[DataProvider('registrationCases')]
    public function testAvroJsonResponsesNeedTheOptInTheV2DescriptorAndTheAcknowledgement(string $case, bool $listed, bool $token): void
    {
        $this->responses = match ($case) {
            'only v1 advertised' => [AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1 => self::ADVERTISED],
            'v2 advertised as version 1' => [AvroJsonPayloads::WORKFLOW_TASK_RESPONSES => self::ADVERTISED],
            'v2 not supported' => [AvroJsonPayloads::WORKFLOW_TASK_RESPONSES => ['supported' => false, 'version' => 2]],
            'not advertised' => [],
            default => self::RESPONSES,
        };
        $this->confirmed = match ($case) {
            'not confirmed' => [],
            'confirmed only for v1' => [AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1 => self::ADVERTISED],
            default => null,
        };
        if ($case === 'receipt does not list v2') {
            $this->receiptCapabilities = [AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1];
        }
        $client = $this->client($case !== 'not opted in');
        if ($case === 'caller lists v1') {
            $client->registerWorker('worker-1', 'q', ['greeter'], ['greet'],
                capabilities: ['query_tasks', AvroJsonPayloads::WORKFLOW_TASK_RESPONSES_V1]);
        } else {
            $client->registerWorker('worker-1', 'q', $case === 'no workflows' ? [] : ['greeter'], ['greet']);
        }
        $capabilities = $this->sent('/worker/register')[0]['body']['capabilities'] ?? [];
        self::assertSame($listed, in_array('avro_json_workflow_task_responses_v2', $capabilities, true));
        self::assertNotContains('avro_json_workflow_task_responses_v1', $capabilities);
        $client->pollWorkflowTaskResponse('worker-1', 'q', 0);
        self::assertSame($token ? self::TOKEN : null, $this->sent('/worker/workflow-tasks/poll')[0]['body']['registration_token'] ?? null);
    }

    public function testDeregistrationForgetsTheTokenAndClonesShareIt(): void
    {
        $client = $this->client();
        $client->registerWorker('worker-1', 'q', ['greeter'], []);
        $clone = $client->withMetrics(new \DurableWorkflow\Metrics\NoopMetricsRecorder());
        $clone->pollWorkflowTaskResponse('worker-1', 'q', 0);
        self::assertSame(self::TOKEN, $this->sent('/worker/workflow-tasks/poll')[0]['body']['registration_token'] ?? null);
        $this->answers['/worker/registrations/worker-1/deregister'] = ['worker_id' => 'worker-1',
            'registration_token' => self::TOKEN, 'outcome' => 'deregistered', 'recovered_workflow_task_count' => 0];
        $client->deregisterWorkerRegistration('worker-1', self::TOKEN);
        $clone->pollWorkflowTaskResponse('worker-1', 'q', 0);
        self::assertArrayNotHasKey('registration_token', $this->sent('/worker/workflow-tasks/poll')[1]['body']);
    }

    public function testTokensGoOnlyToTheRequestsTheContractLists(): void
    {
        $tokens = ['worker-1' => self::TOKEN];
        foreach (['/worker/workflow-tasks/poll', '/worker/workflow-tasks/offers', '/worker/query-tasks/poll',
            '/worker/update-validation-tasks/poll'] as $path) {
            self::assertSame(self::TOKEN, AvroJsonPayloads::withRegistrationToken('POST', $path, ['worker_id' => 'worker-1'], $tokens)['registration_token'] ?? null, $path);
        }
        foreach (['/worker/workflow-tasks/t/history', '/worker/workflow-tasks/t/complete', '/worker/activity-tasks/t/complete',
            '/worker/activity-tasks/t/continuation/complete', '/worker/activity-tasks/t/continuation/history'] as $path) {
            self::assertSame(self::TOKEN, AvroJsonPayloads::withRegistrationToken('POST', $path, ['lease_owner' => 'worker-1'], $tokens)['registration_token'] ?? null, $path);
        }
        foreach (['/worker/activity-tasks/poll', '/worker/activity-tasks/t/heartbeat', '/worker/activity-tasks/t/fail',
            '/worker/workflow-tasks/t/fail', '/worker/workflow-tasks/t/heartbeat', '/worker/query-tasks/t/complete', '/worker/heartbeat'] as $path) {
            self::assertArrayNotHasKey('registration_token', AvroJsonPayloads::withRegistrationToken('POST', $path,
                ['worker_id' => 'worker-1', 'lease_owner' => 'worker-1'], $tokens), $path);
        }
        self::assertSame('other', AvroJsonPayloads::withRegistrationToken('POST', '/worker/workflow-tasks/poll',
            ['worker_id' => 'worker-1', 'registration_token' => 'other'], $tokens)['registration_token']);
        self::assertArrayNotHasKey('registration_token', AvroJsonPayloads::withRegistrationToken('GET', '/worker/workflow-tasks/poll',
            ['worker_id' => 'worker-1'], $tokens));
    }

    public function testAWorkerRunsAWorkflowFromAnAvroJsonPollAnswerAndAnswersWithAnAvroJsonCommand(): void
    {
        $codec = self::codec();
        $input = AvroJsonCodec::blobToDatum($codec->encode([['name' => 'Ada', 'tags' => ['x' => -0.0, 'a' => "\u{e9}"]]]));
        $polls = 0;
        $completion = null;
        $this->refuse = function (string $path, ?array $body) use (&$polls, &$completion, $input): ?\Throwable {
            if ($path === '/worker/workflow-tasks/poll') {
                $this->answers[$path] = ++$polls === 1 ? ['poll_status' => 'leased', 'task' => [
                    'task_id' => 'wt-1', 'workflow_task_attempt' => 1, 'lease_owner' => 'worker-1',
                    'workflow_id' => 'wf', 'run_id' => 'run-1', 'workflow_type' => 'greeter', 'payload_codec' => 'avro',
                    'arguments' => ['codec' => 'avro-json', 'value' => $input], 'history_events' => [],
                ]] : ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }
            if ($path === '/worker/workflow-tasks/wt-1/complete') {
                $completion = $body;
            }
            if (in_array($path, ['/worker/activity-tasks/poll', '/worker/query-tasks/poll'], true)) {
                $this->answers[$path] = ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped'];
            }

            return null;
        };
        $this->answers['/worker/workflow-tasks/wt-1/heartbeat'] = ['task_id' => 'wt-1', 'workflow_task_attempt' => 1,
            'lease_owner' => 'worker-1', 'renewed' => true];
        $worker = new Worker($this->client(), 'q', workerId: 'worker-1');
        $seen = null;
        $worker->registerWorkflow('greeter', static function (WorkflowContext $context, array $person) use (&$seen): array {
            $seen = array_keys($person['tags']);
            $effect = $context->sideEffect(static fn (): array => ['b' => 1, 'a' => 2]);

            return ['greeting' => 'Hello '.$person['name'], 'tags' => $person['tags'], 'effect' => $effect];
        });
        $worker->run(0);

        // The worker asked for v2 Avro JSON answers and proved its registration (server#1794).
        $capabilities = $this->sent('/worker/register')[0]['body']['capabilities'];
        self::assertContains('avro_json_workflow_task_responses_v2', $capabilities);
        self::assertNotContains('avro_json_workflow_task_responses_v1', $capabilities);
        self::assertSame(self::TOKEN, $this->sent('/worker/workflow-tasks/poll')[0]['body']['registration_token'] ?? null);
        // The Avro JSON input reached workflow code in member order, not sorted.
        self::assertSame(['x', 'a'], $seen);
        self::assertIsArray($completion);
        self::assertSame(self::TOKEN, $completion['registration_token'] ?? null);
        $commands = array_column($completion['commands'], null, 'type');
        // The side-effect result stays the SDK's own binary; the workflow result goes as Avro JSON in PHP order.
        self::assertSame($codec->encode(['b' => 1, 'a' => 2]), $commands['record_side_effect']['result']);
        $result = $commands['complete_workflow']['result'];
        self::assertSame('avro-json', $result['codec']);
        $decoded = $codec->decode(AvroJsonCodec::datumToBlob($result['value']));
        self::assertSame('Hello Ada', $decoded['greeting']);
        self::assertSame(['x', 'a'], array_keys($decoded['tags']));
        self::assertSame(['b', 'a'], array_keys($decoded['effect']));
        self::assertSame('-0', (string) $decoded['tags']['x']);
    }
}
