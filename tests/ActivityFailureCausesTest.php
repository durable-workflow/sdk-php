<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\ActivityFailureCause;
use DurableWorkflow\Exception\FailureCause;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Failure\ActivityFailureCauses;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Tests\Support\Registration;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ActivityExecutionFailure;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/** Server #1477: portable activity failure causes, producer and live reader. */
final class ActivityFailureCausesTest extends TestCase
{
    private const DESCRIPTOR = ['version' => 1, 'max_causes' => 8, 'max_encoded_bytes' => 16384,
        'max_type_bytes' => 128, 'max_message_bytes' => 2048];

    /** @return array<string, mixed> */
    private static function fixture(): array
    {
        // Byte copy of durable-workflow/.github conformance/failures/activity-failure-causes-v1.json.
        return json_decode((string) file_get_contents(__DIR__.'/fixtures/activity-failure-causes-v1.json'), true,
            flags: JSON_THROW_ON_ERROR);
    }

    /** The shared fixture's chain under the outer classified failure. */
    private static function sharedFailure(bool $nonRetryable = false): ActivityFailure
    {
        [$first, $second] = self::fixture()['causes'];

        return new ActivityFailure('ledger.limit_exceeded', 'The ledger limit was exceeded', 7, $nonRetryable,
            new FailureCause($first['type'], $first['message'], new FailureCause($second['type'], $second['message'])));
    }

    public function testTheSharedTwoCauseVectorKeepsItsOrderAndMeasures173Bytes(): void
    {
        $fixture = self::fixture();
        $list = ActivityFailureCauses::bound(ActivityFailureCauses::chain(self::sharedFailure()));
        self::assertSame($fixture['causes'], $list);
        self::assertSame($fixture['encoded_causes_bytes'], ActivityFailureCauses::encodedBytes($list));
        self::assertSame(173, ActivityFailureCauses::encodedBytes($list));
    }

    /** @return iterable<string, array{mixed, bool}> */
    public static function descriptors(): iterable
    {
        yield 'version 1' => [['activity_failure_cause_chain' => self::DESCRIPTOR], true];
        yield 'absent' => [[], false];
        yield 'not an object' => [['activity_failure_cause_chain' => true], false];
        yield 'a list' => [['activity_failure_cause_chain' => [1, 8]], false];
        yield 'version 2' => [['activity_failure_cause_chain' => ['version' => 2] + self::DESCRIPTOR], false];
        yield 'string version' => [['activity_failure_cause_chain' => ['version' => '1'] + self::DESCRIPTOR], false];
        yield 'missing bound' => [['activity_failure_cause_chain' => array_diff_key(self::DESCRIPTOR, ['max_causes' => 1])], false];
        yield 'zero bound' => [['activity_failure_cause_chain' => ['max_type_bytes' => 0] + self::DESCRIPTOR], false];
        yield 'float bound' => [['activity_failure_cause_chain' => ['max_causes' => 8.0] + self::DESCRIPTOR], false];
        yield 'no capabilities' => [null, false];
    }

    #[DataProvider('descriptors')]
    public function testCausesAreSentOnlyUnderAVersionOneDescriptor(mixed $capabilities, bool $sent): void
    {
        $transport = new FakeTransport(handler: static fn (string $method, string $uri): array => str_ends_with($uri, '/worker/register')
            ? Registration::accepted() + ($capabilities === null ? [] : ['server_capabilities' => $capabilities])
            : ['recorded' => true]);
        $client = new Client('https://server.example', transport: $transport);
        $client->registerWorker('owner', 'queue', [], ['activity']);
        $client->failActivityTask('task', 'attempt', 'owner', 'The ledger limit was exceeded', 'ledger.limit_exceeded',
            causes: ActivityFailureCauses::chain(self::sharedFailure()));
        $failure = $transport->requests[1]['body']['failure'];
        self::assertSame('ledger.limit_exceeded', $failure['type']);
        self::assertFalse($failure['non_retryable']);
        if ($sent) {
            self::assertSame(self::fixture()['causes'], $failure['causes']);
        } else {
            self::assertArrayNotHasKey('causes', $failure);
        }
    }

    public function testADescriptorCanOnlyNarrowTheVersionOneBounds(): void
    {
        $bounds = ActivityFailureCauses::descriptor(['activity_failure_cause_chain' => [
            'version' => 1, 'max_causes' => 1, 'max_encoded_bytes' => 99999, 'max_type_bytes' => 500, 'max_message_bytes' => 10,
        ]]);
        self::assertSame(['max_causes' => 1, 'max_encoded_bytes' => 16384, 'max_type_bytes' => 128, 'max_message_bytes' => 10], $bounds);
    }

    /** @return iterable<string, array{list<array{string, string}>, int, array<string, int>}> */
    public static function boundedChains(): iterable
    {
        $ok = ['a.type', 'message'];
        yield 'empty type stops' => [[$ok, ['', 'm'], $ok], 1, []];
        yield 'blank type stops' => [[$ok, [" \t", 'm'], $ok], 1, []];
        yield 'invisible-only message stops' => [[$ok, ['t', " \u{feff}\n"], $ok], 1, []];
        yield 'NUL stops' => [[$ok, ["t\0", 'm']], 1, []];
        yield 'NUL message stops' => [[['t', "m\0"], $ok], 0, []];
        yield 'invalid UTF-8 stops' => [[$ok, ['t', "\xff"]], 1, []];
        yield 'type over 128 bytes stops' => [[$ok, [str_repeat('t', 129), 'm']], 1, []];
        yield 'type of 128 bytes fits' => [[[str_repeat('t', 128), 'm']], 1, []];
        yield 'message over 2048 bytes stops' => [[$ok, ['t', str_repeat('é', 1025)]], 1, []];
        yield 'message of 2048 bytes fits' => [[['t', str_repeat('é', 1024)]], 1, []];
        yield 'surrounding whitespace is kept' => [[[' t ', " m\n"]], 1, []];
        yield 'nine causes keep eight' => [array_fill(0, 9, $ok), 8, []];
        yield 'narrow count' => [array_fill(0, 3, $ok), 2, ['max_causes' => 2]];
        yield 'narrow message' => [[$ok, ['t', 'longer than ten']], 1, ['max_message_bytes' => 10]];
        // Each entry encodes as {"type":"t","message":"<n>"} plus a separator.
        yield 'encoded size stops before overflow' => [array_fill(0, 8, ['t', str_repeat('m', 2040)]), 7, []];
        yield 'encoded size counts escapes' => [[['t', str_repeat("\x01", 10)], $ok], 1, ['max_encoded_bytes' => 89]];
    }

    /**
     * @param list<array{string, string}> $causes
     * @param array<string, int> $narrowed
     */
    #[DataProvider('boundedChains')]
    public function testTheLongestRepresentablePrefixIsKept(array $causes, int $kept, array $narrowed): void
    {
        $records = array_map(static fn (array $cause): ActivityFailureCause => new ActivityFailureCause(...$cause), $causes);
        $list = ActivityFailureCauses::bound($records, $narrowed + ActivityFailureCauses::V1_BOUNDS);
        self::assertCount($kept, $list);
        foreach ($list as $index => $entry) {
            self::assertSame(['type' => $causes[$index][0], 'message' => $causes[$index][1]], $entry);
        }
        self::assertLessThanOrEqual(($narrowed + ActivityFailureCauses::V1_BOUNDS)['max_encoded_bytes'],
            ActivityFailureCauses::encodedBytes($list));
    }

    public function testEscapedControlCharactersCountLikeTheServer(): void
    {
        // serde_json: \b \f \n \r \t short escapes, other controls \u00XX, literal non-ASCII, / and U+2028.
        self::assertSame(55, ActivityFailureCauses::encodedBytes([['type' => 't', 'message' => "\x08\x0c\n\r\t\x01\x1f/é\u{2028}"]]));
    }

    public function testTheChainStopsAtTheFirstNativeExceptionOrRepeatedLink(): void
    {
        $tail = new FailureCause('after.native', 'Not reached');
        $failure = new ActivityFailure('outer', 'Outer', previous: new FailureCause('first', 'First',
            new RuntimeException('Failed to connect', previous: $tail)));
        self::assertEquals([new ActivityFailureCause('first', 'First')], ActivityFailureCauses::chain($failure));

        self::assertSame([], ActivityFailureCauses::chain(new ActivityFailure('outer', 'Outer',
            previous: new RuntimeException('native', previous: $tail))));

        $cycle = new FailureCause('cycle', 'Cycle');
        (new \ReflectionProperty(\Exception::class, 'previous'))->setValue($cycle, $cycle);
        self::assertEquals([new ActivityFailureCause('cycle', 'Cycle')],
            ActivityFailureCauses::chain(new ActivityFailure('outer', 'Outer', previous: $cycle)));
    }

    /** @return iterable<string, array{int, string}> */
    public static function causeRefusals(): iterable
    {
        yield 'no live reader' => [409, 'activity_failure_causes_reader_unavailable'];
        yield 'producer encoding bug' => [422, 'invalid_activity_failure_causes'];
    }

    #[DataProvider('causeRefusals')]
    public function testARefusedListIsResentOnceWithoutCauses(int $status, string $reason): void
    {
        $observed = [];
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use ($status, $reason): array {
            if (str_ends_with($uri, '/worker/register')) {
                return Registration::accepted(['server_capabilities' => ['activity_failure_cause_chain' => self::DESCRIPTOR]]);
            }
            if (array_key_exists('causes', $body['failure'])) {
                throw new TransportException('refused', $status, ['reason' => $reason, 'recorded' => false,
                    'rule' => 'entry_shape', 'path' => 'failure.causes.0']);
            }

            return ['recorded' => true, 'outcome' => 'failed'];
        });
        $client = (new Client('https://server.example', transport: $transport))
            ->withActivityFailureCauseObserver(static function (ServerException $refusal) use (&$observed): void {
                $observed[] = [$refusal->status, $refusal->reason, $refusal->details['rule'] ?? null];
            });
        $client->registerWorker('owner', 'queue', [], ['activity']);
        $receipt = $client->failActivityTask('task', 'attempt', 'owner', 'The ledger limit was exceeded',
            'ledger.limit_exceeded', true, 7, causes: ActivityFailureCauses::chain(self::sharedFailure()));

        self::assertSame(['recorded' => true, 'outcome' => 'failed'], $receipt);
        self::assertSame([[$status, $reason, 'entry_shape']], $observed);
        $reports = array_slice($transport->requests, 1);
        self::assertCount(2, $reports);
        $withoutCauses = $reports[0]['body'];
        unset($withoutCauses['failure']['causes']);
        self::assertSame($withoutCauses, $reports[1]['body'], 'The same failure is resent without the list.');
        self::assertSame(self::fixture()['causes'], $reports[0]['body']['failure']['causes']);
    }

    public function testOtherRefusalsAreNotResent(): void
    {
        $transport = new FakeTransport(handler: static function (string $method, string $uri): array {
            if (str_ends_with($uri, '/worker/register')) {
                return Registration::accepted(['server_capabilities' => ['activity_failure_cause_chain' => self::DESCRIPTOR]]);
            }
            throw new TransportException('stale', 409, ['reason' => 'stale_attempt', 'recorded' => false]);
        });
        $client = new Client('https://server.example', transport: $transport);
        $client->registerWorker('owner', 'queue', [], ['activity']);
        try {
            $client->failActivityTask('task', 'attempt', 'owner', 'message', 'type',
                causes: [new ActivityFailureCause('t', 'm')]);
            self::fail('A stale attempt refusal was hidden.');
        } catch (ServerException $refusal) {
            self::assertSame('stale_attempt', $refusal->reason);
        }
        self::assertCount(2, $transport->requests);
    }

    public function testTheWorkerReportsTheNativeChainUnderTheUnchangedClassification(): void
    {
        $reports = [];
        $registration = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$reports, &$registration): array {
            if (str_ends_with($uri, '/worker/register')) {
                $registration = $body;

                return Registration::accepted(['protocol_version' => '1.20', 'server_capabilities' => [
                    'activity_failure_cause_chain' => self::DESCRIPTOR, 'cooperative_cancellation' => true]]);
            }
            if (str_ends_with($uri, '/cluster/info')) {
                return ['version' => '3.85.0', 'worker_protocol' => ['version' => '1.20', 'server_capabilities' => ['cooperative_cancellation' => true]]];
            }
            if (str_ends_with($uri, '/activity-tasks/poll')) {
                return ['task' => ['task_id' => 'task', 'activity_attempt_id' => 'attempt', 'lease_owner' => 'owner',
                    'activity_type' => 'ledger', 'attempt_number' => 1, 'payload_codec' => 'avro']];
            }
            if (str_ends_with($uri, '/fail')) {
                $reports[] = $body['failure'];

                return ['recorded' => true];
            }

            return ['task' => null];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'owner');
        $worker->registerActivity('ledger', static function (ActivityContext $context): never {
            // Shared fixture: an outer native wrapper is classified by the
            // innermost ActivityFailure, whose own chain carries the causes.
            throw new RuntimeException('Failed to post', previous: self::sharedFailure());
        });
        self::register($worker);
        self::assertTrue($worker->tick(0));

        self::assertNotContains('activity_failure_cause_chain_reader', $registration['capabilities'],
            'An activity-only worker does not claim to read workflow history.');
        self::assertCount(1, $reports);
        self::assertSame('ledger.limit_exceeded', $reports[0]['type']);
        self::assertSame('The ledger limit was exceeded', $reports[0]['message']);
        self::assertFalse($reports[0]['non_retryable']);
        self::assertSame(self::fixture()['causes'], $reports[0]['causes']);
    }

    public function testTheIsolatedCallbackCarriesTheBoundedChainAcrossTheProcessBoundary(): void
    {
        if (!CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Supervised callback requires Unix process control.');
        }
        try {
            (new CooperativeActivityExecutor(new \DurableWorkflow\Codec\AvroPayloadCodec()))->execute(
                static function (): never {
                    throw self::sharedFailure(true);
                },
                static fn (array $details): mixed => null,
                static function (): void {},
                static function (): void {},
            );
            self::fail('Callback failure was accepted as success.');
        } catch (ActivityExecutionFailure $error) {
            self::assertSame('ledger.limit_exceeded', $error->originalType);
            self::assertTrue($error->nonRetryable);
            self::assertEquals([
                new ActivityFailureCause('ledger.storage_busy', 'Storage busy at "café/账本".'),
                new ActivityFailureCause('ledger.connection_reset', "Connection reset at worker\\pool.\nRetry later."),
            ], $error->causes);
        }
    }

    public function testWorkflowWorkersRegisterTheReaderCapability(): void
    {
        $registration = null;
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$registration): array {
            if (str_ends_with($uri, '/worker/register')) {
                $registration = $body;

                return Registration::accepted();
            }

            return ['task' => null];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'owner');
        $worker->registerWorkflow('flow', static fn (WorkflowContext $context): string => 'done');
        self::register($worker);
        self::assertContains('activity_failure_cause_chain_reader', $registration['capabilities']);
    }

    public function testAReaderRequiredHistoryPageAbandonsOnlyThatTask(): void
    {
        $diagnostics = [];
        $requests = [];
        $transport = new FakeTransport(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$requests): array {
            $requests[] = parse_url($uri, PHP_URL_PATH);
            if (str_ends_with($uri, '/worker/register')) {
                return Registration::accepted();
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                return ['task' => ['task_id' => 'task', 'workflow_id' => 'wf', 'run_id' => 'run', 'workflow_type' => 'flow',
                    'lease_owner' => 'owner', 'workflow_task_attempt' => 1, 'payload_codec' => 'avro',
                    'history_events' => [['sequence' => 1, 'event_type' => 'WorkflowStarted', 'payload' => []]],
                    'next_history_page_token' => 'page-2']];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/history')) {
                throw new TransportException('reader required', 409, ['reason' => 'activity_failure_causes_reader_required',
                    'message' => 'This workflow history retains activity failure causes.']);
            }

            return ['task' => null];
        });
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'owner',
            diagnosticListener: static function (string $event, array $context) use (&$diagnostics): void {
                $diagnostics[] = [$event, $context['reason'] ?? null];
            });
        $worker->registerWorkflow('flow', static fn (WorkflowContext $context): string => 'done');
        self::assertTrue($worker->tick(0));
        self::assertContains(['worker.claim_aborted', 'activity_failure_causes_reader_required'], $diagnostics);
        self::assertSame([], array_values(array_filter($requests,
            static fn (?string $path): bool => str_ends_with((string) $path, '/fail') || str_ends_with((string) $path, '/complete'))),
            'The task is left to its lease: neither failed nor completed.');
        $worker->tick(0);
    }

    public function testThePortableExportRequestsTheEnvelopeAndReturnsItsExactVerifiedText(): void
    {
        $export = (string) file_get_contents(__DIR__.'/Fixtures/PortableHistoryCauses/untracked.json');
        $http = new class ($export) implements \Psr\Http\Client\ClientInterface {
            /** @var list<\Psr\Http\Message\RequestInterface> */
            public array $requests = [];
            public function __construct(private readonly string $export)
            {
            }
            public function sendRequest(\Psr\Http\Message\RequestInterface $request): \Psr\Http\Message\ResponseInterface
            {
                $this->requests[] = $request;
                if (str_contains($request->getUri()->getPath(), '/runs/bundle-run/')) {
                    return new \GuzzleHttp\Psr7\Response(409, ['Content-Type' => 'application/json'],
                        '{"reason":"history_export_portable_envelope_required","message":"Request the portable envelope."}');
                }

                return new \GuzzleHttp\Psr7\Response(200, ['Content-Type' => 'application/json'], $this->export);
            }
        };
        $client = new Client('https://server.example', transport: new \DurableWorkflow\Transport\Psr18Transport(client: $http));

        $json = $client->exportPortableWorkflowHistory('invoice', 'invoice-run');
        self::assertSame($export, $json, 'The exact text is kept for verification and replay.');
        self::assertSame('/api/workflows/invoice/runs/invoice-run/history/export', $http->requests[0]->getUri()->getPath());
        self::assertSame('schema=durable-workflow.portable.history-export&schema_version=1', $http->requests[0]->getUri()->getQuery());
        self::assertSame($export, $client->exportPortableWorkflowHistory('invoice', 'invoice-run', 'published-sdk-replay-fixture'));

        $result = (new \DurableWorkflow\Worker\Replayer($client->payloadCodec()))->replayPortableHistory(
            static function (WorkflowContext $context, string $name): array {
                try {
                    $context->activity('settle', [$name]);
                } catch (\DurableWorkflow\Exception\ActivityFailed $failure) {
                    return array_map(static fn (ActivityFailureCause $cause): array => [$cause->failureType, $cause->message],
                        $failure->causes());
                }
                self::fail('The recorded activity did not fail.');
            }, $json, 'php-workers', 'published-sdk-replay-fixture');
        self::assertSame(array_map(static fn (array $cause): array => [$cause['type'], $cause['message']], self::fixture()['causes']),
            $client->payloadCodec()->decodeEnvelope($result->commands[0]['result']));

        try {
            $client->exportPortableWorkflowHistory('invoice', 'invoice-run', 'wrong-key');
            self::fail('A wrong signature was accepted.');
        } catch (\UnexpectedValueException) {
        }
        try {
            $client->exportWorkflowHistory('invoice', 'bundle-run');
            self::fail('A cause-bearing bundle export was accepted.');
        } catch (ServerException $refusal) {
            self::assertSame(409, $refusal->status);
            self::assertSame('history_export_portable_envelope_required', $refusal->reason);
        }
        try {
            $client->exportPortableWorkflowHistory('invoice', 'bundle-run');
            self::fail('A refused export was accepted.');
        } catch (ServerException $refusal) {
            self::assertSame('history_export_portable_envelope_required', $refusal->reason);
        }
    }

    /** @return iterable<string, array{\Closure(string): string}> */
    public static function changedEnvelopes(): iterable
    {
        yield 'changed cause' => [static fn (string $json): string => str_replace('ledger.storage_busy', 'ledger.changed', $json)];
        yield 'fifth member' => [static fn (string $json): string => preg_replace('/^\{/', '{"extra": true,', $json, 1)];
        yield 'bundle schema' => [static fn (string $json): string => str_replace('durable-workflow.portable.history-export',
            'durable-workflow.v2.history-export', $json)];
        yield 'revision 2' => [static fn (string $json): string => str_replace('"schema_version": 1', '"schema_version": 2', $json)];
    }

    /** @param \Closure(string): string $change */
    #[DataProvider('changedEnvelopes')]
    public function testThePortableExportRefusesAChangedEnvelope(\Closure $change): void
    {
        $export = $change((string) file_get_contents(__DIR__.'/Fixtures/PortableHistoryCauses/untracked.json'));
        $transport = new class ($export) implements \DurableWorkflow\Transport\RawJsonTransport {
            public function __construct(private readonly string $export)
            {
            }
            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                throw new \LogicException('The decoded transport path was used.');
            }
            public function sendForJsonText(string $method, string $uri, array $headers): string
            {
                return $this->export;
            }
        };
        $this->expectException(\UnexpectedValueException::class);
        (new Client('https://server.example', transport: $transport))->exportPortableWorkflowHistory('invoice', 'invoice-run');
    }

    public function testAJsonOnlyTransportCannotReturnAVerifiableExport(): void
    {
        $this->expectException(\LogicException::class);
        (new Client('https://server.example', transport: new FakeTransport()))->exportPortableWorkflowHistory('w', 'r');
    }

    private static function register(Worker $worker): void
    {
        (new \ReflectionMethod(Worker::class, 'registerWithRetry'))->invoke($worker);
    }
}
