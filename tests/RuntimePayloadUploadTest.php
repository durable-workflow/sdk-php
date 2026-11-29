<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Codec\PayloadProtectionContext;
use DurableWorkflow\Exception\CodecException;
use DurableWorkflow\Exception\ExternalPayloadException;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\WorkflowTaskCompletionTooLarge;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Transport\Psr18Transport;
use DurableWorkflow\Transport\PayloadUploadTransport;
use DurableWorkflow\Transport\RuntimePayloads;
use DurableWorkflow\Transport\RuntimePayloadUploads;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Psr7\Response;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;

final class RuntimePayloadUploadTest extends TestCase
{
    public function testDiscoveryRetryClassificationRequiresAnExactPreSubmissionBackendEnvelope(): void
    {
        $cases = [
            'generic server error' => [500, null],
            'authorization failure' => [401, ['reason' => 'unauthorized']],
            'wrong operation' => [503, ['reason' => 'backend_unavailable', 'operation' => 'history',
                'retryable' => true]],
        ];
        foreach ($cases as $name => [$status, $response]) {
            $transport = new class($status, $response) implements PayloadUploadTransport {
                public int $requests = 0;
                public function __construct(private int $status, private ?array $response) {}
                public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
                {
                    ++$this->requests;
                    if (!str_ends_with($uri, '/api/cluster/info')) {
                        throw new \LogicException('Completion must not be sent after discovery failure.');
                    }

                    throw TransportException::fromResponse($this->status, $this->response, '');
                }
                public function uploadPayload(string $uri, array $headers, string $blob, int $timeoutSeconds): array
                {
                    throw new \LogicException('Upload must not be sent after discovery failure.');
                }
            };
            try {
                (new Client('https://runtime.test', transport: $transport))
                    ->completeActivityTask('task', 'attempt', 'worker', 'small');
                self::fail("{$name}: expected discovery failure.");
            } catch (ServerException $exception) {
                self::assertFalse($exception->isActivityCompletionPayloadDiscoveryUnavailable('task', 'attempt', 'worker'), $name);
                self::assertSame(1, $transport->requests, $name);
                // A discovery outage (any 5xx) is a generic not-admitted failure the
                // Worker may repeat; a refusal (401) is surfaced as itself.
                self::assertSame($status >= 500, $exception->isPayloadDiscoveryUnavailable(), $name);
                $cause = $exception->getPrevious();
                self::assertSame($status, $cause instanceof TransportException ? $cause->status : $exception->status, $name);
            }
        }
    }

    public function testADiscoveryOutageKeepsTheLastPolicyAndTriesDiscoveryAgainLater(): void
    {
        $transport = new class implements PayloadUploadTransport {
            public int $discoveries = 0;
            public int $completions = 0;
            public bool $down = false;
            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                if (str_ends_with($uri, '/api/cluster/info')) {
                    ++$this->discoveries;
                    if ($this->down) {
                        throw TransportException::fromResponse(500, ['message' => 'Server Error'], '');
                    }

                    return ['limits' => ['max_payload_bytes' => 2097152]];
                }
                ++$this->completions;

                return ['recorded' => true, 'outcome' => 'completed'];
            }
            public function uploadPayload(string $uri, array $headers, string $blob, int $timeoutSeconds): array
            {
                throw new \LogicException('No upload is needed.');
            }
        };
        $client = new Client('https://runtime.test', transport: $transport);
        $client->completeActivityTask('task', 'attempt', 'worker', 'small');
        self::assertSame([1, 1], [$transport->discoveries, $transport->completions]);

        // The cached policy expires while discovery is down.
        $transport->down = true;
        $uploads = (new \ReflectionProperty(Client::class, 'payloadUploads'))->getValue($client);
        $policies = new \ReflectionProperty($uploads, 'policies');
        $policies->setValue($uploads, array_map(static fn (array $entry): array => ['expires' => 0] + $entry, $policies->getValue($uploads)));

        $client->completeActivityTask('task', 'attempt', 'worker', 'small');
        $client->completeActivityTask('task', 'attempt', 'worker', 'small');
        self::assertSame(3, $transport->completions, 'Completions proceed with the last policy.');
        self::assertSame(2, $transport->discoveries, 'Discovery is tried again later, not before every request.');
    }

    public function testClientUploadsEncodedBytesWithNamespaceAndClientCredential(): void
    {
        [$client, $http] = $this->client();
        $value = str_repeat('value', 80);
        $blob = $client->payloadCodec()->encode([$value]);
        $client->startWorkflow('echo', 'one', 'queue', [$value]);
        $client->startWorkflow('echo', 'two', 'queue', [$value]);

        self::assertCount(5, $http->requests);
        self::assertSame('/api/runtime/v1/namespaces/fixture/api/cluster/info', $http->requests[0]->getUri()->getPath());
        foreach ($http->requests as $request) {
            self::assertSame('tenant-one', $request->getHeaderLine('X-Namespace'));
            self::assertSame('Bearer fixture-client', $request->getHeaderLine('Authorization'));
        }
        $upload = $http->requests[1];
        self::assertSame($blob, (string) $upload->getBody());
        self::assertSame('application/octet-stream', $upload->getHeaderLine('Content-Type'));
        self::assertSame((string) strlen($blob), $upload->getHeaderLine('X-Durable-Workflow-Payload-Size'));
        self::assertSame(hash('sha256', $blob), $upload->getHeaderLine('X-Durable-Workflow-Payload-SHA256'));
        $first = $this->body($http->requests[2]);
        self::assertSame(['codec' => 'avro', 'external_payload' => self::reference($blob)], $first['input']);
        self::assertSame($first['input'], $this->body($http->requests[4])['input']);
    }

    public function testWorkerOnlyCredentialSupportsDiscoveryAndDeduplicatedCommandUploads(): void
    {
        [$client, $http] = $this->client(workerOnly: true);
        $blob = $client->payloadCodec()->encode([str_repeat('large', 100)]);
        $commands = [];
        foreach (RuntimePayloadUploads::COMMAND_FIELDS as $type => $fields) {
            foreach ($fields as $field) {
                $commands[] = ['type' => $type, $field => ['codec' => 'avro', 'blob' => $blob]];
            }
        }
        $commands[] = ['type' => 'record_side_effect', 'result' => $blob];
        $client->completeWorkflowTask('task', 'worker', 1, $commands);

        self::assertCount(3, $http->requests);
        self::assertSame('2', $http->requests[0]->getHeaderLine('X-Durable-Workflow-Control-Plane-Version'));
        self::assertSame('', $http->requests[0]->getHeaderLine('X-Durable-Workflow-Protocol-Version'));
        foreach ($http->requests as $request) {
            self::assertSame('Bearer fixture-worker', $request->getHeaderLine('Authorization'));
        }
        $sent = $this->body($http->requests[2])['commands'];
        foreach ($sent as $command) {
            $field = array_keys($command)[1];
            self::assertSame(self::reference($blob), $command[$field]['external_payload']);
        }
        self::assertSame($blob, $commands[0]['result']['blob'], 'Planning must not mutate caller-owned commands.');
    }

    public function testProtectedWorkflowCommandsUseTheRuntimeOffloadThreshold(): void
    {
        if (!function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            self::markTestSkipped('Requires ext-sodium.');
        }

        [, $http, $transport] = $this->client(workerOnly: true);
        $protection = new PayloadProtection(['probe' => str_repeat('a', 32)], 'probe');
        $client = new Client('https://runtime.test/api/runtime/v1/namespaces/fixture', namespace: 'tenant-one',
            transport: $transport, workerToken: 'fixture-worker', payloadProtection: $protection);
        $value = [PHP_INT_MAX, null, str_repeat('東京', 64)];
        $plain = $client->payloadCodec()->envelope($value);
        $slots = [
            ['record_side_effect', 'result', 'side_effect_result'],
            ['start_child_workflow', 'arguments', 'workflow_input'],
            ['continue_as_new', 'arguments', 'workflow_input'],
        ];
        $commands = $client->sealWorkflowCommands(array_map(
            static fn (array $slot): array => ['type' => $slot[0], $slot[1] => $plain],
            $slots,
        ));
        $client->completeWorkflowTask('task', 'worker', 1, $commands);

        self::assertCount(5, $http->requests);
        $sent = $this->body($http->requests[4])['commands'];
        foreach ($slots as $index => [$type, $field, $boundary]) {
            $original = $commands[$index][$field];
            $blob = is_array($original) ? $original['blob'] : $original;
            self::assertSame($blob, (string) $http->requests[$index + 1]->getBody());
            self::assertSame(['type' => $type, $field => ['codec' => 'avro', 'external_payload' => self::reference($blob)]], $sent[$index]);
            self::assertSame($value, $protection->open($blob, new PayloadProtectionContext('tenant-one', $boundary)));
        }
    }

    public function testDiscoveryIsSeparateForNamespacesAndRoles(): void
    {
        [$client, $http] = $this->client();
        $client->startWorkflow('echo', 'one', 'queue');
        $client->completeActivityTask('task', 'attempt', 'worker', 'small');
        $client->withNamespace('tenant-two')->startWorkflow('echo', 'two', 'queue');
        $discovery = array_values(array_filter($http->requests,
            static fn (RequestInterface $r): bool => str_ends_with($r->getUri()->getPath(), '/cluster/info')));
        self::assertCount(3, $discovery);
        self::assertSame(['tenant-one', 'tenant-one', 'tenant-two'], array_map(static fn ($r) => $r->getHeaderLine('X-Namespace'), $discovery));
        self::assertSame(['Bearer fixture-client', 'Bearer fixture-worker', 'Bearer fixture-client'], array_map(static fn ($r) => $r->getHeaderLine('Authorization'), $discovery));
    }

    public function testAggregateInlineBatchIsOffloadedBeforeOrdinaryRequestLimit(): void
    {
        $policy = self::discovery();
        $policy['namespace']['external_payload_storage']['threshold_bytes'] = 1500;
        $policy['limits']['max_payload_bytes'] = 1100;
        [$client, $http] = $this->client($policy);
        $blob = $client->payloadCodec()->encode(str_repeat('a', 600));
        $client->completeWorkflowTask('task', 'worker', 1, [
            ['type' => 'record_side_effect', 'result' => $blob],
            ['type' => 'complete_workflow', 'result' => ['codec' => 'avro', 'blob' => $blob]],
        ]);
        self::assertCount(3, $http->requests);
        self::assertLessThanOrEqual(1100, strlen((string) $http->requests[2]->getBody()));
    }

    public function testCompletionAggregateLimitDoesNotWidenTheCachedOrdinaryRequestLimit(): void
    {
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => 3000];
        $policy['namespace']['external_payload_storage']['threshold_bytes'] = 1500;
        [$client, $http] = $this->client($policy);
        $blob = $client->payloadCodec()->encode(str_repeat('a', 600));
        $commands = [['type' => 'record_side_effect', 'result' => $blob], ['type' => 'complete_workflow', 'result' => $blob]];
        $client->completeWorkflowTask('task', 'worker', 1, $commands);

        self::assertCount(2, $http->requests, 'The larger completion needs no upload.');
        self::assertGreaterThan(1100, strlen((string) $http->requests[1]->getBody()));
        self::assertLessThanOrEqual(3000, strlen((string) $http->requests[1]->getBody()));
        self::assertSame($commands, $this->body($http->requests[1])['commands']);

        $client->completeActivityTask('activity', 'attempt', 'worker', str_repeat('b', 900));
        self::assertCount(4, $http->requests, 'The same worker policy still offloads an ordinary oversized request.');
        self::assertArrayHasKey('external_payload', $this->body($http->requests[3])['result']);
        self::assertLessThanOrEqual(1100, strlen((string) $http->requests[3]->getBody()));
    }

    public function testConfiguredStorageOffloadsAboveTheAdvertisedCompletionLimit(): void
    {
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => 1500];
        $policy['namespace']['external_payload_storage']['threshold_bytes'] = 1500;
        [$client, $http] = $this->client($policy);
        $blob = $client->payloadCodec()->encode(str_repeat('a', 600));
        $client->completeWorkflowTask('task', 'worker', 1,
            [['type' => 'record_side_effect', 'result' => $blob], ['type' => 'complete_workflow', 'result' => $blob]]);

        self::assertCount(3, $http->requests);
        self::assertSame($blob, (string) $http->requests[1]->getBody());
        self::assertLessThanOrEqual(1500, strlen((string) $http->requests[2]->getBody()));
    }

    #[DataProvider('unconfiguredCompletionStorage')]
    public function testExplicitCompletionLimitAllowsInlineValuesWithoutConfiguredStorage(string $status, bool $overLimit): void
    {
        $limit = $overLimit ? 1500 : 3000;
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => $limit];
        $policy['namespace']['external_payload_storage']['status'] = $status;
        if ($status === 'unsupported') {
            unset($policy['namespace']['external_payload_storage']['transport']);
        }
        $refusal = new Response(413, [], json_encode(['reason' => 'payload_too_large',
            'limit_kind' => 'workflow_task_completion_bytes', 'limit' => $limit], JSON_THROW_ON_ERROR));
        [$client, $http] = $this->client($policy, completionResponse: $overLimit ? $refusal : null);
        $blob = $client->payloadCodec()->encode(str_repeat('a', 600));
        $commands = [['type' => 'record_side_effect', 'result' => $blob], ['type' => 'complete_workflow', 'result' => $blob]];
        try {
            $client->completeWorkflowTask('task', 'worker', 1, $commands);
            self::assertFalse($overLimit, 'An aggregate above the advertised limit must surface the Server refusal.');
        } catch (WorkflowTaskCompletionTooLarge $error) {
            self::assertTrue($overLimit);
            self::assertSame($limit, $error->limitBytes);
            self::assertSame(strlen((string) $http->requests[1]->getBody()), $error->sizeBytes);
            self::assertGreaterThan($limit, $error->sizeBytes);
        }
        // A refusal re-reads the policy once; an unchanged body is not sent again.
        self::assertCount($overLimit ? 3 : 2, $http->requests, 'Discover once, submit once, with no upload or retry.');
        self::assertSame($commands, $this->body($http->requests[1])['commands']);
    }

    public static function unconfiguredCompletionStorage(): iterable
    {
        foreach (['unconfigured', 'disabled', 'unsupported'] as $status) {
            yield $status.' within aggregate' => [$status, false];
            yield $status.' above aggregate' => [$status, true];
        }
    }

    public function testOlderProducerStillRequiresOffloadAtTheOrdinaryLimit(): void
    {
        $policy = self::discovery();
        $policy['limits']['max_payload_bytes'] = 1100;
        $policy['namespace']['external_payload_storage']['status'] = 'unconfigured';
        [$client, $http] = $this->client($policy);
        $blob = $client->payloadCodec()->encode(str_repeat('a', 600));
        try {
            $client->completeWorkflowTask('task', 'worker', 1,
                [['type' => 'record_side_effect', 'result' => $blob], ['type' => 'complete_workflow', 'result' => $blob]]);
            self::fail('An older producer does not grant a larger aggregate limit.');
        } catch (ExternalPayloadException $error) {
            self::assertSame('external_payload_unavailable', $error->reason);
        }
        self::assertCount(1, $http->requests);
    }

    #[DataProvider('unconfiguredCompletionStorage')]
    public function testContinuationUsesTheAdvertisedAggregateWithoutStorage(string $status, bool $overLimit): void
    {
        $limit = $overLimit ? 1500 : 3000;
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => $limit];
        $policy['namespace']['external_payload_storage']['status'] = $status;
        if ($status === 'unsupported') {
            unset($policy['namespace']['external_payload_storage']['transport']);
        }
        $refusal = new Response(413, [], json_encode(['reason' => 'payload_too_large',
            'limit_kind' => 'workflow_task_completion_bytes', 'limit' => $limit], JSON_THROW_ON_ERROR));
        [$client, $http] = $this->client($policy, completionResponse: $overLimit ? $refusal : null);
        $value = str_repeat('a', 600);
        $blob = $client->payloadCodec()->encode($value);
        $continuation = self::continuation([['type' => 'record_side_effect', 'result' => $blob]]);
        try {
            $client->completeActivityTaskWithContinuation('task', 'attempt', 'worker', $value, self::workflowPoll(), $continuation);
            self::assertFalse($overLimit);
        } catch (WorkflowTaskCompletionTooLarge $error) {
            self::assertTrue($overLimit);
            self::assertSame($limit, $error->limitBytes);
            self::assertCount(3, $http->requests, 'The policy is read again; the unchanged body is not sent again.');
            self::assertStringEndsWith('/cluster/info', $http->requests[2]->getUri()->getPath());
            self::assertSame(strlen((string) $http->requests[1]->getBody()), $error->sizeBytes);
            self::assertGreaterThan($limit, $error->sizeBytes);
        }
        // A refusal re-reads the policy once; an unchanged body is not sent again.
        self::assertCount($overLimit ? 3 : 2, $http->requests, 'Discover once, submit once; no upload or retry.');
        $sent = $this->body($http->requests[1]);
        self::assertSame($continuation, $sent['continuation']);
        self::assertSame(['codec' => 'avro', 'blob' => $blob], $sent['result']);
    }

    public function testContinuationOffloadsOnlyResultWithoutWideningOrdinaryActivityCompletion(): void
    {
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => 1500];
        $policy['namespace']['external_payload_storage']['threshold_bytes'] = 512;
        [$client, $http] = $this->client($policy);
        $value = str_repeat('a', 600);
        $blob = $client->payloadCodec()->encode($value);
        $client->completeActivityTaskWithContinuation('task', 'attempt', 'worker', $value, self::workflowPoll(),
            self::continuation([['type' => 'record_side_effect', 'result' => $blob]]));
        self::assertCount(3, $http->requests, 'Only the authorized activity result is uploaded.');
        $sent = $this->body($http->requests[2]);
        self::assertSame(self::reference($blob), $sent['result']['external_payload']);
        self::assertSame($blob, $sent['continuation']['commands'][0]['result'], 'Identical bytes do not grant command reference-placement authority.');
        self::assertLessThanOrEqual(1500, strlen((string) $http->requests[2]->getBody()));

        $client->completeActivityTask('ordinary', 'attempt', 'worker', str_repeat('b', 900));
        self::assertCount(5, $http->requests);
        self::assertArrayHasKey('external_payload', $this->body($http->requests[4])['result']);
        self::assertLessThanOrEqual(1100, strlen((string) $http->requests[4]->getBody()));
    }

    public function testContinuationKeepsOldProducerAndPerValueStorageRefusals(): void
    {
        foreach (['old producer', 'oversized result', 'oversized command', 'configured transient'] as $case) {
            $policy = self::discovery();
            $policy['limits'] = ['max_payload_bytes' => 1100];
            if ($case !== 'old producer') {
                $policy['limits']['max_workflow_task_completion_bytes'] = 5000;
            }
            $policy['namespace']['external_payload_storage']['status'] = $case === 'configured transient' ? 'unavailable' : 'unconfigured';
            [$client, $http] = $this->client($policy);
            $result = str_repeat('a', $case === 'oversized result' ? 1200 : 600);
            $blob = $client->payloadCodec()->encode(str_repeat('b', $case === 'oversized command' ? 1200 : 600));
            try {
                $client->completeActivityTaskWithContinuation('task', 'attempt', 'worker', $result, self::workflowPoll(),
                    self::continuation([['type' => 'record_side_effect', 'result' => $blob]]));
                self::fail($case.': no aggregate authority can remove this refusal.');
            } catch (ExternalPayloadException $error) {
                self::assertSame(match ($case) {
                    'oversized command' => 'external_payload_oversized',
                    'old producer' => 'payload_too_large',
                    default => 'external_payload_unavailable',
                }, $error->reason, $case);
            }
            self::assertCount(1, $http->requests, $case);
        }
    }

    public function testExplicitSmallerCompletionCapIsHonoredOnBothRoutes(): void
    {
        foreach ([false, true] as $continuation) {
            $policy = self::discovery();
            $policy['limits']['max_workflow_task_completion_bytes'] = 64;
            $refusal = new Response(413, [], json_encode(['reason' => 'payload_too_large',
                'limit_kind' => 'workflow_task_completion_bytes', 'limit' => 64], JSON_THROW_ON_ERROR));
            [$client, $http] = $this->client($policy, completionResponse: $refusal);
            try {
                if ($continuation) {
                    $client->completeActivityTaskWithContinuation('task', 'attempt', 'worker', 'small', self::workflowPoll(), self::continuation([]));
                } else {
                    $client->completeWorkflowTask('task', 'worker', 1,
                        [['type' => 'complete_workflow', 'result' => $client->payloadCodec()->encode('small')]]);
                }
                self::fail('Explicit positive smaller caps cannot expand to the ordinary limit.');
            } catch (ExternalPayloadException $error) {
                self::assertSame('payload_too_large', $error->reason);
            } catch (WorkflowTaskCompletionTooLarge $error) {
                self::assertTrue($continuation);
                self::assertSame(64, $error->limitBytes);
            }
            self::assertCount($continuation ? 3 : 1, $http->requests);
        }
    }

    #[DataProvider('invalidCompletionLimits')]
    public function testMalformedContinuationLimitStopsBeforeUploadsOrSubmission(mixed $limit): void
    {
        $policy = self::discovery();
        $policy['limits']['max_workflow_task_completion_bytes'] = $limit;
        [$client, $http] = $this->client($policy);
        try {
            $client->completeActivityTaskWithContinuation('task', 'attempt', 'worker', 'small', self::workflowPoll(), self::continuation([]));
            self::fail('Malformed continuation cap must refuse before any upload or completion.');
        } catch (ExternalPayloadException $error) {
            self::assertSame('external_payload_unsupported', $error->reason);
        }
        self::assertCount(1, $http->requests);
    }

    #[DataProvider('continuationLeaseSlots')]
    public function testContinuationBoundUploadAuthorityIsOnlyForTheActivityResult(bool $resultSlot): void
    {
        [, $http, $transport] = $this->client(self::completionDiscovery(), workerOnly: true, drainUnbound: true);
        $blob = (new AvroPayloadCodec())->encode(str_repeat('a', 600));
        $body = ['activity_attempt_id' => 'attempt', 'lease_owner' => 'worker',
            'result' => ['codec' => 'avro', 'blob' => $resultSlot ? $blob : (new AvroPayloadCodec())->encode('small')],
            'continuation' => self::continuation($resultSlot ? [] : [['type' => 'record_side_effect', 'result' => $blob]])];
        try {
            $prepared = (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST',
                '/worker/activity-tasks/task/continuation/complete', true, []);
            if ($resultSlot) {
                self::assertArrayHasKey('external_payload', $prepared['result']);
            } else {
                self::assertSame($body, $prepared);
            }
        } catch (ExternalPayloadException $error) {
            self::assertFalse($resultSlot);
            self::assertSame('storage_pressure', $error->reason);
        }
        self::assertCount($resultSlot ? 3 : 1, $http->requests);
        if ($resultSlot) {
            self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
            self::assertSame(['schema' => 'durable-workflow.v2.payload-completion-context.v1', 'kind' => 'activity',
                'task_id' => 'task', 'attempt' => 'attempt', 'lease_owner' => 'worker', 'operation' => 'complete', 'slot' => ['result']],
                json_decode($http->requests[2]->getHeaderLine('X-Durable-Workflow-Payload-Completion'), true, flags: JSON_THROW_ON_ERROR));
        }
    }

    public static function continuationLeaseSlots(): iterable
    {
        yield 'activity result' => [true];
        yield 'proposed command' => [false];
    }

    public function testEqualContinuationCommandBytesNeverReuseAResultBoundReference(): void
    {
        [, $http, $transport] = $this->client(self::completionDiscovery(), workerOnly: true, drainUnbound: true);
        $blob = (new AvroPayloadCodec())->encode(str_repeat('a', 600));
        $commands = [['type' => 'record_side_effect', 'result' => $blob]];
        $body = ['activity_attempt_id' => 'attempt', 'lease_owner' => 'worker',
            'result' => ['codec' => 'avro', 'blob' => $blob], 'continuation' => self::continuation($commands)];
        $prepared = (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST',
            '/worker/activity-tasks/task/continuation/complete', true, []);
        self::assertCount(3, $http->requests, 'One result upload, then its authorized bound retry; no command upload.');
        self::assertArrayHasKey('external_payload', $prepared['result']);
        self::assertSame($commands, $prepared['continuation']['commands']);
        $context = json_decode($http->requests[2]->getHeaderLine('X-Durable-Workflow-Payload-Completion'), true, flags: JSON_THROW_ON_ERROR);
        self::assertSame(['result'], $context['slot']);
    }

    public function testImpossibleContinuationRewriteSubmitsOriginalOnceWithoutPartialUploads(): void
    {
        foreach (['available', 'unavailable'] as $status) {
            $policy = self::discovery();
            $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => 500];
            $policy['namespace']['external_payload_storage']['status'] = $status;
            $refusal = new Response(413, [], json_encode(['reason' => 'payload_too_large',
                'limit_kind' => 'workflow_task_completion_bytes', 'limit' => 500], JSON_THROW_ON_ERROR));
            [$client, $http] = $this->client($policy, completionResponse: $refusal);
            $value = str_repeat('a', 600);
            $blob = $client->payloadCodec()->encode($value);
            $continuation = self::continuation([['type' => 'record_side_effect', 'result' => $blob]]);
            try {
                $client->completeActivityTaskWithContinuation('task', 'attempt', 'worker', $value, self::workflowPoll(), $continuation);
                self::fail('Only the actual Server response can settle this impossible aggregate.');
            } catch (WorkflowTaskCompletionTooLarge $error) {
                self::assertSame(500, $error->limitBytes);
            }
            self::assertCount(3, $http->requests, 'The policy is read again; the unchanged body is not sent again.');
            $sent = $this->body($http->requests[1]);
            self::assertSame($continuation, $sent['continuation']);
            self::assertSame(['codec' => 'avro', 'blob' => $blob], $sent['result']);
            self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        }
    }

    private static function workflowPoll(): array
    {
        return ['worker_id' => 'worker', 'task_queue' => 'queue', 'poll_request_id' => 'poll',
            'timeout_seconds' => 0, 'history_page_size' => 100, 'task_kinds' => ['workflow']];
    }

    private static function continuation(array $commands): array
    {
        return ['version' => 1, 'history_through_sequence' => 1, 'history_last_event_id' => 'event', 'commands' => $commands];
    }

    #[DataProvider('completionOffloadRefusals')]
    public function testCompletionKeepsPerValueAndConfiguredStorageRefusals(string $status, int $valueBytes): void
    {
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => 3000];
        $policy['namespace']['external_payload_storage']['status'] = $status;
        [$client, $http] = $this->client($policy);
        try {
            $client->completeWorkflowTask('task', 'worker', 1,
                [['type' => 'complete_workflow', 'result' => $client->payloadCodec()->encode(str_repeat('a', $valueBytes))]]);
            self::fail('The completion limit does not remove a payload/storage refusal.');
        } catch (ExternalPayloadException $error) {
            self::assertSame('external_payload_unavailable', $error->reason);
        }
        self::assertCount(1, $http->requests);
    }

    public static function completionOffloadRefusals(): iterable
    {
        yield 'individual value exceeds inline limit' => ['unconfigured', 1200];
        yield 'configured storage transient failure' => ['unavailable', 600];
        yield 'unknown storage state' => ['unknown', 600];
    }

    #[DataProvider('invalidCompletionLimits')]
    public function testMalformedCompletionLimitRefusesOnlyTheCompletion(mixed $limit): void
    {
        $policy = self::discovery();
        $policy['limits']['max_workflow_task_completion_bytes'] = $limit;
        [$client, $http] = $this->client($policy);
        $client->startWorkflow('echo', 'one', 'queue');
        try {
            $client->completeWorkflowTask('task', 'worker', 1,
                [['type' => 'complete_workflow', 'result' => $client->payloadCodec()->encode('small')]]);
            self::fail('An invalid aggregate limit cannot grant completion authority.');
        } catch (ExternalPayloadException $error) {
            self::assertSame('external_payload_unsupported', $error->reason);
        }
        self::assertCount(3, $http->requests, 'The ordinary request succeeds; completion stops after worker discovery.');
    }

    public static function invalidCompletionLimits(): iterable
    {
        foreach ([null, 0, -1, true, false, 3000.0, 3000.5, '3000', []] as $value) {
            yield [$value];
        }
    }

    #[DataProvider('referencedCompletionPreflightCases')]
    public function testReferencedAndPayloadFreeCompletionsStillValidateDiscovery(bool $continuation, string $shape, mixed $limit): void
    {
        $policy = self::discovery();
        $policy['limits']['max_workflow_task_completion_bytes'] = $limit;
        [, $http, $transport] = $this->client($policy, workerOnly: true);
        $reference = ['codec' => 'avro', 'external_payload' => self::reference('existing')];
        $commands = match ($shape) {
            'empty' => [],
            'timer' => [['type' => 'start_timer', 'sequence' => 1, 'delay_seconds' => 1]],
            default => [['type' => 'complete_workflow', 'result' => $reference]],
        };
        $body = $continuation
            ? ['activity_attempt_id' => 'attempt', 'lease_owner' => 'worker', 'result' => $reference,
                'continuation' => self::continuation($commands)]
            : ['workflow_task_attempt' => 1, 'lease_owner' => 'worker', 'commands' => $commands];
        $path = $continuation ? '/worker/activity-tasks/task/continuation/complete' : '/worker/workflow-tasks/task/complete';
        try {
            (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST', $path, true, []);
            self::fail('Explicit malformed discovery must refuse even when no inline value needs uploading.');
        } catch (ExternalPayloadException $error) {
            self::assertSame('external_payload_unsupported', $error->reason);
        }
        self::assertCount(1, $http->requests, 'Exactly one discovery, no upload or completion.');
        self::assertStringEndsWith('/cluster/info', $http->requests[0]->getUri()->getPath());
    }

    public static function referencedCompletionPreflightCases(): iterable
    {
        foreach ([false, true] as $continuation) {
            foreach (['empty', 'timer', 'reference'] as $shape) {
                foreach (self::invalidCompletionLimits() as [$limit]) {
                    yield [$continuation, $shape, $limit];
                }
            }
        }
    }

    public function testCompletionMetadataUsesActualWholeFloatHttpBytes(): void
    {
        $policy = self::discovery();
        $policy['limits'] = ['max_payload_bytes' => 1100, 'max_workflow_task_completion_bytes' => 3000];
        [$client, $http] = $this->client($policy);
        try {
            $client->completeWorkflowTask('task', 'worker', 1, [['type' => 'complete_workflow',
                'result' => $client->payloadCodec()->encode('small'), 'metadata' => array_fill(0, 800, 1.0)]]);
            self::fail('Whole-float metadata exceeds the actual completion limit even after offload.');
        } catch (ExternalPayloadException $error) {
            self::assertSame('payload_too_large', $error->reason);
        }
        self::assertCount(1, $http->requests);
    }

    public function testOversizedMetadataIsRejectedBeforeAnyUpload(): void
    {
        $policy = self::discovery();
        $policy['limits']['max_payload_bytes'] = 500;
        [$client, $http] = $this->client($policy);
        try {
            $client->startWorkflow('echo', 'one', 'queue', [str_repeat('large', 100)], memo: ['note' => str_repeat('x', 600)]);
            self::fail('Expected metadata limit failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('payload_too_large', $exception->reason);
        }
        self::assertCount(1, $http->requests);
    }

    public function testWholeFloatMetadataCountsItsActualHttpBytesBeforeAnyUpload(): void
    {
        $policy = self::discovery();
        $policy['limits']['max_payload_bytes'] = 2500;
        [$client, $http] = $this->client($policy);
        try {
            $client->startWorkflow('echo', 'one', 'queue', [], memo: ['values' => array_fill(0, 800, 1.0)]);
            self::fail('Expected whole-float metadata to exceed the actual HTTP byte limit.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame(413, $exception->status);
            self::assertSame('payload_too_large', $exception->reason);
        }
        self::assertCount(1, $http->requests);
    }

    public function testExactThresholdRemainsInlineAndOverLimitNeverUploads(): void
    {
        $blob = (new AvroPayloadCodec())->encode(['limit']);
        $policy = self::discovery();
        $policy['namespace']['external_payload_storage']['threshold_bytes'] = strlen($blob);
        $policy['namespace']['external_payload_storage']['transport']['limits']['max_payload_bytes'] = strlen($blob);
        [$client, $http] = $this->client($policy);
        $client->startWorkflow('echo', 'one', 'queue', ['limit']);
        self::assertSame($blob, $this->body($http->requests[1])['input']['blob']);
        try {
            $client->startWorkflow('echo', 'two', 'queue', [str_repeat('larger', 10)]);
            self::fail('Expected encoded size limit failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('external_payload_oversized', $exception->reason);
        }
        self::assertCount(2, $http->requests);
    }

    public function testUnavailableStorageStillAllowsSmallRequests(): void
    {
        $policy = self::discovery();
        $policy['namespace']['external_payload_storage']['status'] = 'disabled';
        [$client, $http] = $this->client($policy);
        $client->startWorkflow('echo', 'one', 'queue');
        try {
            $client->startWorkflow('echo', 'two', 'queue', [str_repeat('x', 200)]);
            self::fail('Expected unavailable storage failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('external_payload_unavailable', $exception->reason);
        }
        self::assertCount(2, $http->requests);
    }

    public function testCodecLookingApplicationDataIsNeverInterpreted(): void
    {
        [$client, $http] = $this->client();
        $metadata = ['codec' => 'avro', 'blob' => str_repeat('x', 300)];
        $client->startWorkflow('echo', 'one', 'queue', [$metadata], memo: $metadata);
        $body = $this->body($http->requests[2]);
        self::assertSame($metadata, $body['memo']);
        self::assertSame([$metadata], $client->payloadCodec()->decode((string) $http->requests[1]->getBody()));
        $client->heartbeatActivityTask('task', 'attempt', 'worker', $metadata);
        self::assertSame($metadata, $this->body($http->requests[3])['details']);
    }

    #[DataProvider('payloadRequestProvider')]
    public function testOtherPayloadRequestsUseRuntimeUploads(string $method, string $path, array $body, bool $worker): void
    {
        [, $http, $transport] = $this->client();
        $prepared = (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, $method, $path, $worker, []);
        self::assertCount(2, $http->requests);
        self::assertStringContainsString('external_payload', json_encode($prepared));
    }

    public static function payloadRequestProvider(): iterable
    {
        $value = (new AvroPayloadCodec())->envelope([str_repeat('x', 300)]);
        foreach (['/workflows/id/signal/event', '/workflows/id/runs/run/query/value', '/workflows/id/update/change',
            '/workflows/id/message-streams/inbox/messages', '/activities'] as $path) {
            yield $path => ['POST', $path, ['input' => $value], false];
        }
        yield 'schedule create' => ['POST', '/schedules', ['action' => ['input' => $value]], false];
        yield 'schedule update' => ['PATCH', '/schedules/id', ['action' => ['input' => $value]], false];
        yield 'service operation' => ['POST', '/service-endpoints/e/services/s/operations/o/execute', ['arguments' => $value['blob']], false];
        yield 'activity result' => ['POST', '/worker/activity-tasks/task/complete', ['result' => $value], true];
        yield 'activity failure' => ['POST', '/worker/activity-tasks/task/fail', ['failure' => ['details' => $value]], true];
        yield 'workflow failure' => ['POST', '/worker/workflow-tasks/task/complete', ['commands' => [['type' => 'fail_workflow', 'exception' => ['details' => $value]]]], true];
        foreach (['prepare', 'recover'] as $operation) {
            yield 'prepared local '.$operation => ['POST', '/worker/workflow-tasks/task/local-activities/'.$operation,
                ['descriptor' => ['arguments' => $value]], true];
        }
        yield 'prepared local outcome' => ['POST', '/worker/workflow-tasks/task/local-activities/attempt/outcome',
            ['report' => ['result' => $value]], true];
        yield 'prepared local prefix' => ['POST', '/worker/workflow-tasks/task/local-activities/checkpoint',
            ['commands' => [['type' => 'record_side_effect', 'result' => $value]]], true];
    }

    public function testExternalQueryResultDoesNotSendDuplicateRawProjection(): void
    {
        [$client, $http] = $this->client();
        $client->completeQueryTask('task', 'worker', 1, str_repeat('large', 100));
        self::assertNull($this->body($http->requests[2])['result']);
        self::assertArrayHasKey('external_payload', $this->body($http->requests[2])['result_envelope']);
    }

    public function testStreamPayloadBecomesReferenceFieldNotNestedEnvelope(): void
    {
        [$client, $http] = $this->client();
        $client->appendWorkflowStream('wf', 'run', 'stream', [new WorkflowStreamAppendItem(str_repeat('x', 200), idempotencyKey: 'one')]);
        $item = $this->body($http->requests[2])['items'][0];
        self::assertArrayNotHasKey('payload', $item);
        self::assertSame('one', $item['idempotency_key']);
        self::assertSame(RuntimePayloads::SCHEMA, $item['payload_reference']['schema']);
    }

    public function testRuntimeOwnedLowLevelEnvelopeIsAcceptedAndStrictlyValidated(): void
    {
        $transport = new FakeTransport([[]]);
        $client = new Client('https://server.example', transport: $transport);
        $ref = self::reference($client->payloadCodec()->encode('value'));
        $command = ['type' => 'complete_workflow', 'result' => ['codec' => 'avro', 'external_payload' => $ref]];
        $client->completeWorkflowTask('task', 'worker', 1, [$command]);
        self::assertSame($command, $transport->requests[0]['body']['commands'][0]);
        $command['result']['external_payload']['uri'] = 'https://unexpected.example';
        $this->expectException(CodecException::class);
        $client->completeWorkflowTask('task', 'worker', 1, [$command]);
    }

    #[DataProvider('invalidResponseProvider')]
    public function testInvalidUploadResponsePreventsCompletion(array $response, string $reason): void
    {
        [$client, $http] = $this->client(uploadResponse: new Response(201, [], json_encode($response)));
        try {
            $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
            self::fail('Expected upload response validation failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame($reason, $exception->reason);
        }
        self::assertCount(2, $http->requests);
    }

    public static function invalidResponseProvider(): iterable
    {
        $blob = (new AvroPayloadCodec())->encode(str_repeat('x', 200));
        $response = ['schema' => 'durable-workflow.v2.runtime-external-payload-upload.v1', 'transport_version' => 1, 'reference' => self::reference($blob)];
        yield 'wrong version' => [array_replace($response, ['transport_version' => 2]), 'external_payload_unsupported'];
        foreach (['size_bytes' => 1, 'sha256' => str_repeat('0', 64), 'reference_id' => 'https://outside.example', 'codec' => 'json'] as $field => $value) {
            $changed = $response;
            $changed['reference'][$field] = $value;
            yield $field => [$changed, in_array($field, ['size_bytes', 'sha256'], true) ? 'external_payload_integrity_mismatch' : 'external_payload_unsupported'];
        }
    }

    public function testAdmissionFailurePreservesIdentityAndReasonOnRetry(): void
    {
        [$client, $http] = $this->client(uploadResponse: new Response(429, [], '{"reason":"external_payload_namespace_bytes_exhausted","retryable":true}'));
        for ($attempt = 0; $attempt < 2; ++$attempt) {
            try {
                $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
                self::fail('Expected admission failure.');
            } catch (ServerException $exception) {
                self::assertSame(429, $exception->status);
                self::assertSame('external_payload_namespace_bytes_exhausted', $exception->reason);
                self::assertTrue($exception->details['retryable']);
            }
        }
        self::assertCount(3, $http->requests);
        self::assertSame((string) $http->requests[1]->getBody(), (string) $http->requests[2]->getBody());
        self::assertSame($http->requests[1]->getHeaders(), $http->requests[2]->getHeaders());
    }

    public function testRetryableUploadFailureResendsExactBytesBeforeStartingOneWorkflow(): void
    {
        [$client, $http] = $this->client(uploadResponse: self::unavailableResponse(), retryUploadResponse: new Response(201, [],
            json_encode(['schema' => 'durable-workflow.v2.runtime-external-payload-upload.v1', 'transport_version' => 1,
                'reference' => self::reference((new AvroPayloadCodec())->encode([str_repeat('x', 200)]))])));
        $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);

        self::assertCount(4, $http->requests);
        self::assertSame((string) $http->requests[1]->getBody(), (string) $http->requests[2]->getBody());
        self::assertSame($http->requests[1]->getHeaders(), $http->requests[2]->getHeaders());
        self::assertLessThan($http->options[1]['timeout'], $http->options[2]['timeout']);
        self::assertStringEndsWith('/api/workflows', $http->requests[3]->getUri()->getPath());
    }

    public function testDrainingReservationRetryKeepsTheOriginalCompletionSlot(): void
    {
        $blob = (new AvroPayloadCodec())->encode(str_repeat('x', 200));
        [$client, $http] = $this->client(self::completionDiscovery(), workerOnly: true, drainUnbound: true,
            uploadResponse: self::unavailableResponse(), retryUploadResponse: new Response(201, [],
                json_encode(['schema' => 'durable-workflow.v2.runtime-external-payload-upload.v1', 'transport_version' => 1,
                    'reference' => self::reference($blob)])));
        $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));

        self::assertCount(5, $http->requests);
        self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        self::assertNotSame('', $http->requests[2]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        self::assertSame($http->requests[2]->getHeaders(), $http->requests[3]->getHeaders());
        self::assertSame($blob, (string) $http->requests[2]->getBody());
        self::assertSame($blob, (string) $http->requests[3]->getBody());
        self::assertSame('attempt', $this->body($http->requests[4])['activity_attempt_id']);
    }

    #[DataProvider('unavailableRetryRefusals')]
    public function testUploadRetryDoesNotRepeatAfterASecondFailure(int $status, array $refusal): void
    {
        [$client, $http] = $this->client(uploadResponse: self::unavailableResponse(), retryUploadResponse: new Response($status, [], json_encode($refusal)));
        try {
            $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
            self::fail('A failed retry must not send completion.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame($status, $exception->status);
            self::assertSame($refusal, $exception->details);
        }
        self::assertCount(3, $http->requests);
    }

    public static function unavailableRetryRefusals(): iterable
    {
        yield 'still unavailable' => [503, json_decode((string) self::unavailableResponse()->getBody(), true)];
        yield 'slot conflict' => [409, ['reason' => 'external_payload_completion_conflict', 'retryable' => false]];
        yield 'lost lease' => [409, ['reason' => 'external_payload_completion_lease_rejected', 'retryable' => false]];
    }

    #[DataProvider('unavailableNonRetryResponses')]
    public function testUploadRefusalRequiresTheExactRetryableRuntimeEnvelope(array $refusal): void
    {
        [$client, $http] = $this->client(uploadResponse: new Response(503, [], json_encode($refusal)));
        try {
            $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);
            self::fail('This refusal cannot authorize a retry.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame($refusal, $exception->details);
        }
        self::assertCount(2, $http->requests);
    }

    public static function unavailableNonRetryResponses(): iterable
    {
        $body = json_decode((string) self::unavailableResponse()->getBody(), true);
        yield 'not retryable' => [array_replace($body, ['retryable' => false])];
        yield 'string boolean' => [array_replace($body, ['retryable' => 'true'])];
        yield 'unknown schema' => [array_replace($body, ['schema' => 'unknown'])];
        yield 'different error' => [array_replace($body, ['reason' => 'external_payload_unauthorized'])];
        unset($body['schema']);
        yield 'generic unavailable' => [$body];
    }

    private static function unavailableResponse(): Response
    {
        return new Response(503, [], '{"schema":"durable-workflow.v2.runtime-external-payload-error.v1","reason":"external_payload_unavailable","status":503,"retryable":true}');
    }

    #[DataProvider('completionProvider')]
    public function testDrainingRetryBindsTheExactCompletionSlot(string $path, array $body, string $kind, array $slot): void
    {
        [, $http, $transport] = $this->client(self::completionDiscovery(), workerOnly: true, drainUnbound: true);
        $prepared = (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST', $path, true,
            ['Authorization' => 'Bearer fixture-worker', 'X-Namespace' => 'tenant-one']);
        self::assertCount(3, $http->requests);
        self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        $context = json_decode($http->requests[2]->getHeaderLine('X-Durable-Workflow-Payload-Completion'), true, flags: JSON_THROW_ON_ERROR);
        self::assertSame(['schema' => 'durable-workflow.v2.payload-completion-context.v1',
            'kind' => $kind, 'task_id' => 'task', 'attempt' => $kind === 'activity' ? 'attempt' : 2,
            'lease_owner' => 'worker', 'operation' => str_ends_with($path, '/fail') ? 'fail' : 'complete', 'slot' => $slot], $context);
        self::assertSame((string) $http->requests[1]->getBody(), (string) $http->requests[2]->getBody());
        self::assertSame('Bearer fixture-worker', $http->requests[2]->getHeaderLine('Authorization'));
        self::assertSame('tenant-one', $http->requests[2]->getHeaderLine('X-Namespace'));
        self::assertStringContainsString(RuntimePayloads::SCHEMA, json_encode($prepared));
    }

    public static function completionProvider(): iterable
    {
        $envelope = (new AvroPayloadCodec())->envelope(str_repeat('x', 300));
        $activity = ['lease_owner' => 'worker', 'activity_attempt_id' => 'attempt'];
        yield 'activity result' => ['/worker/activity-tasks/task/complete', $activity + ['result' => $envelope], 'activity', ['result']];
        yield 'activity failure' => ['/worker/activity-tasks/task/fail', $activity + ['failure' => ['details' => $envelope]], 'activity', ['failure', 'details']];
        yield 'query result' => ['/worker/query-tasks/task/complete', ['lease_owner' => 'worker', 'query_task_attempt' => 2,
            'result_envelope' => $envelope], 'query', ['result_envelope']];
        $workflow = ['lease_owner' => 'worker', 'workflow_task_attempt' => 2];
        foreach (RuntimePayloadUploads::COMMAND_FIELDS as $type => $fields) {
            foreach ($fields as $field) {
                yield $type.'.'.$field => ['/worker/workflow-tasks/task/complete',
                    $workflow + ['commands' => [['type' => $type, $field => $envelope]]], 'workflow', ['commands', 0, $field]];
            }
        }
        yield 'workflow failure' => ['/worker/workflow-tasks/task/complete',
            $workflow + ['commands' => [['type' => 'fail_workflow', 'exception' => ['details' => $envelope]]]],
            'workflow', ['commands', 0, 'exception', 'details']];
        yield 'workflow stream' => ['/worker/workflow-tasks/task/complete',
            $workflow + ['commands' => [['type' => 'complete_workflow', 'workflow_stream' => ['items' => [['payload' => $envelope]]]]]],
            'workflow', ['commands', 0, 'workflow_stream', 'items', 0, 'payload']];
    }

    #[DataProvider('preparedCompletionProvider')]
    public function testPreparedDrainingRetryPreservesClaimOperationAndBytes(string $path, array $body, string $operation, array $slot, array $identity): void
    {
        $discovery = self::completionDiscovery();
        $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context']['prepared_schema']
            = 'durable-workflow.v2.payload-completion-context.v2';
        [, $http, $transport] = $this->client($discovery, workerOnly: true, drainUnbound: true);
        $prepared = (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST', $path, true,
            ['Authorization' => 'Bearer fixture-worker', 'X-Namespace' => 'tenant-one', 'X-Durable-Workflow-Protocol-Version' => '1.20']);
        self::assertCount(3, $http->requests);
        self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        self::assertSame(['schema' => 'durable-workflow.v2.payload-completion-context.v2', 'kind' => 'workflow',
            'task_id' => 'task', 'attempt' => 2, 'lease_owner' => 'worker', 'operation' => 'local_activity_'.$operation,
            'slot' => $slot, ...$identity], json_decode($http->requests[2]->getHeaderLine('X-Durable-Workflow-Payload-Completion'), true, flags: JSON_THROW_ON_ERROR));
        self::assertSame((string) $http->requests[1]->getBody(), (string) $http->requests[2]->getBody());
        self::assertSame('Bearer fixture-worker', $http->requests[2]->getHeaderLine('Authorization'));
        self::assertSame('tenant-one', $http->requests[2]->getHeaderLine('X-Namespace'));
        self::assertSame('1.20', $http->requests[2]->getHeaderLine('X-Durable-Workflow-Protocol-Version'));
        self::assertStringContainsString(RuntimePayloads::SCHEMA, json_encode($prepared));
    }

    public static function preparedCompletionProvider(): iterable
    {
        $envelope = (new AvroPayloadCodec())->envelope(str_repeat('x', 300));
        $claim = ['lease_owner' => 'worker', 'workflow_task_attempt' => 2];
        foreach (['prepare', 'recover'] as $operation) {
            yield $operation => ['/worker/workflow-tasks/task/local-activities/'.$operation,
                $claim + ['sequence' => 7, 'descriptor' => ['arguments' => $envelope]], $operation,
                ['descriptor', 'arguments'], ['sequence' => 7]];
        }
        yield 'outcome' => ['/worker/workflow-tasks/task/local-activities/backend%2Dattempt/outcome',
            $claim + ['report' => ['result' => $envelope]], 'outcome', ['report', 'result'], ['activity_attempt_id' => 'backend-attempt']];
        yield 'checkpoint' => ['/worker/workflow-tasks/task/local-activities/checkpoint',
            $claim + ['checkpoint_id' => 'prefix-7', 'start_sequence' => 5,
                'commands' => [['type' => 'record_side_effect', 'result' => $envelope]]],
            'checkpoint', ['commands', 0, 'result'], ['checkpoint_id' => 'prefix-7']];
        foreach ([0, 1] as $largeMember) {
            $small = (new AvroPayloadCodec())->envelope([]);
            yield 'whole group member '.$largeMember => ['/worker/workflow-tasks/task/local-activities/checkpoint-group',
                $claim + ['checkpoint_id' => 'whole-group-7', 'start_sequence' => 5,
                    'commands' => [
                        ['type' => 'start_child_workflow', 'arguments' => $largeMember === 0 ? $envelope : $small],
                        ['type' => 'prepare_local_activity', 'arguments' => $largeMember === 1 ? $envelope : $small],
                    ]],
                'group_checkpoint', ['commands', $largeMember, 'arguments'], ['checkpoint_id' => 'whole-group-7']];
        }
    }

    public function testScopePrefixDrainingRetryUsesScopeDiscoveryWithoutLocalActivityCapability(): void
    {
        $discovery = self::completionDiscovery();
        $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context']['scope_schema']
            = 'durable-workflow.v2.payload-completion-context.v2';
        [, $http, $transport] = $this->client($discovery, workerOnly: true, drainUnbound: true);
        $blob = (new AvroPayloadCodec())->envelope(str_repeat('before-scope', 100));
        $body = ['lease_owner' => 'worker', 'workflow_task_attempt' => 2, 'checkpoint_id' => 'prefix-seven',
            'start_sequence' => 7, 'commands' => [['type' => 'record_side_effect', 'result' => $blob]]];
        $result = (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST',
            '/worker/workflow-tasks/task/cancellation-scopes/checkpoint', true,
            ['Authorization' => 'Bearer fixture-worker', 'X-Namespace' => 'tenant-one', 'X-Durable-Workflow-Protocol-Version' => '1.20']);
        self::assertCount(3, $http->requests);
        self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        self::assertSame(['schema' => 'durable-workflow.v2.payload-completion-context.v2', 'kind' => 'workflow',
            'task_id' => 'task', 'attempt' => 2, 'lease_owner' => 'worker', 'operation' => 'cancellation_scope_checkpoint',
            'slot' => ['commands', 0, 'result'], 'checkpoint_id' => 'prefix-seven'],
            json_decode($http->requests[2]->getHeaderLine('X-Durable-Workflow-Payload-Completion'), true, flags: JSON_THROW_ON_ERROR));
        self::assertSame((string) $http->requests[1]->getBody(), (string) $http->requests[2]->getBody());
        self::assertSame('Bearer fixture-worker', $http->requests[2]->getHeaderLine('Authorization'));
        self::assertStringContainsString(RuntimePayloads::SCHEMA, json_encode($result));
    }

    #[DataProvider('unsupportedScopeCompletionProvider')]
    public function testScopeUploadCannotInventDrainingAuthority(?string $schema, string $protocol, array $changes): void
    {
        $discovery = self::completionDiscovery();
        $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context']['scope_schema'] = $schema;
        [, $http, $transport] = $this->client($discovery, drainUnbound: true);
        $body = array_replace(['lease_owner' => 'worker', 'workflow_task_attempt' => 2, 'checkpoint_id' => 'prefix-one',
            'start_sequence' => 1, 'commands' => [['type' => 'record_side_effect',
                'result' => (new AvroPayloadCodec())->envelope(str_repeat('x', 300))]]], $changes);
        try {
            (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST',
                '/worker/workflow-tasks/task/cancellation-scopes/checkpoint', true, ['X-Durable-Workflow-Protocol-Version' => $protocol]);
            self::fail('Unqualified scope upload must preserve the draining refusal.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('storage_pressure', $exception->reason);
        }
        self::assertCount(2, $http->requests);
        foreach ($http->requests as $request) {
            self::assertSame('', $request->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
        }
    }

    public static function unsupportedScopeCompletionProvider(): array
    {
        $schema = 'durable-workflow.v2.payload-completion-context.v2';
        return [
            [null, '1.20', []], ['unknown', '1.20', []], [$schema, '1.19', []],
            [$schema, '1.20', ['checkpoint_id' => null]], [$schema, '1.20', ['workflow_task_attempt' => '2']],
            [$schema, '1.20', ['lease_owner' => '']],
        ];
    }

    #[DataProvider('unsupportedPreparedCompletionProvider')]
    public function testPreparedUploadCannotInventDrainingAuthority(?string $schema, string $protocol, bool $worker, array $changes): void
    {
        $discovery = self::completionDiscovery();
        $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context']['prepared_schema'] = $schema;
        [, $http, $transport] = $this->client($discovery, drainUnbound: true);
        $body = array_replace(['lease_owner' => 'worker', 'workflow_task_attempt' => 2, 'sequence' => 7,
            'descriptor' => ['arguments' => (new AvroPayloadCodec())->envelope(str_repeat('x', 300))]], $changes);
        try {
            (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request($body, 'POST',
                '/worker/workflow-tasks/task/local-activities/prepare', $worker, ['X-Durable-Workflow-Protocol-Version' => $protocol]);
            if ($worker) {
                self::fail('Unqualified prepared upload must preserve the draining refusal.');
            }
        } catch (ExternalPayloadException $exception) {
            self::assertSame('storage_pressure', $exception->reason);
        }
        self::assertCount($worker ? 2 : 0, $http->requests);
    }

    public static function unsupportedPreparedCompletionProvider(): iterable
    {
        $schema = 'durable-workflow.v2.payload-completion-context.v2';
        yield 'older Server' => [null, '1.20', true, []];
        yield 'unknown schema' => ['unknown', '1.20', true, []];
        yield 'default worker' => [$schema, '1.19', true, []];
        yield 'client' => [$schema, '1.20', false, []];
        yield 'missing original epoch' => [$schema, '1.20', true, ['workflow_task_attempt' => null]];
        yield 'wrong sequence type' => [$schema, '1.20', true, ['sequence' => '7']];
        yield 'invalid owner' => [$schema, '1.20', true, ['lease_owner' => "worker\n"]];
    }

    public function testPreparedUploadDoesNotRetryAnAdmittedDrainingResponse(): void
    {
        $discovery = self::completionDiscovery();
        $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context']['prepared_schema']
            = 'durable-workflow.v2.payload-completion-context.v2';
        [, $http, $transport] = $this->client($discovery, uploadResponse: new Response(503, [],
            '{"reason":"storage_pressure","storage_state":"draining","request_admitted":true}'));
        try {
            (new RuntimePayloadUploads($transport, 'https://runtime.test'))->request([
                'lease_owner' => 'worker', 'workflow_task_attempt' => 2, 'sequence' => 7,
                'descriptor' => ['arguments' => (new AvroPayloadCodec())->envelope(str_repeat('x', 300))],
            ], 'POST', '/worker/workflow-tasks/task/local-activities/prepare', true, ['X-Durable-Workflow-Protocol-Version' => '1.20']);
            self::fail('An admitted response cannot authorize the draining fallback.');
        } catch (ExternalPayloadException $exception) {
            self::assertTrue($exception->details['request_admitted']);
        }
        self::assertCount(2, $http->requests);
    }

    public function testCompletionCapabilityDoesNotChangeNormalUploads(): void
    {
        [$client, $http] = $this->client(self::completionDiscovery());
        $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
        self::assertCount(3, $http->requests);
        self::assertSame('', $http->requests[1]->getHeaderLine('X-Durable-Workflow-Payload-Completion'));
    }

    public function testLateUploadPressurePreservesTheWorkerResultRetryContract(): void
    {
        $body = ['reason' => 'storage_pressure', 'storage_state' => 'fenced', 'retryable' => true, 'retry_after_seconds' => 5];
        [$client] = $this->client(self::completionDiscovery(), uploadResponse: new Response(503, [], json_encode($body)));
        try {
            $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
            self::fail('Expected late upload refusal.');
        } catch (ExternalPayloadException $exception) {
            self::assertTrue($exception->isStorageAdmissionFailure());
            self::assertSame($body, $exception->details, 'Do not rewrite the Server response.');
        }
        self::assertFalse((new ServerException('Late ordinary mutation', 503, 'storage_pressure', $body))->isStorageAdmissionFailure());
        self::assertFalse((new ExternalPayloadException('Invalid admitted claim', 503, 'storage_pressure',
            $body + ['request_admitted' => true]))->isStorageAdmissionFailure());
    }

    #[DataProvider('unsupportedCompletionProvider')]
    public function testDrainingDoesNotAuthorizeClientOrUnsupportedWorkerUploads(bool $worker, ?array $capability): void
    {
        $discovery = self::discovery();
        if ($capability !== null) {
            $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context'] = $capability;
        }
        [$client, $http] = $this->client($discovery, drainUnbound: true);
        try {
            if ($worker) {
                $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
            } else {
                $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);
            }
            self::fail('Draining refusal must be preserved.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('storage_pressure', $exception->reason);
        }
        self::assertCount(2, $http->requests);
    }

    public static function unsupportedCompletionProvider(): iterable
    {
        yield 'older Server' => [true, null];
        yield 'unknown schema' => [true, ['schema' => 'unknown', 'header' => 'X-Durable-Workflow-Payload-Completion']];
        yield 'unexpected header' => [true, ['schema' => 'durable-workflow.v2.payload-completion-context.v1', 'header' => 'Authorization']];
        yield 'client input' => [false, ['schema' => 'durable-workflow.v2.payload-completion-context.v1', 'header' => 'X-Durable-Workflow-Payload-Completion']];
    }

    public function testRejectedBoundRetryDoesNotLoopOrSendCompletion(): void
    {
        [$client, $http] = $this->client(self::completionDiscovery(), drainUnbound: true,
            uploadResponse: new Response(409, [], '{"reason":"external_payload_completion_lease_rejected","retryable":false}'));
        try {
            $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
            self::fail('Rejected lease must not complete.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame(409, $exception->status);
            self::assertSame('external_payload_completion_lease_rejected', $exception->reason);
        }
        self::assertCount(3, $http->requests);
    }

    private static function completionDiscovery(): array
    {
        $discovery = self::discovery();
        $discovery['namespace']['external_payload_storage']['transport']['upload']['completion_context'] = [
            'schema' => 'durable-workflow.v2.payload-completion-context.v1', 'header' => 'X-Durable-Workflow-Payload-Completion'];

        return $discovery;
    }

    public function testDiscoveryCannotRedirectUploadToAnotherHost(): void
    {
        $policy = self::discovery();
        $policy['namespace']['external_payload_storage']['transport']['upload']['path'] = 'https://unexpected.example';
        [$client, $http] = $this->client($policy);
        try {
            $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);
            self::fail('Expected invalid discovery failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('external_payload_unsupported', $exception->reason);
        }
        self::assertCount(1, $http->requests);
    }

    public function testUploadRedirectIsNotFollowed(): void
    {
        [$client, $http] = $this->client(uploadResponse: new Response(307, ['Location' => 'https://unexpected.example'], '{}'));
        try {
            $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);
            self::fail('Expected redirect rejection.');
        } catch (ServerException $exception) {
            self::assertSame(307, $exception->status);
        }
        self::assertCount(2, $http->requests);
        self::assertFalse($http->options[1]['allow_redirects']);
        self::assertSame(45, $http->options[1]['timeout']);
    }

    #[DataProvider('uploadHttpFailureProvider')]
    public function testUploadHttpFailureHasStableReasonWithoutJson(int $status, string $reason): void
    {
        [$client, $http] = $this->client(uploadResponse: new Response($status, [], 'Upstream rejected request'));
        try {
            $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);
            self::fail('Expected upload HTTP failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame($status, $exception->status);
            self::assertSame($reason, $exception->reason);
        }
        self::assertCount(2, $http->requests);
    }

    public static function uploadHttpFailureProvider(): iterable
    {
        yield [401, 'external_payload_unauthorized'];
        yield [403, 'external_payload_unauthorized'];
        yield [413, 'external_payload_oversized'];
        yield [503, 'external_payload_unavailable'];
    }

    public function testOversizedUploadResponseIsRejected(): void
    {
        [$client, $http] = $this->client(uploadResponse: new Response(201, [], str_repeat('x', 65537)));
        try {
            $client->startWorkflow('echo', 'one', 'queue', [str_repeat('x', 200)]);
            self::fail('Expected bounded response failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('external_payload_unsupported', $exception->reason);
        }
        self::assertCount(2, $http->requests);
    }

    public function testUploadConnectionFailureRetainsWorkerRetryClassification(): void
    {
        $transport = new class(self::discovery()) implements PayloadUploadTransport {
            public function __construct(private array $discovery) {}
            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                return $this->discovery;
            }
            public function uploadPayload(string $uri, array $headers, string $blob, int $timeoutSeconds): array
            {
                throw new TransportException('Connection closed after upload.', transientConnectionFailure: true);
            }
        };
        $client = new Client('https://runtime.test', transport: $transport, workerToken: 'fixture-worker');
        try {
            $client->completeActivityTask('task', 'attempt', 'worker', str_repeat('x', 200));
            self::fail('Expected upload connection failure.');
        } catch (ExternalPayloadException $exception) {
            self::assertSame('external_payload_unavailable', $exception->reason);
            self::assertTrue($exception->isTransientConnectionFailure());
        }
    }

    public function testMixedLocalFailureUsesTheExistingUploadPlannerWithoutChangingBusinessPayloads(): void
    {
        foreach ([false, true] as $hasFailure) {
            $policy = self::discovery();
            $policy['limits']['max_payload_bytes'] = 2097152;
            $policy['namespace']['external_payload_storage']['threshold_bytes'] = 2097152;
            $policy['namespace']['external_payload_storage']['transport']['limits']['max_payload_bytes'] = 8388608;
            [$client, $http] = $this->client(discovery: $policy);
            $value = ['text' => str_repeat('p', 900000), 'whole' => 1.0, 'zero' => -0.0];
            $envelope = $client->payloadCodec()->envelope($value);
            $attempts = [];
            if ($hasFailure) {
                $attempts[] = ['attempt_number' => 1, 'outcome' => 'failed', 'message' => 'bounded failure',
                    'exception_type' => 'OriginalFailure', 'non_retryable' => false, 'backoff_seconds' => 3, 'heartbeats' => []];
            }
            $attempts[] = ['attempt_number' => count($attempts) + 1, 'outcome' => 'completed', 'heartbeats' => []];
            $client->completeWorkflowTask('original-task', 'original-owner', 7, [
                ['type' => 'record_local_activity', 'activity_type' => 'business', 'outcome' => 'completed',
                    'result' => $envelope, 'attempts' => $attempts],
            ]);
            $completion = $http->requests[array_key_last($http->requests)];
            $body = $this->body($completion);
            self::assertSame('original-owner', $body['lease_owner']);
            self::assertSame(7, $body['workflow_task_attempt']);
            self::assertSame($attempts, $body['commands'][0]['attempts']);
            if ($hasFailure) {
                self::assertCount(3, $http->requests);
                self::assertSame($envelope['blob'], (string) $http->requests[1]->getBody());
                self::assertLessThanOrEqual(1048576, strlen((string) $completion->getBody()));
                self::assertArrayHasKey('external_payload', $body['commands'][0]['result']);
                self::assertSame(self::reference($envelope['blob']), $body['commands'][0]['result']['external_payload']);
            } else {
                self::assertCount(2, $http->requests);
                self::assertGreaterThan(1048576, strlen((string) $completion->getBody()));
                self::assertSame($envelope, $body['commands'][0]['result']);
            }
        }
    }

    private function client(?array $discovery = null, bool $workerOnly = false, ?Response $uploadResponse = null, bool $drainUnbound = false, ?Response $retryUploadResponse = null, ?Response $completionResponse = null): array
    {
        $http = new class($discovery ?? self::discovery(), $uploadResponse, $drainUnbound, $retryUploadResponse, $completionResponse) {
            public array $requests = [];
            public array $options = [];
            private string $uploadBody;
            private int $uploadAttempts = 0;
            public function __construct(private array $discovery, private ?Response $uploadResponse, private bool $drainUnbound, private ?Response $retryUploadResponse, private ?Response $completionResponse)
            {
                $this->uploadBody = (string) $uploadResponse?->getBody();
            }
            public function __invoke(RequestInterface $request, array $options): \GuzzleHttp\Promise\PromiseInterface
            {
                $this->requests[] = $request;
                $this->options[] = $options;
                $path = $request->getUri()->getPath();
                if (str_ends_with($path, '/cluster/info')) {
                    $response = $this->discovery;
                } elseif (str_ends_with($path, '/external-payloads/v1')) {
                    if ($this->drainUnbound && !$request->hasHeader('X-Durable-Workflow-Payload-Completion')) {
                        return Create::promiseFor(new Response(503, [], '{"reason":"storage_pressure","storage_state":"draining","request_admitted":false}'));
                    }
                    if ($this->uploadResponse !== null) {
                        if (++$this->uploadAttempts > 1 && $this->retryUploadResponse !== null) {
                            return Create::promiseFor($this->retryUploadResponse);
                        }
                        return Create::promiseFor(new Response($this->uploadResponse->getStatusCode(), $this->uploadResponse->getHeaders(), $this->uploadBody));
                    }
                    $response = ['schema' => 'durable-workflow.v2.runtime-external-payload-upload.v1', 'transport_version' => 1,
                        'reference' => RuntimePayloadUploadTest::reference((string) $request->getBody())];
                } elseif ((str_contains($path, '/workflow-tasks/') || str_ends_with($path, '/continuation/complete'))
                    && str_ends_with($path, '/complete') && $this->completionResponse !== null) {
                    return Create::promiseFor($this->completionResponse);
                } else {
                    $response = ['outcome' => 'completed'];
                }

                return Create::promiseFor(new Response(200, [], json_encode($response, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION)));
            }
        };
        $transport = new Psr18Transport(new GuzzleClient(['handler' => $http]));
        $client = new Client('https://runtime.test/api/runtime/v1/namespaces/fixture', namespace: 'tenant-one',
            transport: $transport,
            controlToken: $workerOnly ? null : 'fixture-client', workerToken: 'fixture-worker');

        return [$client, $http, $transport];
    }

    private static function discovery(): array
    {
        return ['limits' => ['max_payload_bytes' => 4096], 'namespace' => ['external_payload_storage' => [
            'status' => 'available', 'threshold_bytes' => 128,
            'transport' => ['schema' => 'durable-workflow.v2.runtime-external-payload-transport.v1', 'version' => 1,
                'reference_schema' => RuntimePayloads::SCHEMA, 'mode' => 'authenticated_namespace_runtime',
                'upload' => ['method' => 'POST', 'path' => '/api/external-payloads/v1'],
                'fetch' => ['method' => 'GET', 'path_template' => '/api/external-payloads/v1/{referenceId}'],
                'limits' => ['max_payload_bytes' => 16384, 'request_timeout_seconds' => 45]],
        ]]];
    }

    public static function reference(string $blob): array
    {
        return ['schema' => RuntimePayloads::SCHEMA, 'reference_id' => 'ep_01ARZ3NDEKTSV4RRFFQ69G5FAV',
            'codec' => 'avro', 'size_bytes' => strlen($blob), 'sha256' => hash('sha256', $blob)];
    }

    private function body(RequestInterface $request): array
    {
        return json_decode((string) $request->getBody(), true, flags: JSON_THROW_ON_ERROR);
    }
}
