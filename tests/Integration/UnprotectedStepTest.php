<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Tests\Support\ObservedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * What payload protection doesn't cover, against a real Server: such a step ends the run at once, and the reason for
 * cancelling a scope stays in the worker.
 *
 * DURABLE_WORKFLOW_SCOPES_URL names the Server. The worker runs in a forked process and writes every request to a file.
 */
final class UnprotectedStepTest extends TestCase
{
    private const PRIVATE_TEXT = 'Customer Ada Example asked for it';
    /** With a space, so it can't be in base64 by chance. A stack trace has only the first 15 characters of an argument. */
    private const SEARCHED = 'Customer Ada';

    private int $worker = 0;

    private string $requests = '';

    protected function tearDown(): void
    {
        $this->stopWorker();
        if ($this->requests !== '') {
            @unlink($this->requests);
        }
    }

    #[DataProvider('steps')]
    public function testTheRunEndsAtOnceWithAnErrorThatNamesTheStep(string $step, string $message): void
    {
        $client = $this->client();
        $queue = 'php-unprotected-step-'.bin2hex(random_bytes(4));
        $run = $client->startWorkflow($step, $queue, $queue, [self::PRIVATE_TEXT])->selectedRunId;
        $this->startWorker($queue);

        $events = $this->eventsOnceClosed($client, $queue, $run);

        self::assertSame(['StartAccepted', 'WorkflowStarted', 'WorkflowFailed'],
            array_values(array_diff(array_column($events, 'event_type'), ['CancellationScopeOpened'])));
        $failed = $events[array_key_last($events)];
        self::assertSame($message, $failed['payload']['message'] ?? null, json_encode($failed, JSON_THROW_ON_ERROR));
        self::assertCount(1, $this->completions(), 'The task must not be tried again.');
        self::assertStringNotContainsString(self::SEARCHED, (string) file_get_contents($this->requests));
    }

    /** @return iterable<string, array{string, string}> */
    public static function steps(): iterable
    {
        $local = "Payload protection doesn't cover local activities, so this workflow can't run one while protection is on.";
        $nexus = "Payload protection doesn't cover Nexus operations, so this workflow can't start one while protection is on.";
        yield 'local activity' => ['local', $local];
        yield 'local activity in a scope' => ['local-in-scope', $local];
        yield 'signal' => ['signal', "Payload protection doesn't cover signals to other workflows, so this workflow can't send one while protection is on."];
        yield 'Nexus operation' => ['nexus', $nexus];
        yield 'Nexus operation in a scope' => ['nexus-in-scope', $nexus];
        yield 'message stream' => ['read', "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on."];
        yield 'stream' => ['stream', "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on."];
    }

    /**
     * A run that read a message stream before protection was turned on goes on, also with a worker that has only its history.
     * A stream that it never read before ends it.
     */
    #[DataProvider('readers')]
    public function testARunThatReadAMessageStreamGoesOnWithProtection(string $workflow, int $readBefore, ?string $message): void
    {
        $plain = $this->client(false);
        $queue = 'php-stream-reader-'.bin2hex(random_bytes(4));
        $run = $plain->startWorkflow($workflow, $queue, $queue)->selectedRunId;
        $this->startWorker($queue, false);
        for ($position = 1; $position <= 3; ++$position) {
            // The wait for this message is in history before the message is.
            $this->eventsUntilCount($plain, $queue, $run, 'ConditionWaitOpened', $position);
            if ($position > $readBefore) {
                $this->stopWorker();
                $this->startWorker($queue);
            }
            $plain->appendMessageStream($queue, 'orders', "message-{$position}", [$position]);
        }

        $events = $this->eventsOnceClosed($plain, $queue, $run);
        if ($message !== null) {
            $closed = $events[array_key_last($events)];
            self::assertSame($message, $closed['payload']['message'] ?? null, json_encode($closed, JSON_THROW_ON_ERROR));

            return;
        }
        self::assertSame([[1], [2], [3]], $this->client(true)->workflowHandle($queue, $run)->result(timeoutSeconds: 10));
        self::assertNotSame([], array_filter($this->completions(), static fn (array $body): bool => isset($body['message_stream_cursors'])));
    }

    /** @return iterable<string, array{string, int, ?string}> */
    public static function readers(): iterable
    {
        yield 'waited for its first message' => ['read', 0, null];
        yield 'read one message' => ['read', 1, null];
        yield 'reads another stream' => ['read-another', 1,
            "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on."];
    }

    private function eventsUntilCount(Client $client, string $workflowId, string $run, string $kind, int $count): void
    {
        $deadline = microtime(true) + 30;
        do {
            usleep(200_000);
            $kinds = array_column($client->workflowHistory($workflowId, $run, 500)['events'], 'event_type');
        } while (count(array_keys($kinds, $kind, true)) < $count && microtime(true) < $deadline);
        self::assertCount($count, array_keys($kinds, $kind, true), implode(', ', $kinds));
    }

    /** The worker sends what comes before a scope in a request of its own. */
    public function testASideEffectBeforeAScopeLeavesTheWorkerEncrypted(): void
    {
        $client = $this->client();
        $queue = 'php-side-effect-'.bin2hex(random_bytes(4));
        $run = $client->startWorkflow('side-effect', $queue, $queue, [self::PRIVATE_TEXT])->selectedRunId;
        $this->startWorker($queue);

        self::assertSame('done', $client->workflowHandle($queue, $run)->result(timeoutSeconds: 30));
        $sent = array_values(array_filter(file($this->requests, FILE_IGNORE_NEW_LINES) ?: [],
            static fn (string $line): bool => str_contains($line, '/cancellation-scopes/checkpoint')));
        self::assertCount(1, $sent);
        $blob = json_decode($sent[0], true, flags: JSON_THROW_ON_ERROR)['body']['commands'][0]['result'];
        self::assertTrue(PayloadProtection::hasFrame($blob));
    }

    #[DataProvider('protection')]
    public function testTheReasonForCancellingAScopeStaysInTheWorker(bool $protected): void
    {
        $client = $this->client($protected);
        $queue = 'php-scope-reason-'.bin2hex(random_bytes(4));
        $run = $client->startWorkflow('scope', $queue, $queue, [self::PRIVATE_TEXT])->selectedRunId;
        $this->startWorker($queue, $protected);
        $this->eventsUntil($client, $queue, $run, 'SideEffectRecorded');
        // The next worker has only the history, so it replays the request and the delivery.
        $this->stopWorker();
        $this->startWorker($queue, $protected);
        $client->workflowHandle($queue, $run)->signalSelectedRun('finish');

        $seen = $client->workflowHandle($queue, $run)->result(timeoutSeconds: 60);
        $events = $this->eventsOnceClosed($client, $queue, $run);
        $kinds = array_column($events, 'event_type');
        $requested = $events[array_search('ScopeCancellationRequested', $kinds, true)]['payload'];
        $commands = array_values(array_filter(array_merge(...array_column($this->completions(), 'commands')),
            static fn (array $command): bool => $command['type'] === 'request_scope_cancellation'));
        self::assertCount(1, $commands);
        if ($protected) {
            self::assertArrayNotHasKey('reason', $commands[0]);
            self::assertNull($requested['reason'] ?? null);
            self::assertStringNotContainsString(self::SEARCHED, (string) file_get_contents($this->requests));
        } else {
            self::assertSame(self::PRIVATE_TEXT, $commands[0]['reason']);
            self::assertSame(self::PRIVATE_TEXT, $requested['reason']);
        }
        // Live, and in the worker that replayed it.
        $expected = $protected ? 'none' : self::PRIVATE_TEXT;
        self::assertSame(['live' => $expected, 'replayed' => $expected], $seen);
        self::assertSame($protected ? 1 : 0, substr_count((string) file_get_contents($this->requests), '"logged":"worker.scope_reason_left_out"'));
    }

    /** @return iterable<string, array{bool}> */
    public static function protection(): iterable
    {
        yield 'with protection' => [true];
        yield 'without protection' => [false];
    }

    private function client(bool $protected = true, ?ObservedTransport $transport = null, bool $allowPlaintext = false): Client
    {
        $url = getenv('DURABLE_WORKFLOW_SCOPES_URL');
        if (!is_string($url) || $url === '') {
            self::markTestSkipped('Set DURABLE_WORKFLOW_SCOPES_URL to run this connected check.');
        }
        if (!function_exists('pcntl_fork') || !function_exists('sodium_crypto_aead_xchacha20poly1305_ietf_encrypt')) {
            self::markTestSkipped('This check needs pcntl and sodium.');
        }
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($url, token: is_string($token) && $token !== '' ? $token : 'test-token', transport: $transport,
            payloadProtection: $protected ? new PayloadProtection(['live' => str_repeat('k', 32)], 'live', allowPlaintext: $allowPlaintext) : null);
    }

    private function startWorker(string $queue, bool $protected = true): void
    {
        if ($this->requests === '') {
            $this->requests = (string) tempnam(sys_get_temp_dir(), 'dw-unprotected-step-');
        }
        $file = $this->requests;
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid !== 0) {
            $this->worker = $pid;

            return;
        }
        try {
            $write = static function (array $line) use ($file): void {
                file_put_contents($file, json_encode($line, JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n", FILE_APPEND | LOCK_EX);
            };
            $transport = new ObservedTransport(before: static fn (string $uri, ?array $body) => $write(['uri' => $uri, 'body' => $body]));
            // It also has to read what was written before protection was turned on.
            $worker = new Worker($this->client($protected, $transport, allowPlaintext: true), $queue,
                diagnosticListener: static fn (string $event) => $write(['logged' => $event]));
            $worker->registerWorkflow('local', static fn (WorkflowContext $context, string $text): mixed => $context->localActivity(
                'charge', [$text], ['start_to_close_timeout' => 5]));
            $worker->registerWorkflow('signal', static fn (WorkflowContext $context, string $text): mixed => $context->signalExternalWorkflow(
                'another', 'paid', [$text]));
            $worker->registerWorkflow('nexus', static fn (WorkflowContext $context, string $text): mixed => $context->serviceOperation(
                'billing', 'cards', 'charge', $text));
            $worker->registerWorkflow('read', self::readsTwice(...));
            $worker->declareSignal('read', 'finish');
            $worker->registerWorkflow('read-another', static function (WorkflowContext $context): void {
                self::readsTwice($context);
                $context->messageStream('invoices')->receiveOne();
            });
            $worker->registerWorkflow('stream', static function (WorkflowContext $context, string $text): void {
                $context->appendWorkflowStream('progress', [new WorkflowStreamAppendItem($text)]);
            });
            $worker->registerWorkflow('side-effect', static function (WorkflowContext $context, string $text): string {
                $context->sideEffect(static fn (): string => $text);
                $context->cancellationScope(static fn (): mixed => $context->sleep(1));

                return 'done';
            });
            // A worker refuses these two in a scope anyway, and without protection it leaves the task to another worker.
            $worker->registerWorkflow('local-in-scope', static fn (WorkflowContext $context, string $text): mixed => $context->cancellationScope(
                static fn (): mixed => $context->localActivity('charge', [$text], ['start_to_close_timeout' => 5])));
            $worker->registerWorkflow('nexus-in-scope', static fn (WorkflowContext $context, string $text): mixed => $context->cancellationScope(
                static fn (): mixed => $context->serviceOperation('billing', 'cards', 'charge', $text)));
            $worker->registerWorkflow('scope', self::scopeWorkflow(...));
            $worker->declareSignal('scope', 'finish');
            $worker->run(2);
        } catch (\Throwable $exception) {
            fwrite(STDERR, $exception::class.': '.$exception->getMessage()."\n");
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }

    /** @return list<list<mixed>> */
    private static function readsTwice(WorkflowContext $context): array
    {
        $stream = $context->messageStream('orders');

        return [$stream->receiveOne()->arguments, $stream->receiveOne()->arguments, $stream->receiveOne()->arguments];
    }

    /** @return array{live: string, replayed: string} */
    private static function scopeWorkflow(WorkflowContext $context, string $text): array
    {
        $reason = 'not cancelled';
        try {
            $context->cancellationScope(static function (CancellationScope $scope) use ($context, $text): void {
                $scope->cancel($text);
                $context->sleep(3600);
            });
        } catch (WorkflowCancelled $cancelled) {
            $reason = $cancelled->context?->reason ?? 'none';
        }
        $live = $context->sideEffect(static fn (): string => $reason);
        $context->waitCondition(static fn (): bool => $context->signals('finish') !== [], 'finish');

        return ['live' => $live, 'replayed' => $reason];
    }

    private function stopWorker(): void
    {
        if ($this->worker !== 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
            $this->worker = 0;
        }
    }

    /** @return list<array<string, mixed>> The bodies of the workflow task completions that left the worker. */
    private function completions(): array
    {
        $bodies = [];
        foreach (file($this->requests, FILE_IGNORE_NEW_LINES) ?: [] as $line) {
            $request = json_decode($line, true, flags: JSON_THROW_ON_ERROR);
            if (preg_match('~/worker/workflow-tasks/[^/]+/(?:complete|fail)$~', $request['uri'] ?? '') === 1) {
                $bodies[] = $request['body'] + ['commands' => []];
            }
        }

        return $bodies;
    }

    /** @return list<array<string, mixed>> */
    private function eventsOnceClosed(Client $client, string $workflowId, string $run): array
    {
        return $this->eventsUntil($client, $workflowId, $run, 'WorkflowFailed', 'WorkflowCompleted');
    }

    /** @return list<array<string, mixed>> */
    private function eventsUntil(Client $client, string $workflowId, string $run, string ...$kinds): array
    {
        $deadline = microtime(true) + 30;
        do {
            usleep(200_000);
            $events = $client->workflowHistory($workflowId, $run, 500)['events'];
        } while (array_intersect($kinds, array_column($events, 'event_type')) === [] && microtime(true) < $deadline);
        self::assertNotSame([], array_intersect($kinds, array_column($events, 'event_type')),
            'History has '.implode(', ', array_column($events, 'event_type')));

        return $events;
    }
}
