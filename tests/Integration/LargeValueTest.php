<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\HistoryPayloadMissing;
use DurableWorkflow\Exception\QueryFailed;
use DurableWorkflow\Exception\UpdateFailed;
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Model\WorkflowStreamAppendItem;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CancellationScope;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Values that are too large for the Server, alone or together, and steps that are too many. An activity's code runs once, and the run ends (durable-workflow/.github#1060). */
final class LargeValueTest extends TestCase
{
    /** @var array<string, list<array{string, string, int}>> where the activity runs, what is large, and how large */
    private const CASES = [
        'a result' => [['ordinary', 'result', 3_000_000]],
        'a local result' => [['local', 'result', 3_000_000]],
        'a local result just under the limit' => [['local', 'result', 1_572_700]],
        'local heartbeats that only fit alone' => [['local', 'heartbeats', 1_900_000]],
        '20 local results that only fit alone' => [['20 local', 'result', 1_500_000]],
        '25 local arguments that only fit alone' => [['25 local', 'arguments', 1_500_000]],
        'arguments in a group that only fit alone' => [['two in a group', 'arguments', 1_500_000]],
        'a local result in a group' => [['group', 'result', 3_000_000]],
        'a local result that fits, before a failure' => [['local', 'result', 1_500_000], ['local', 'failure', 0]],
        'a local result that fits, after a failure' => [['local', 'failure', 0], ['local', 'result', 1_500_000]],
        'local heartbeats that fit' => [['local', 'heartbeats', 500_000]],
        'a local heartbeat' => [['local', 'heartbeats', 3_000_000]],
        'local results in a group, with storage' => [['group', 'result', 1_500_000], ['group', 'result', 3_000_000]],
        'results, with storage' => [['ordinary', 'result', 3_000_000], ['local', 'result', 3_000_000]],
    ];

    private string $id;
    private string $namespace = 'default';
    private string $log = '';
    private ?int $worker = null;

    protected function setUp(): void
    {
        if (!is_string(getenv('DURABLE_WORKFLOW_RUNTIME_URL')) || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL and pcntl.');
        }
        ini_set('memory_limit', '1G'); // for the exported history
        $this->id = 'large-value-'.bin2hex(random_bytes(6));
        $this->log = (string) tempnam(sys_get_temp_dir(), 'large');
    }

    protected function tearDown(): void
    {
        $this->stopWorker();
        if ($this->log !== '') {
            array_map(unlink(...), glob($this->log.'*') ?: []);
        }
    }

    /** @return iterable<string, array{string, bool, list<string>}> */
    public static function cases(): iterable
    {
        $fits = md5(str_repeat('x', 1_500_000));
        foreach ([
            'a result' => ['ActivityResultTooLarge'],
            'a local result' => ['ActivityResultTooLarge'],
            'a local result just under the limit' => [md5(str_repeat('x', 1_572_700))],
            'local heartbeats that only fit alone' => ['ActivityCodecError'],
            '20 local results that only fit alone' => array_fill(0, 20, $fits),
            '25 local arguments that only fit alone' => array_fill(0, 25, md5('sent')),
            'arguments in a group that only fit alone' => [md5('sent'), md5('sent')],
            'a local result in a group' => ['ActivityResultTooLarge'],
            'a local result that fits, before a failure' => [$fits, 'RuntimeException'],
            'a local result that fits, after a failure' => ['RuntimeException', $fits],
            'local heartbeats that fit' => [md5('sent')],
            'a local heartbeat' => ['ActivityCodecError'],
            'local results in a group, with storage' => [$fits, 'ActivityResultTooLarge'],
            'results, with storage' => array_fill(0, 2, md5(str_repeat('x', 3_000_000))),
        ] as $case => $expected) {
            yield $case => [$case, false, $expected];
            yield $case.', in a process of its own' => [$case, true, $expected];
        }
    }

    /** @param list<string> $expected */
    #[DataProvider('cases')]
    public function testEachActivityRunsOnceAndTheRunEnds(string $case, bool $processes, array $expected): void
    {
        if (str_ends_with($case, 'with storage')) {
            $this->useStorage();
        }
        $this->startWorker($processes);
        $client = $this->client();
        $answer = $client->startWorkflow('caller', $this->id, $this->id, [$case])->result(90);
        self::assertSame($expected, $answer);
        $ran = file($this->log, FILE_IGNORE_NEW_LINES) ?: [];
        sort($ran, SORT_NATURAL);
        self::assertSame(array_map(strval(...), array_keys($expected)), $ran, 'Each ran once, and no task failed.');
        if (count($expected) >= 20) {
            $held = array_map(intval(...), file($this->log.'.replays') ?: []);
            self::assertGreaterThan(5, count($held), 'The worker records them in between and replays.');
            self::assertLessThan(5, max($held), 'The worker holds the values of the replays before.');
        }

        if ($case === 'results, with storage' || count($expected) >= 20) {
            return; // A replay without a Server can't fetch what is in the storage, and an export has at most 32 MB.
        }
        $export = $client->exportPortableWorkflowHistory($this->id, (string) $client->describeWorkflow($this->id)->runId);
        $command = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(self::workflow(...), $export, $this->id)->commands[0];
        self::assertSame($expected, (new AvroPayloadCodec())->decodeEnvelope($command['result']), 'A replay gets the same results.');
    }

    /** @return iterable<string, array{string, string, bool}> */
    public static function steps(): iterable
    {
        foreach (['activity', 'local activity', 'child', 'signal', 'side effect', 'service', 'stream', 'continue as new', 'result'] as $step) {
            yield $step => [$step, 'can\'t be sent, because a payload can\'t hold its value: it has 40000', false];
        }
        yield 'stream, with storage' => ['stream', 'the limit is 2097152. Store the value elsewhere', true];
        yield 'more steps than the Server takes, before a local activity' => ['many steps', "The Server didn't record the steps so far. The Server answered history_transaction_limit_exceeded", false];
    }

    #[DataProvider('steps')]
    public function testAStepWithATooLargeValueFailsTheTaskAndKeepsWhatHasRun(string $step, string $message, bool $storage): void
    {
        if ($storage) {
            $this->useStorage();
        }
        $this->startWorker(false);
        $this->client()->startWorkflow('steps', $this->id, $this->id, [$step]);
        for ($until = time() + 60; count(preg_grep('/^failed/', file($this->log) ?: []) ?: []) < 2 && time() < $until;) {
            usleep(200_000);
        }
        $lines = file($this->log, FILE_IGNORE_NEW_LINES) ?: [];
        self::assertGreaterThanOrEqual(2, count(preg_grep('/^failed/', $lines) ?: []), 'The task is tried again, for corrected code.');
        self::assertStringContainsString($message, implode("\n", $lines));
        self::assertSame(['0'], array_values(preg_grep('/^\d+$/', $lines) ?: []), 'The local activity before it ran once.');
        self::assertFalse($this->client()->describeWorkflow($this->id)->isTerminal);
    }

    /** 196,592 characters are 262,144 bytes when encoded, which is the Server's limit for an answer. */
    public function testATooLargeAnswerFailsTheUpdateOrTheQueryAndTheWorkflowGoesOn(): void
    {
        $this->startWorker(false);
        $handle = $this->client()->startWorkflow('steps', $this->id, $this->id, ['wait']);
        $this->waitFor('0');
        // From 112,336 characters on, the encoded value and a readable copy together are over the limit. Only the encoded one is sent.
        foreach ([112_300, 112_400, 196_592] as $bytes) {
            self::assertSame($bytes, strlen($handle->query('answer', [$bytes])));
        }
        try {
            $handle->query('answer', [196_600]);
            self::fail('The query has no answer.');
        } catch (QueryFailed $failure) {
            self::assertStringContainsString("The query's result is too large", $failure->getMessage());
        }
        self::assertSame(196_592, strlen($handle->update('answer', [196_592], waitTimeoutSeconds: 30)));

        // The next task answers the update and runs a local activity.
        posix_kill((int) $this->worker, SIGKILL);
        pcntl_waitpid((int) $this->worker, $status);
        $client = $this->client();
        $client->updateWorkflow($this->id, 'answer', [196_600], waitFor: 'accepted', requestId: 'large');
        $handle->signal('go');
        $this->startWorker(false);
        self::assertSame('went on', $handle->result(90));
        self::assertSame(['0', '1'], file($this->log, FILE_IGNORE_NEW_LINES), 'Each local activity ran once.');
        try {
            $client->updateWorkflow($this->id, 'answer', [196_600], requestId: 'large');
            self::fail('The update has no answer.');
        } catch (UpdateFailed $failure) {
            self::assertSame('UpdateResultTooLarge', $failure->failureType);
            self::assertStringContainsString("The update's result is too large: it has 262152 bytes when encoded, and the limit is 262144. Store", $failure->getMessage());
        }
        self::assertStringContainsString('"UpdateResultTooLarge"', $client->exportPortableWorkflowHistory($this->id, (string) $client->describeWorkflow($this->id)->runId));
    }

    /** @return iterable<string, array{int, string}> */
    public static function many(): iterable
    {
        yield '2,000 local activities' => [2000, 'nothing'];
        yield '400 local activities with 20 heartbeats each' => [400, '20 heartbeats'];
        yield 'one local activity with 5,100 heartbeats' => [1, '5100 heartbeats'];
    }

    /** Together they write more events than the Server takes at once, so the worker records them in between. */
    #[DataProvider('many')]
    public function testManyLocalActivitiesInOneTaskRunOnceEach(int $number, string $what): void
    {
        $this->startWorker(false);
        self::assertSame($number, $this->client()->startWorkflow('many', $this->id, $this->id, [$number, $what])->result(90));
        self::assertSame(array_map(strval(...), range(1, $number)), file($this->log, FILE_IGNORE_NEW_LINES), 'Each ran once, and no task failed.');
    }

    /** @return iterable<string, array{string}> */
    public static function receivers(): iterable
    {
        yield 'a child' => ['child'];
        yield 'the next run' => ['continue as new'];
        yield 'a signal to another workflow' => ['signal'];
    }

    #[DataProvider('receivers')]
    public function testAStoredValueReachesAnotherRun(string $how): void
    {
        $this->useStorage();
        $this->startWorker(false);
        $receiver = $how === 'signal' ? $this->client()->startWorkflow('receiver', $this->id.'-receiver', $this->id) : null;
        $sender = $this->client()->startWorkflow('sender', $this->id, $this->id, [$how]);
        self::assertSame(3_000_000, ($receiver ?? $sender)->result(90));
        self::assertSame(['0', '1'], file($this->log, FILE_IGNORE_NEW_LINES), 'Each local activity ran once, and no task failed.');
    }

    private static function senderWorkflow(WorkflowContext $context, string $how, string $received = ''): int
    {
        if ($received !== '') {
            $context->localActivity('large', [1, 'nothing', 0]);

            return strlen($received);
        }
        $context->localActivity('large', [0, 'nothing', 0]);
        $large = str_repeat('x', 3_000_000);
        if ($how === 'child') {
            return $context->childWorkflow('sender', [$how, $large]);
        }
        if ($how === 'continue as new') {
            $context->continueAsNew([$how, $large]);
        }
        $context->signalExternalWorkflow($context->workflowId.'-receiver', 'value', [$large]);

        return strlen($large);
    }

    private static function receiverWorkflow(WorkflowContext $context): int
    {
        $context->waitCondition(static fn (): bool => $context->signals('value') !== []);
        $context->localActivity('large', [1, 'nothing', 0]);

        return strlen($context->signals('value')[0][0]);
    }

    /** @return iterable<string, array{0: string, 1: bool, 2?: bool}> */
    public static function storedSteps(): iterable
    {
        foreach (['before', 'before, in a group', 'arguments', 'result', 'after', 'answer'] as $place) {
            yield "5 KB, $place" => [$place, false];
        }
        yield '3 MB, after' => ['activity', true];
        yield '3 MB, after, and then a scope' => ['scope', true];
        yield '3 MB, between, after the scope of another step was cancelled' => ['cancelled scope', true];
        yield '3 MB, between, after an open step was cancelled' => ['cancelled step', true];
        yield '3 MB, result, after two values of 1.4 MB' => ['two values', true];
        foreach (['between two local activities' => 'between', 'arguments of the second one' => 'local activity'] as $place => $step) {
            yield "3 MB, {$place}" => [$step, true];
            yield "3 MB, {$place}, and a new worker" => [$step, true, true];
        }
    }

    /** What fits goes inline, so the run ends without the storage. A larger value waits for it. */
    #[DataProvider('storedSteps')]
    public function testALocalActivityRunsOnceWhileTheStorageIsAway(string $step, bool $needsStorage, bool $newWorker = false): void
    {
        $storage = getenv('DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT').'/'.$this->id;
        mkdir($storage);
        $this->client()->createNamespace($this->id);
        $this->client()->setNamespaceExternalStorage($this->id, 'local', thresholdBytes: 1024, config: ['uri' => 'file://'.$storage]);
        $this->namespace = $this->id;
        rmdir($storage);
        touch($storage);
        $this->startWorker(false);
        $handle = $this->client()->startWorkflow($needsStorage ? 'steps' : 'small', $this->id, $this->id, [$step]);
        if ($needsStorage) {
            $this->waitFor('0');
            sleep($newWorker ? 5 : 15);
            if ($newWorker) {
                $this->stopWorker();
                $this->startWorker(false);
                sleep(10);
            }
            self::assertFalse($this->client()->describeWorkflow($this->id)->isTerminal);
            unlink($storage);
            mkdir($storage);
        }
        self::assertStringStartsWith('went on', $handle->result(90));
        $runs = array_count_values(file($this->log, FILE_IGNORE_NEW_LINES) ?: []);
        self::assertSame(1, $runs['0'], 'The local activity ran once.');
        self::assertSame(1, $runs['1'] ?? 1, 'The activity ran once.');
    }

    /** The object is read when the workflow waits for the result, and a local activity has run before that in the same task. */
    public function testALocalActivityRunsOnceWhileAStoredResultIsMissing(): void
    {
        $storage = getenv('DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT').'/'.$this->id;
        mkdir($storage);
        $this->client()->createNamespace($this->id);
        $this->client()->setNamespaceExternalStorage($this->id, 'local', config: ['uri' => 'file://'.$storage]);
        $this->namespace = $this->id;
        $this->startWorker(false);
        $handle = $this->client()->startWorkflow('stored result', $this->id, $this->id);
        $run = (string) $this->client()->describeWorkflow($this->id)->runId;
        $recorded = fn (): bool => in_array('ActivityCompleted',
            array_column($this->client()->workflowHistory($this->id, $run)['events'], 'event_type'), true);
        for ($until = time() + 60; !$recorded() && time() < $until;) {
            usleep(200_000);
        }
        $this->stopWorker(); // It may have the value already.
        rename($storage, $storage.'-gone');
        mkdir($storage);
        $this->startWorker(false);
        for ($until = time() + 60; count(preg_grep('/^failed/', file($this->log) ?: []) ?: []) < 3 && time() < $until;) {
            usleep(200_000);
        }
        $lines = file($this->log, FILE_IGNORE_NEW_LINES) ?: [];
        self::assertGreaterThanOrEqual(3, count(preg_grep('/^failed: The stored payload of ActivityCompleted/', $lines) ?: []));
        self::assertFalse($this->client()->describeWorkflow($this->id)->isTerminal);
        rmdir($storage);
        rename($storage.'-gone', $storage);

        self::assertSame(3_000_000, $handle->result(90));
        self::assertSame(['1', '0'], array_values(preg_grep('/^\d+$/', file($this->log, FILE_IGNORE_NEW_LINES) ?: []) ?: []), 'Each activity ran once.');
    }

    private static function storedResultWorkflow(WorkflowContext $context): int|string
    {
        $started = $context->select(['large' => $context->deferActivity('large', [1, 'late result', 3_000_000]), 'timer' => $context->deferTimer(1)]);
        $context->sleep(10);
        $context->localActivity('large', [0, 'nothing', 0]);
        try {
            return strlen($started->handles['large']->await());
        } catch (\Throwable $caught) {
            return 'The workflow caught: '.$caught->getMessage();
        }
    }

    /** What ran is recorded and the cancellation arrives in the same task, although a timer is still open. */
    public function testARunThatIsCancelledMeanwhileEndsAtOnce(): void
    {
        $this->startWorker(false);
        try {
            $this->client()->startWorkflow('cancelled', $this->id, $this->id)->result(30);
            self::fail('The run is cancelled.');
        } catch (WorkflowCancelled) {
        }
        self::assertSame(['0', '1'], file($this->log, FILE_IGNORE_NEW_LINES), 'Each activity ran once, no task failed, and the last activity never started.');
    }

    /** It is cancelled during its first local activity. The values after that are recorded before the next one. */
    private static function cancelledWorkflow(WorkflowContext $context): void
    {
        $context->select([$context->deferActivity('large', [0, 'nothing', 0]), $context->deferTimer(600)]);
        $context->localActivity('large', [1, 'cancel', 0]);
        $context->sideEffect(static fn (): string => str_repeat('x', 1_400_000));
        $context->sideEffect(static fn (): string => str_repeat('x', 1_400_000));
        $context->localActivity('large', [2, 'nothing', 0]);
    }

    /** A small local activity, with 5 KB in one place. */
    private static function smallWorkflow(WorkflowContext $context, string $place): string
    {
        $text = str_repeat('x', 5_000);
        if ($place === 'before') {
            $context->sideEffect(static fn (): string => $text);
        }
        if ($place === 'before, in a group') {
            $context->all([$context->deferActivity('large', [1, $text, 0]), static fn () => $context->localActivity('large', [0, 'nothing', 0])]);

            return 'went on';
        }
        $context->localActivity('large', match ($place) {
            'arguments' => [0, $text, 0],
            'result' => [0, 'result', 5_000],
            default => [0, 'nothing', 0],
        });
        if ($place === 'after') {
            $context->activity('large', [1, $text, 0]);
        }

        return 'went on'.($place === 'answer' ? $text : '');
    }

    private function stopWorker(): void
    {
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
            $this->worker = null;
        }
    }

    private function waitFor(string $line): void
    {
        for ($until = time() + 60; !in_array($line, file($this->log, FILE_IGNORE_NEW_LINES) ?: [], true) && time() < $until;) {
            usleep(100_000);
        }
    }

    private static function stepWith(WorkflowContext $context, string $step): string
    {
        $context->localActivity('large', [0, 'nothing', 0]);
        $large = str_repeat('x', 3_000_000);
        match ($step) {
            'activity' => $context->activity('large', [1, $large, 0]),
            'local activity' => $context->localActivity('large', [1, $large, 0]),
            'child' => $context->childWorkflow('steps', [$large]),
            'signal' => $context->signalExternalWorkflow('nobody', 'go', [$large]),
            'side effect' => $context->sideEffect(static fn (): string => $large),
            'between' => [$context->sideEffect(static fn (): string => $large), $context->localActivity('large', [1, 'nothing', 0])],
            'many steps' => [array_map(static fn (int $number): mixed => $context->sideEffect(static fn (): int => $number), range(1, 5100)), $context->localActivity('large', [1, 'nothing', 0])],
            'scope' => [$context->sideEffect(static fn (): string => $large), $context->cancellationScope(static fn () => $context->activity('large', [1, 'nothing', 0]))],
            'cancelled scope' => [$context->cancellationScope(static fn (CancellationScope $scope) => $scope->cancel()),
                $context->sideEffect(static fn (): string => $large), $context->localActivity('large', [1, 'nothing', 0])],
            'cancelled step' => [$context->select(['open' => $context->deferActivity('large', [3, 'nothing', 0], ['queue' => 'nobody']), 'timer' => $context->deferTimer(1)])->handles['open']->cancel(),
                $context->sideEffect(static fn (): string => $large), $context->localActivity('large', [1, 'nothing', 0])],
            // Both fit inline, but not together. The result of the last one needs the storage, so that one runs again.
            'two values' => [$context->localActivity('large', [1, 'result', 1_050_000, str_repeat('x', 1_050_000)]), $context->localActivity('large', [2, 'result', 3_000_000])],
            'service' => $context->serviceOperation('nowhere', 'nothing', 'none', $large),
            'stream' => $context->appendWorkflowStream('stream', [new WorkflowStreamAppendItem($large)]),
            'continue as new' => $context->continueAsNew([$large]),
            'wait' => $context->waitCondition(static fn (): bool => $context->signals('go') !== []),
            'result' => null,
        };

        if ($step === 'wait') {
            $context->localActivity('large', [1, 'nothing', 0]);
        }

        return $step === 'result' ? $large : 'went on';
    }

    /** @return list<string> */
    private static function workflow(WorkflowContext $context, string $case): array
    {
        $seen = [];
        foreach (self::CASES[$case] as [$place, $what, $bytes]) {
            if ($place === '20 local' || $place === '25 local') {
                foreach (range(0, (int) $place - 1) as $number) {
                    $seen[] = md5($context->localActivity('large', [$number, $what, $bytes, $what === 'arguments' ? str_repeat('x', $bytes) : '']));
                }
                continue;
            }
            if ($place === 'two in a group') {
                array_push($seen, ...array_map(md5(...), $context->all(array_map(static fn (int $number): \Closure =>
                    static fn () => $context->localActivity('large', [$number, $what, $bytes, str_repeat('x', $bytes)]), [0, 1]))));
                continue;
            }
            $arguments = [count($seen), $what, $bytes];
            try {
                $seen[] = md5(match ($place) {
                    'ordinary' => $context->activity('large', $arguments),
                    'local' => $context->localActivity('large', $arguments),
                    default => $context->all([static fn () => $context->localActivity('large', $arguments)])[0],
                });
            } catch (ActivityFailed $failure) {
                $seen[] = (string) $failure->failureType;
            }
        }

        return $seen;
    }

    private function useStorage(): void
    {
        $this->client()->createNamespace($this->id);
        $this->client()->setNamespaceExternalStorage($this->id, 'local', config: ['uri' => 'file://'.getenv('DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT')]);
        $this->namespace = $this->id;
    }

    private function client(): Client
    {
        return new Client((string) getenv('DURABLE_WORKFLOW_RUNTIME_URL'), namespace: $this->namespace, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client',
            workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker');
    }

    private function startWorker(bool $processes): void
    {
        $file = $this->log;
        $worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $worker);
        if ($worker !== 0) {
            $this->worker = $worker;

            return;
        }
        try {
            $worker = new Worker($this->client(), $this->id, activityProcesses: $processes, diagnosticListener: static function (string $event, array $details) use ($file): void {
                if ($event === 'worker.handler_failed' && (($details['exception'] ?? null) instanceof WorkflowClaimAborted || ($details['exception'] ?? null) instanceof HistoryPayloadMissing)) {
                    file_put_contents($file, 'failed: '.$details['exception']->getMessage().' '.$details['exception']->getPrevious()?->getMessage()."\n", FILE_APPEND);
                }
            });
            $replays = [];
            $worker->registerWorkflow('caller', static function (WorkflowContext $context, string $case) use (&$replays, $file): array {
                file_put_contents($file.'.replays', count(array_filter($replays, static fn (\WeakReference $replay): bool => $replay->get() !== null))."\n", FILE_APPEND);
                $replays[] = \WeakReference::create($context);

                return self::workflow($context, $case);
            });
            $worker->registerWorkflow('steps', self::stepWith(...));
            $worker->registerWorkflow('cancelled', self::cancelledWorkflow(...));
            $worker->registerWorkflow('stored result', self::storedResultWorkflow(...));
            $worker->registerWorkflow('small', self::smallWorkflow(...));
            $worker->registerWorkflow('many', static fn (WorkflowContext $context, int $number, string $what): int =>
                count(array_map(static fn (int $each): mixed => $context->localActivity('large', [$each, $what, 0]), range(1, $number))));
            $worker->registerWorkflow('sender', self::senderWorkflow(...));
            $worker->registerWorkflow('receiver', self::receiverWorkflow(...));
            $worker->declareSignal('receiver', 'value');
            $worker->declareSignal('steps', 'go');
            $worker->registerUpdate('steps', 'answer', static fn (QueryContext $context, int $bytes): string => str_repeat('x', $bytes));
            $worker->registerQuery('steps', 'answer', static fn (QueryContext $context, int $bytes): string => str_repeat('x', $bytes));
            $worker->registerActivity('large', function (ActivityContext $context, int $number, string $what, int $bytes, string $text = '') use ($file): string {
                file_put_contents($file, $number."\n", FILE_APPEND);
                if ($what === 'cancel') {
                    $this->client()->workflowHandle($context->workflowId)->cancel('enough');
                }
                if ($what === 'failure') {
                    throw new \RuntimeException('no');
                }
                if ($what === 'late result') {
                    sleep(3);
                }
                for ($sent = 0; str_ends_with($what, ' heartbeats') && $sent < (int) $what; ++$sent) {
                    $context->heartbeat($sent === 0 ? [] : [$sent, $what]);
                }
                for ($sent = 0; $what === 'heartbeats' && $sent < ($bytes > 1_000_000 ? 10 : 3); ++$sent) {
                    $context->heartbeat(['step' => str_repeat('x', $bytes)]);
                }

                return str_ends_with($what, 'result') ? str_repeat('x', $bytes) : 'sent';
            });
            $worker->run();
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }
}
