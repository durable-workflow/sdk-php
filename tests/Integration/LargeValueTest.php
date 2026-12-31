<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Values that are too large for the Server, alone or together. An activity's code runs once, and the run ends (durable-workflow/.github#1060). */
final class LargeValueTest extends TestCase
{
    /** @var array<string, list<array{string, string, int}>> where the activity runs, what is large, and how large */
    private const CASES = [
        'a result' => [['ordinary', 'result', 3_000_000]],
        'a local result' => [['local', 'result', 3_000_000]],
        'a local result just under the limit' => [['local', 'result', 1_572_700]],
        'local heartbeats that only fit alone' => [['local', 'heartbeats', 1_900_000]],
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
        if ($this->worker !== null) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
        if ($this->log !== '') {
            unlink($this->log);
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
            $this->client()->createNamespace($this->namespace = $this->id);
            $this->client()->setNamespaceExternalStorage($this->namespace, 'local', config: ['uri' => 'file://'.getenv('DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT')]);
        }
        $this->startWorker($processes);
        $client = $this->client();
        $answer = $client->startWorkflow('caller', $this->id, $this->id, [$case])->result(90);
        self::assertSame($expected, $answer);
        self::assertSame(range(0, count($expected) - 1), array_map(intval(...), file($this->log) ?: []), 'Each ran once.');

        if ($case === 'results, with storage') {
            return; // A replay without a Server can't fetch what is in the storage.
        }
        $export = $client->exportPortableWorkflowHistory($this->id, (string) $client->describeWorkflow($this->id)->runId);
        $command = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(self::workflow(...), $export, $this->id)->commands[0];
        self::assertSame($expected, (new AvroPayloadCodec())->decodeEnvelope($command['result']), 'A replay gets the same results.');
    }

    /** @return list<string> */
    private static function workflow(WorkflowContext $context, string $case): array
    {
        $seen = [];
        foreach (self::CASES[$case] as [$place, $what, $bytes]) {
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
            $worker = new Worker($this->client(), $this->id, activityProcesses: $processes);
            $worker->registerWorkflow('caller', self::workflow(...));
            $worker->registerActivity('large', static function (ActivityContext $context, int $number, string $what, int $bytes) use ($file): string {
                file_put_contents($file, $number."\n", FILE_APPEND);
                if ($what === 'failure') {
                    throw new \RuntimeException('no');
                }
                for ($sent = 0; $what === 'heartbeats' && $sent < ($bytes > 1_000_000 ? 10 : 3); ++$sent) {
                    $context->heartbeat(['step' => str_repeat('x', $bytes)]);
                }

                return $what === 'result' ? str_repeat('x', $bytes) : 'sent';
            });
            $worker->run();
        } finally {
            posix_kill((int) getmypid(), SIGKILL);
        }
    }
}
