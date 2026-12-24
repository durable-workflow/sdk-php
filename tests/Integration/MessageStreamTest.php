<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/** Use the same isolated runtime as ActivityFailureTest. */
final class MessageStreamTest extends TestCase
{
    /**
     * The Server keeps each message ID once per stream, with one position, also when a run continues as new. The SDK
     * relies on that: it tells messages apart by their position.
     */
    public function testARepeatedMessageIsReadOnceAcrossContinuedRuns(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || $url === '' || !function_exists('pcntl_fork')) {
            self::markTestSkipped('Set an isolated runtime URL.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $id = 'message-stream-'.bin2hex(random_bytes(8));
        $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $id);
        // Each run reads one message and leaves the others to the next run.
        $worker->registerWorkflow('orders.collect', static function (WorkflowContext $context, array $read): array {
            $message = $context->messageStream('orders')->receiveOne();
            $read[] = [$message->messageId, $message->position];
            if (count($read) < 3) {
                $context->continueAsNew([$read]);
            }

            return $read;
        });
        $send = static function (string $message) use ($client, $id): array {
            $answer = $client->appendMessageStream($id, 'orders', $message, [$message]);

            return [$answer['position'], $answer['duplicate']];
        };

        $handle = $client->startWorkflow('orders.collect', $id, $id, [[]]);
        self::assertSame([[1, false], [1, true], [2, false], [2, true]], array_map($send, ['one', 'one', 'two', 'two']));
        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            $worker->run(0);
            exit(0);
        }
        try {
            $until = hrtime(true) + 20_000_000_000;
            do {
                usleep(100000);
                $events = $client->workflowHistory($id, $client->describeWorkflow($id)->runId, 100)['events'] ?? [];
                $keys = array_column(array_column($events, 'payload'), 'condition_key');
            } while (!in_array('message-stream:orders:2', $keys, true) && hrtime(true) < $until);
            self::assertContains('message-stream:orders:2', $keys, 'The third run waits for the third message.');

            self::assertSame([[1, true], [2, true], [3, false]], array_map($send, ['one', 'two', 'three']));
            self::assertSame([['one', 1], ['two', 2], ['three', 3]], $handle->result(20, 0.1));
        } finally {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
    }
}
