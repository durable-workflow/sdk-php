<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Tests\Support\ApplicationFailureFixture;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\CooperativeActivityExecutor;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

/** Use the same isolated runtime and opt-in as ActivityFailureTest. */
final class NestedActivityFailureTest extends TestCase
{
    /** @param array<string, mixed> $expected */
    #[DataProvider('cases')]
    public function testNativeRecordsTheSharedApplicationFailure(
        Throwable $error,
        array $expected,
        bool $local,
        bool $cooperative,
    ): void {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (getenv('DURABLE_WORKFLOW_ACTIVITY_FAILURE_QUALIFICATION') !== '1' || !is_string($url)
            || !CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Set the activity failure qualification flag and an isolated Native runtime URL.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $workerClient = new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker');
        $queue = 'nested-failure-'.bin2hex(random_bytes(8));
        $worker = new Worker($workerClient, $queue, enableCooperativeCancellation: $cooperative);
        $worker->registerWorkflow('ledger.run', static function (WorkflowContext $context, bool $local): array {
            $options = ['retry_policy' => ['max_attempts' => 3, 'backoff_seconds' => [0]]];
            try {
                if ($local) {
                    $context->localActivity('ledger.close', options: $options);
                } else {
                    $context->activity('ledger.close', options: $options);
                }
            } catch (ActivityFailed $failure) {
                return [
                    'type' => $failure->failureType,
                    'message' => $failure->getMessage(),
                    'non_retryable' => $failure->nonRetryable,
                ];
            }

            throw new RuntimeException('The failure fixture returned successfully.');
        })->registerActivity('ledger.close', static function (ActivityContext $context) use ($error): never {
            throw $error;
        });

        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid);
        if ($pid === 0) {
            $worker->run(0);
            exit(0);
        }

        try {
            $handle = $client->startWorkflow('ledger.run', $queue, $queue, [$local]);
            self::assertSame([
                'type' => $expected['exception_type'],
                'message' => $expected['message'],
                'non_retryable' => $expected['non_retryable'],
            ], $handle->result(20, 0.1));
            $history = $client->workflowHistory($queue, $handle->selectedRunId, 100);
            $failures = array_values(array_filter($history['events'] ?? $history['history_events'] ?? [],
                static fn (array $event): bool => ($event['event_type'] ?? null) === 'ActivityFailed'));
            self::assertCount(1, $failures);
            self::assertSame($expected['non_retryable'] ? 1 : 3, $failures[0]['payload']['attempt_number']);

            $capability = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']
                ['local_activities']['command']['failure_details'] ?? [];
            $details = $local && ($capability['version'] ?? null) !== 1 ? null : $expected['details'];
            self::assertEquals($details, $failures[0]['payload']['exception']['details'] ?? null);
        } finally {
            posix_kill($pid, SIGTERM);
            $until = hrtime(true) + 5_000_000_000;
            do {
                if (pcntl_waitpid($pid, $status, WNOHANG) !== 0) {
                    break;
                }
                usleep(20000);
            } while (hrtime(true) < $until);
            if (pcntl_waitpid($pid, $status, WNOHANG) === 0) {
                posix_kill($pid, SIGKILL);
                pcntl_waitpid($pid, $status);
            }
        }
    }

    /** @return iterable<string, array{Throwable, array<string, mixed>, bool, bool}> */
    public static function cases(): iterable
    {
        foreach (['remote' => false, 'local' => true] as $boundary => $local) {
            foreach (['direct' => false, 'supervised' => true] as $mode => $cooperative) {
                foreach (ApplicationFailureFixture::cases() as $name => [$error, $expected]) {
                    yield "{$boundary} {$mode} {$name}" => [$error, $expected, $local, $cooperative];
                }
            }
        }
    }
}
