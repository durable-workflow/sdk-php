<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Typed activity failures against an isolated Native Server.
 * Set DURABLE_WORKFLOW_ACTIVITY_FAILURE_QUALIFICATION=1 and
 * DURABLE_WORKFLOW_RUNTIME_URL to run. The fixture defaults to separate
 * test-client and test-worker credentials.
 */
final class ActivityFailureTest extends TestCase
{
    private const TYPE = 'ledger.period_closed';

    /** @param list<string> $filters */
    #[DataProvider('retryCases')]
    public function testTypedFailureIsVisibleToTheWorkflowAndGovernsRetries(
        bool $local,
        bool $explicit,
        array $filters,
        int $attempts,
    ): void {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (getenv('DURABLE_WORKFLOW_ACTIVITY_FAILURE_QUALIFICATION') !== '1'
            || !is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Set DURABLE_WORKFLOW_ACTIVITY_FAILURE_QUALIFICATION=1 and DURABLE_WORKFLOW_RUNTIME_URL with pcntl and posix.');
        }
        $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $queue = 'typed-failure-'.bin2hex(random_bytes(8));
        $worker = Worker::create(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $queue)
            ->registerWorkflow('ledger.run', static function (
                WorkflowContext $context,
                bool $local,
                bool $explicit,
                array $filters,
            ): array {
                $options = ['retry_policy' => [
                    'max_attempts' => 3, 'backoff_seconds' => [0], 'non_retryable_error_types' => $filters,
                ]];
                try {
                    if ($local) {
                        $context->localActivity('ledger.close', [$explicit], $options);
                    } else {
                        $context->activity('ledger.close', [$explicit], $options);
                    }
                } catch (ActivityFailed $error) {
                    return ['type' => $error->failureType, 'non_retryable' => $error->nonRetryable];
                }

                throw new \LogicException('The ledger activity unexpectedly completed.');
            })
            ->registerActivity('ledger.close', static function (ActivityContext $context, bool $explicit): never {
                $message = 'The ledger period is closed.';
                $details = ['period' => '2026-10'];
                throw $explicit
                    ? ActivityFailure::nonRetryable(self::TYPE, $message, $details)
                    : new ActivityFailure(self::TYPE, $message, $details);
            });

        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid, 'Unable to fork the disposable worker.');
        if ($pid === 0) {
            $worker->run(0);
            exit(0);
        }

        try {
            $handle = $client->startWorkflow('ledger.run', $queue, $queue, [$local, $explicit, $filters]);
            self::assertSame(['type' => self::TYPE, 'non_retryable' => $attempts === 1], $handle->result(20, 0.1));
            $history = $client->workflowHistory($queue, $handle->selectedRunId, 100);
            $failures = array_values(array_filter($history['events'] ?? $history['history_events'] ?? [],
                static fn (array $event): bool => ($event['event_type'] ?? null) === 'ActivityFailed'));
            self::assertCount(1, $failures);
            $failure = $failures[0]['payload'];
            self::assertSame($attempts, $failure['attempt_number']);
            if (!$local) {
                self::assertSame(['period' => '2026-10'], $client->payloadCodec()->decodeEnvelope($failure['exception']['details']));
            }
        } finally {
            posix_kill($pid, SIGTERM);
            $deadline = hrtime(true) + 5_000_000_000;
            do {
                if (pcntl_waitpid($pid, $status, WNOHANG) !== 0) {
                    break;
                }
                usleep(20_000);
            } while (hrtime(true) < $deadline);
            if (pcntl_waitpid($pid, $status, WNOHANG) === 0) {
                posix_kill($pid, SIGKILL);
                pcntl_waitpid($pid, $status);
            }
        }
    }

    /** @return iterable<string, array{bool, bool, list<string>, int}> */
    public static function retryCases(): iterable
    {
        foreach (['remote' => false, 'local' => true] as $name => $local) {
            yield "{$name}, explicit" => [$local, true, [], 1];
            yield "{$name}, exact match" => [$local, false, [self::TYPE], 1];
            yield "{$name}, unlisted" => [$local, false, ['period_closed'], 3];
        }
    }
}
