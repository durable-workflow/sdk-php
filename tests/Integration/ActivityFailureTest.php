<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use Closure;
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroMapValue;
use DurableWorkflow\Exception\ActivityFailed;
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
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
        [$result, $terminal] = $this->runActivity($local, [$explicit], $filters,
            static function (ActivityContext $context, bool $explicit): never {
                $message = 'The ledger period is closed.';
                $details = ['period' => '2026-10'];
                throw $explicit
                    ? ActivityFailure::nonRetryable(self::TYPE, $message, $details)
                    : new ActivityFailure(self::TYPE, $message, $details);
            });
        self::assertSame(self::TYPE, $result['type']);
        self::assertSame($attempts === 1, $result['non_retryable']);
        self::assertSame($attempts, $terminal['attempt_number']);
        if (!$local) {
            self::assertSame(['period' => '2026-10'],
                (new \DurableWorkflow\Codec\AvroPayloadCodec())->decodeEnvelope($terminal['exception']['details']));
        }
    }

    /** The Server refuses a report without a message. Then the activity would start again without an end. */
    #[TestWith([false, ''])]
    #[TestWith([false, "  \n"])]
    #[TestWith([true, ''])]
    public function testANonRetryableErrorWithoutAMessageEndsTheActivityAtOnce(bool $local, string $message): void
    {
        [$result, $terminal] = $this->runActivity($local, [], [], static function (ActivityContext $context) use ($message): never {
            throw ActivityFailure::nonRetryable(self::TYPE, $message);
        });

        self::assertSame(['type' => self::TYPE, 'non_retryable' => true, 'message' => self::TYPE.' was thrown without a message.'], $result);
        self::assertSame(1, $terminal['attempt_number']);
    }

    /** @param list<mixed> $arguments */
    #[DataProvider('bindingCases')]
    public function testOnlyPreInvocationArgumentMismatchesStopRetries(
        bool $local,
        array $arguments,
        ?string $type,
        ?string $message,
        int $attempts,
    ): void {
        [$result, $terminal] = $this->runActivity($local, $arguments, [], static function (ActivityContext $context, array $items): int {
            if (($items[42] ?? null) === 'body-error') {
                throw new \TypeError('Application body failed.');
            }

            return count($items);
        });
        self::assertSame($attempts, $terminal['attempt_number']);
        if ($type === null) {
            self::assertSame(['result' => 0], $result);

            return;
        }
        self::assertSame([
            'type' => $type, 'non_retryable' => $attempts === 1, 'message' => $message,
        ], $result);
    }

    /**
     * @param list<mixed> $arguments
     * @param list<string> $filters
     * @return array{array<string, mixed>, array<string, mixed>}
     */
    private function runActivity(bool $local, array $arguments, array $filters, Closure $activity): array
    {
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
                array $arguments,
                array $filters,
            ): array {
                $options = ['retry_policy' => [
                    'max_attempts' => 3, 'backoff_seconds' => [0], 'non_retryable_error_types' => $filters,
                ]];
                try {
                    $result = $local
                        ? $context->localActivity('ledger.close', $arguments, $options)
                        : $context->activity('ledger.close', $arguments, $options);

                    return ['result' => $result];
                } catch (ActivityFailed $error) {
                    return ['type' => $error->failureType, 'non_retryable' => $error->nonRetryable,
                        'message' => $error->getMessage()];
                }
            })
            ->registerActivity('ledger.close', $activity);

        $pid = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $pid, 'Unable to fork the disposable worker.');
        if ($pid === 0) {
            $worker->run(0);
            exit(0);
        }

        try {
            $handle = $client->startWorkflow('ledger.run', $queue, $queue, [$local, $arguments, $filters]);
            $result = $handle->result(20, 0.1);
            self::assertIsArray($result);
            $history = $client->workflowHistory($queue, $handle->selectedRunId, 100);
            $terminal = array_values(array_filter($history['events'] ?? $history['history_events'] ?? [],
                static fn (array $event): bool => in_array($event['event_type'] ?? null, ['ActivityFailed', 'ActivityCompleted'], true)));
            self::assertCount(1, $terminal);

            return [$result, $terminal[0]['payload']];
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

    /** @return iterable<string, array{bool, list<mixed>, ?string, ?string, int}> */
    public static function bindingCases(): iterable
    {
        foreach (['remote' => false, 'local' => true] as $name => $local) {
            yield "{$name}, missing" => [$local, [], 'ActivityArgumentsMismatch',
                'Activity ledger.close argument $items expects array, received missing.', 1];
            yield "{$name}, wrong type" => [$local, ['text'], 'ActivityArgumentsMismatch',
                'Activity ledger.close argument $items expects array, received string.', 1];
            yield "{$name}, empty map" => [$local, [AvroMapValue::fromPairs([])], null, null, 1];
            yield "{$name}, error in body" => [$local, [AvroMapValue::fromPairs([['42', 'body-error']])],
                \TypeError::class, 'Application body failed.', 3];
        }
    }
}
