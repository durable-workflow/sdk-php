<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Exception\WorkflowStillRunning;
use DurableWorkflow\Exception\WorkflowTimedOut;
use DurableWorkflow\Model\WaitReason;
use DurableWorkflow\Tests\Support\FakeTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;

/** The rule and its texts are the same in every SDK: durable-workflow/.github#921. */
final class WaitReasonTest extends TestCase
{
    private const RUN = ['workflow_id' => 'order-42', 'run_id' => 'run-1', 'workflow_type' => 'greter', 'task_queue' => 'hello',
        'status' => 'pending', 'wait_kind' => 'workflow-task', 'wait_reason' => 'Workflow task ready'];
    private const ACTIVITY_RUN = ['workflow_type' => 'greeter', 'status' => 'waiting', 'wait_kind' => 'activity', 'wait_reason' => 'Waiting for activity gret'] + self::RUN;

    /**
     * @param array<string, mixed> $run
     * @param array<string, mixed> $queue
     */
    #[DataProvider('reasons')]
    public function testItSaysWhatIsMissing(array $run, array $queue, ?string $text): void
    {
        self::assertSame($text, WaitReason::describe($run, $queue));
    }

    /** @return iterable<string, array{array<string, mixed>, array<string, mixed>, string|null}> */
    public static function reasons(): iterable
    {
        $active = ['status' => 'active', 'supported_workflow_types' => ['greeter'], 'supported_activity_types' => []];
        yield 'workflow type' => [self::RUN, self::queue('workflow', 'greter', 'unsupported_type', [$active, ['status' => 'stale', 'supported_workflow_types' => ['old']]]),
            'no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "greeter"'];
        yield 'activity type' => [self::ACTIVITY_RUN, self::queue('activity', 'gret', 'unsupported_type', [$active]),
            'no worker on the task queue "hello" runs the activity type "gret" yet; its workers run no activities'];
        yield 'queue' => [self::RUN, self::queue('workflow', 'greter', 'no_active_pollers', []), 'no worker polls the task queue "hello" yet'];
        yield 'many types' => [self::RUN, self::queue('workflow', 'greter', 'unsupported_type', [
            ['status' => 'active', 'supported_workflow_types' => ['m', 'c', 'b', 'a', 'd', 'e', 'f', 'g']],
            ['status' => 'active', 'supported_workflow_types' => ['a', 'h', 'i', 'j', 'k', 'l']],
        ]), 'no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" and 3 more'];
        yield 'another run is stuck' => [['workflow_type' => 'greeter'] + self::RUN, self::queue('workflow', 'greter', 'unsupported_type', [$active]), null];
        yield 'part of a name' => [['wait_reason' => 'Waiting for activity greta'] + self::ACTIVITY_RUN, self::queue('activity', 'gret', 'unsupported_type', [$active]), null];
        yield 'nothing is missing' => [self::RUN, self::queue('workflow', 'greter', '', [$active]), null];
        yield 'no reason in the run' => [['status' => 'pending'], [], null];
        yield 'unexpected answer' => [self::RUN, ['stats' => ['type_coverage' => ['by_type' => ['x', ['task_kind' => 'workflow']]]]], null];
    }

    public function testTheTimeoutErrorCarriesTheReasonAndIsNotLogged(): void
    {
        [$client, $log, $questions] = $this->client(static fn (): array => self::queue('workflow', 'greter', 'no_active_pollers', []));
        try {
            $client->workflowResult('order-42', timeoutSeconds: 0.2);
            self::fail('The run is open.');
        } catch (WorkflowTimedOut $exception) {
            self::assertInstanceOf(WorkflowStillRunning::class, $exception);
            self::assertSame('Workflow order-42 was not terminal after 0.2 seconds: no worker polls the task queue "hello" yet', $exception->getMessage());
        }
        self::assertSame([], $log->getArrayCopy());
        self::assertCount(1, $questions);
    }

    public function testAnUnansweredQuestionChangesNothing(): void
    {
        [$client, $log] = $this->client(static fn () => throw new TransportException('Forbidden.', 403, ['reason' => 'forbidden']));
        try {
            $client->workflowResult('order-42', timeoutSeconds: 0.2);
            self::fail('The run is open.');
        } catch (WorkflowStillRunning $exception) {
            self::assertSame('Workflow order-42 was not terminal after 0.2 seconds.', $exception->getMessage());
        }
        self::assertSame([], $log->getArrayCopy());
    }

    public function testAWorkerThatStartsLateGivesOneWarningAndThenTheResult(): void
    {
        $started = microtime(true);
        [$client, $log, $questions] = $this->client(
            static fn (): array => self::queue('workflow', 'greter', 'no_active_pollers', []),
            static fn (): bool => microtime(true) - $started > 5.6,
        );

        $client->workflowResult('order-42', timeoutSeconds: 20);

        self::assertSame(['warning workflow "order-42" waits: no worker polls the task queue "hello" yet'], $log->getArrayCopy());
        self::assertCount(1, $questions);
    }

    public function testAShortRunIsNoticedSoon(): void
    {
        $started = microtime(true);
        [$client] = $this->client(static fn (): array => [], static fn (): bool => microtime(true) - $started > 0.1);

        $client->workflowResult('order-42');

        self::assertLessThan(0.45, microtime(true) - $started);
    }

    /**
     * @param \Closure(): array<string, mixed> $queue
     * @param (\Closure(): bool)|null $completed
     * @return array{Client, \ArrayObject<int, string>, \ArrayObject<int, string>}
     */
    private function client(\Closure $queue, ?\Closure $completed = null): array
    {
        $log = new \ArrayObject();
        $questions = new \ArrayObject();
        $transport = new FakeTransport(handler: static function (string $method, string $uri) use ($queue, $completed, $questions): array {
            if (str_ends_with($uri, '/task-queues/hello')) {
                $questions[] = $uri;

                return $queue();
            }

            return str_contains($uri, '/history') ? ['events' => []]
                : ($completed !== null && $completed() ? ['status' => 'completed', 'output' => null] : []) + self::RUN;
        });
        $logger = new class ($log) extends AbstractLogger {
            /** @param \ArrayObject<int, string> $lines */
            public function __construct(private readonly \ArrayObject $lines)
            {
            }

            public function log($level, $message, array $context = []): void
            {
                $this->lines[] = "{$level} {$message}";
            }
        };

        return [new Client('https://server.example', transport: $transport, logger: $logger), $log, $questions];
    }

    /**
     * @param list<array<string, mixed>> $pollers
     * @return array<string, mixed>
     */
    private static function queue(string $kind, string $type, string $reason, array $pollers): array
    {
        return ['name' => 'hello', 'pollers' => $pollers, 'stats' => ['type_coverage' => ['by_type' => [
            ['task_queue' => 'hello', 'task_kind' => $kind, 'type' => $type, 'reason' => $reason],
        ]]]];
    }
}
