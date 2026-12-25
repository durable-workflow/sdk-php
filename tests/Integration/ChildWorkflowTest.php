<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ChildWorkflowFailed;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** Several child workflows in one all(), and a child that the parent starts first and awaits later. */
final class ChildWorkflowTest extends TestCase
{
    private Client $client;
    private string $id;
    private int $worker = 0;

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (!is_string($url) || !function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('Requires DURABLE_WORKFLOW_RUNTIME_URL, pcntl and posix.');
        }
        $this->client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: 'test-client');
        $this->id = 'children-'.bin2hex(random_bytes(6));
        $this->worker = pcntl_fork();
        self::assertGreaterThanOrEqual(0, $this->worker);
        if ($this->worker === 0) {
            $worker = new Worker(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: 'test-worker'), $this->id);
            $worker->registerWorkflow('children.child', self::child(...));
            $worker->registerWorkflow('children.group', self::group(...));
            $worker->registerWorkflow('children.handle', self::handle(...));
            $worker->run(1);
            exit(0);
        }
    }

    protected function tearDown(): void
    {
        if ($this->worker > 0) {
            posix_kill($this->worker, SIGKILL);
            pcntl_waitpid($this->worker, $status);
        }
    }

    public function testTheResultsComeInTheOrderOfTheList(): void
    {
        $run = $this->client->startWorkflow('children.group', $this->id, $this->id, [['a' => 3, 'b' => 1, 'c' => 2], null]);

        self::assertSame(['a', 'b', 'c'], $run->result(30, 0.2));
    }

    /** @return iterable<string, array{?string, array<string, string>, mixed, string}> */
    public static function policies(): iterable
    {
        $failure = 'child b failed';
        yield 'by default, the others go on' => [null, [], $failure, 'completed'];
        yield 'settle waits for the others' => ['settle', [], ['a', $failure, 'c'], 'completed'];
        // A child workflow has the cancellation policy "abandon" unless the parent sets another one.
        yield 'cancel_remaining alone lets the others go on' => ['cancel_remaining', [], $failure, 'completed'];
        yield 'cancel_remaining with try_cancel cancels the others' => ['cancel_remaining', ['cancellation_policy' => 'try_cancel'], $failure, 'cancelled'];
    }

    /** @param array<string, string> $options */
    #[DataProvider('policies')]
    public function testOneChildFailsWhileTheOthersRun(?string $policy, array $options, mixed $result, string $others): void
    {
        $run = $this->client->startWorkflow('children.group', $this->id, $this->id, [['a' => 6, 'b' => 0, 'c' => 6], $policy, $options]);

        self::assertSame($result, $run->result(30, 0.2));
        $statuses = [];
        foreach ($this->children((string) $run->selectedRunId) as $child) {
            $deadline = microtime(true) + 20;
            while (($status = $this->client->describeWorkflow($child)->status) !== $others && $status !== 'failed' && microtime(true) < $deadline) {
                usleep(200_000);
            }
            $statuses[] = $status;
        }
        self::assertSame([$others, 'failed', $others], $statuses);
    }

    public function testAStartedChildIsKnownBeforeItEnds(): void
    {
        $run = $this->client->startWorkflow('children.handle', $this->id, $this->id);
        [$child, $childRun, $result] = $run->result(30, 0.2);

        self::assertSame('a', $result);
        self::assertSame([$child], $this->children((string) $run->selectedRunId));
        self::assertSame($childRun, $this->client->describeWorkflow($child)->runId);
        $events = array_column($this->client->workflowHistory($this->id, (string) $run->selectedRunId, 200)['events'], 'event_type');
        self::assertLessThan(array_search('ChildRunCompleted', $events, true), array_search('TimerFired', $events, true));
    }

    /** @return list<string> */
    private function children(string $run): array
    {
        $scheduled = array_filter($this->client->workflowHistory($this->id, $run, 200)['events'],
            static fn (array $event): bool => $event['event_type'] === 'ChildWorkflowScheduled');

        return array_values(array_map(static fn (array $event): string => $event['payload']['child_workflow_instance_id'], $scheduled));
    }

    private static function child(WorkflowContext $context, string $name, int $seconds): string
    {
        if ($seconds === 0) {
            throw new \DomainException("child {$name} failed");
        }
        $context->sleep($seconds);

        return $name;
    }

    /**
     * @param array<string, int> $children
     * @param array<string, string> $options
     */
    private static function group(WorkflowContext $context, array $children, ?string $policy, array $options = []): mixed
    {
        $members = [];
        foreach ($children as $name => $seconds) {
            $members[] = static fn (): mixed => $context->childWorkflow('children.child', [$name, $seconds], $options);
        }
        try {
            $results = $context->all($members, $policy);
        } catch (ChildWorkflowFailed $failure) {
            return $failure->getMessage();
        }

        return $policy === null ? $results : array_map(static fn (Worker\ParallelOutcome $outcome): mixed => $outcome->failure?->getMessage() ?? $outcome->value, $results);
    }

    /** @return array{string, string, mixed} */
    private static function handle(WorkflowContext $context): array
    {
        $child = $context->startChildWorkflow('children.child', ['a', 4]);
        $identity = $child->identity();
        $context->sleep(1);

        return [$identity->workflowId, $identity->initialRunId, $child->await()];
    }
}
