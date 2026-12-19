<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Tests\Support\NativeSelectionPairScenario as Scenario;
use DurableWorkflow\Tests\Support\ObservedTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\TestCase;

/**
 * The selection pairs of Native 3.67.0 against a real Server (sdk-php#741,
 * durable-workflow/server#1808).
 *
 * DURABLE_WORKFLOW_SELECTION_PAIRS_URL names a Server whose `selection_member_pairs`
 * lists child/timer, group/timer and timer/condition (Native 3.67.0 or later).
 * DURABLE_WORKFLOW_ORDERED_SELECTION_PAIRS_URL names such a Server that authors
 * receipt-ordered condition waits (`DW_ORDERED_CONDITION_WAIT_AUTHORING=1`).
 * DURABLE_WORKFLOW_PRE_SELECTION_PAIRS_URL names one without the list (for example
 * Native 3.65.0). DURABLE_WORKFLOW_SELECTION_PAIR_EXPORTS names a directory that
 * receives each run's history export, from which the replay fixtures are cut.
 */
final class NativeSelectionPairTest extends TestCase
{
    /** @var list<int> */
    private array $workers = [];

    private string $url = '';

    protected function tearDown(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
        $this->workers = [];
    }

    public function testAChildBeatsATimerAndTheLosingTimerIsCancelled(): void
    {
        [$client, $queue, $run] = $this->start('child-beats-timer');

        self::assertSame(['winner child "child after 0s"', 'cancelled timer'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        self::assertSame(['child', 0], [$this->only($events, 'SelectionResolved')['operation_kind'],
            $this->only($events, 'SelectionResolved')['member_index']]);
        $cancelled = $this->only($events, 'SelectionOperationCancelled');
        self::assertSame(['timer', 2], [$cancelled['operation_kind'], $cancelled['member_base_sequence']]);
        $this->only($events, 'TimerCancelled');
        $this->assertOrder($events, ['ChildRunCompleted', 'SelectionResolved', 'SelectionOperationCancelled', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'child-beats-timer');
    }

    public function testATimerBeatsAChildThatKeepsRunning(): void
    {
        [$client, $queue, $run] = $this->start('timer-beats-child');

        self::assertSame(['winner timer null', 'child "child after 3s"'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        self::assertSame('timer', $this->only($events, 'SelectionResolved')['operation_kind']);
        self::assertNotContains('SelectionOperationCancelled', array_column($events, 'event_type'));
        $this->assertOrder($events, ['TimerFired', 'SelectionResolved', 'ChildRunCompleted', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'timer-beats-child');
    }

    public function testAGroupOfChildrenBeatsATimerCancelledAtItsThirdPosition(): void
    {
        [$client, $queue, $run] = $this->start('group-beats-timer');

        self::assertSame(['winner group ["child after 0s","child after 1s"]', 'cancelled timer'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $winner = $this->only($events, 'SelectionResolved');
        self::assertSame(['group', 2], [$winner['operation_kind'], $winner['member_size']]);
        $cancelled = $this->only($events, 'SelectionOperationCancelled');
        self::assertSame(['timer', 3], [$cancelled['operation_kind'], $cancelled['member_base_sequence']]);
        $this->only($events, 'TimerCancelled');
        $this->export($client, $queue, $run, 'group-beats-timer');
    }

    public function testATimerBeatsACondition(): void
    {
        [$client, $queue, $run] = $this->start('timer-beats-condition');

        self::assertSame(['winner timer null', 'left wait'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        self::assertSame('timer', $this->only($events, 'SelectionResolved')['operation_kind']);
        self::assertNotContains('SelectionCandidateReady', array_column($events, 'event_type'));
        $this->export($client, $queue, $run, 'timer-beats-condition');
    }

    public function testAConditionBeatsATimerAndTheLosingTimerIsCancelled(): void
    {
        [$client, $queue, $run] = $this->start('condition-beats-timer');
        $this->waitFor($client, $queue, $run, 'ConditionWaitOpened');
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['now'], $run);

        self::assertSame(['winner wait true', 'cancelled timer'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        self::assertSame('condition', $this->only($events, 'SelectionResolved')['operation_kind']);
        $cancelled = $this->only($events, 'SelectionOperationCancelled');
        self::assertSame(['timer', 1], [$cancelled['operation_kind'], $cancelled['member_base_sequence']]);
        $this->export($client, $queue, $run, 'condition-beats-timer');
    }

    /** A timer that fires while a receipt-ordered condition is open is a candidate; the unsatisfied wait names it. */
    public function testAnOrderedConditionNamesTheTimerThatBeatsIt(): void
    {
        [$client, $queue, $run] = $this->start('ordered-timer-beats-condition', 'DURABLE_WORKFLOW_ORDERED_SELECTION_PAIRS_URL');

        self::assertSame(['winner timer null', 'left wait'], $this->outcome($client, $queue, $run));
        $events = $this->history($client, $queue, $run);
        $candidate = $this->only($events, 'SelectionCandidateReady');
        $fired = $this->event($events, 'TimerFired');
        self::assertSame(['timer', $fired['sequence'], 'TimerFired'], [$candidate['operation_kind'],
            $candidate['resolution_event_sequence'], $candidate['resolution_event_type']]);
        $winner = $this->only($events, 'SelectionResolved');
        self::assertSame(['timer', 'TimerFired'], [$winner['operation_kind'], $winner['resolution_event_type']]);
        $this->assertOrder($events, ['TimerFired', 'SelectionCandidateReady', 'SelectionResolved', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'ordered-timer-beats-condition');
    }

    /**
     * A signal received before the timer fires satisfies a receipt-ordered condition even
     * when the worker first sees both together: the fire is only a candidate.
     */
    public function testAnOrderedConditionSatisfiedBeforeTheFireBeatsTheTimer(): void
    {
        [$client, $queue, $run] = $this->start('ordered-condition-beats-timer', 'DURABLE_WORKFLOW_ORDERED_SELECTION_PAIRS_URL');
        $this->waitFor($client, $queue, $run, 'TimerScheduled');
        // Stop the only worker, so the signal and the fire are both in history before any task decides.
        usleep(500_000);
        $this->stopWorkers();
        $client->signalWorkflow($queue, Scenario::SIGNAL, ['early'], $run);
        $this->waitFor($client, $queue, $run, 'TimerFired');
        $this->spawn($client, $queue);

        $outcome = $this->outcome($client, $queue, $run);
        self::assertSame('winner wait true', $outcome[0]);
        $events = $this->history($client, $queue, $run);
        $candidate = $this->only($events, 'SelectionCandidateReady');
        self::assertSame('timer', $candidate['operation_kind']);
        $winner = $this->only($events, 'SelectionResolved');
        self::assertSame(['condition', 'ConditionWaitSatisfied'], [$winner['operation_kind'], $winner['resolution_event_type']]);
        $this->assertOrder($events, ['SignalReceived', 'TimerFired', 'SelectionCandidateReady', 'ConditionWaitSatisfied',
            'SelectionResolved', 'WorkflowCompleted']);
        $this->export($client, $queue, $run, 'ordered-condition-beats-timer');
    }

    /** A Server without the new pairs refuses the selection; PHP leaves the check to it. */
    public function testAServerWithoutThePairsRefusesAChildRacingATimer(): void
    {
        $client = $this->client('DURABLE_WORKFLOW_PRE_SELECTION_PAIRS_URL');
        self::assertArrayNotHasKey('selection_member_pairs', $client->clusterInfo()->raw['worker_protocol']['server_capabilities']);
        $queue = 'php-pair-refused-'.bin2hex(random_bytes(4));
        $log = (string) tempnam(sys_get_temp_dir(), 'dw-pair-refusal-');
        $this->spawn($client, $queue, $log);
        $run = $client->startWorkflow(Scenario::WORKFLOW, $queue, $queue, ['child-beats-timer'])->selectedRunId;
        $deadline = microtime(true) + 60;
        while (!str_contains((string) file_get_contents($log), 'development_selection_shape_unqualified') && microtime(true) < $deadline) {
            usleep(200_000);
        }
        self::assertStringContainsString('development_selection_shape_unqualified', (string) file_get_contents($log));
        $kinds = array_column($this->history($client, $queue, $run), 'event_type');
        self::assertNotContains('ChildWorkflowScheduled', $kinds);
        self::assertNotContains('TimerScheduled', $kinds);
        $client->workflowHandle($queue, $run)->terminateSelectedRun('selection pair refusal check complete');
        unlink($log);
    }

    /** @return array{Client, string, string} */
    private function start(string $mode, string $variable = 'DURABLE_WORKFLOW_SELECTION_PAIRS_URL'): array
    {
        $client = $this->client($variable);
        $pairs = $client->clusterInfo()->raw['worker_protocol']['server_capabilities']['selection_member_pairs'] ?? null;
        self::assertIsArray($pairs);
        foreach ([['child', 'timer'], ['group', 'timer'], ['timer', 'condition']] as $pair) {
            self::assertContains($pair, $pairs);
        }
        $queue = 'php-pair-'.$mode.'-'.bin2hex(random_bytes(4));
        $this->spawn($client, $queue);

        return [$client, $queue, $client->startWorkflow(Scenario::WORKFLOW, $queue, $queue, [$mode])->selectedRunId];
    }

    /** @return list<mixed> */
    private function outcome(Client $client, string $queue, string $run): array
    {
        $result = $client->workflowHandle($queue, $run)->resultOfSelectedRun(60, 0.5);
        self::assertIsArray($result);

        return $result;
    }

    /** @return list<array<string, mixed>> */
    private function history(Client $client, string $queue, string $run): array
    {
        return $client->workflowHistory($queue, $run, 500)['events'];
    }

    private function waitFor(Client $client, string $queue, string $run, string $kind): void
    {
        $deadline = microtime(true) + 60;
        do {
            usleep(200_000);
            $kinds = array_column($this->history($client, $queue, $run), 'event_type');
        } while (!in_array($kind, $kinds, true) && microtime(true) < $deadline);
        self::assertContains($kind, $kinds, implode(',', $kinds));
    }

    /**
     * @param list<array<string, mixed>> $events
     * @return array<string, mixed>
     */
    private function only(array $events, string $kind): array
    {
        return $this->event($events, $kind)['payload'];
    }

    /**
     * @param list<array<string, mixed>> $events
     * @return array<string, mixed>
     */
    private function event(array $events, string $kind): array
    {
        $matching = array_values(array_filter($events, static fn (array $event): bool => $event['event_type'] === $kind));
        self::assertCount(1, $matching, $kind.': '.implode(',', array_column($events, 'event_type')));

        return $matching[0];
    }

    /**
     * @param list<array<string, mixed>> $events
     * @param list<string> $order
     */
    private function assertOrder(array $events, array $order): void
    {
        $kinds = array_column($events, 'event_type');
        $positions = array_map(static fn (string $kind): int|false => array_search($kind, $kinds, true), $order);
        self::assertNotContains(false, $positions, implode(',', $kinds));
        $sorted = $positions;
        sort($sorted);
        self::assertSame($sorted, $positions, implode(',', $kinds));
    }

    private function export(Client $client, string $queue, string $run, string $mode): void
    {
        $directory = getenv('DURABLE_WORKFLOW_SELECTION_PAIR_EXPORTS');
        if (!is_string($directory) || $directory === '') {
            return;
        }
        $claims = array_map(static fn (string $line): mixed => json_decode($line, true, flags: JSON_THROW_ON_ERROR),
            file($this->claims($queue), FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: []);
        file_put_contents("{$directory}/{$mode}.json", json_encode(['mode' => $mode, 'workflow_id' => $queue, 'run_id' => $run,
            'history' => $this->history($client, $queue, $run), 'export' => $client->exportWorkflowHistory($queue, $run), 'claims' => $claims],
            JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n");
    }

    private function client(string $variable): Client
    {
        $url = getenv($variable);
        if (!is_string($url) || $url === '') {
            self::markTestSkipped("Set {$variable} to run this connected selection pair check.");
        }
        if (!function_exists('pcntl_fork')) {
            self::markTestSkipped('The connected selection pair checks fork their worker.');
        }
        $this->url = $url;

        return $this->connect();
    }

    private function connect(?ObservedTransport $transport = null): Client
    {
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');

        return new Client($this->url, transport: $transport, token: is_string($token) && $token !== '' ? $token : 'test-token');
    }

    private function claims(string $queue): string
    {
        return sys_get_temp_dir().'/'.$queue.'.claims.jsonl';
    }

    private function stopWorkers(): void
    {
        foreach ($this->workers as $pid) {
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
        }
        $this->workers = [];
    }

    /** Fork the worker and wait for its registration, so each run's start records its signal contract. */
    private function spawn(Client $client, string $queue, ?string $log = null): void
    {
        $before = count($client->listWorkers($queue)['workers'] ?? []);
        $pid = pcntl_fork();
        self::assertNotSame(-1, $pid);
        if ($pid === 0) {
            $this->work($queue, $log);
        }
        $this->workers[] = $pid;
        $deadline = microtime(true) + 30;
        do {
            usleep(100_000);
            $registered = count($client->listWorkers($queue)['workers'] ?? []) > $before;
        } while (!$registered && microtime(true) < $deadline);
        self::assertTrue($registered, 'The worker did not register.');
    }

    private function work(string $queue, ?string $log): never
    {
        try {
            // The worker keeps its claims, which the replay fixtures replay.
            $worker = new Worker($this->connect(new ObservedTransport(null, ObservedTransport::claimRecorder($this->claims($queue)))),
                $queue, workerId: $queue.'-'.getmypid(),
                diagnosticListener: static function (string $event, array $context) use ($log): void {
                    if ($log !== null) {
                        // The Server's refusal reaches the worker as a rejected completion.
                        $exception = $context['exception'] ?? null;
                        file_put_contents($log, json_encode(['event' => $event, 'exception' => $exception instanceof \Throwable
                            ? $exception->getMessage() : null, 'context' => array_filter($context, 'is_scalar')])."\n", FILE_APPEND);
                    }
                });
            $worker->registerWorkflow(Scenario::WORKFLOW, Scenario::workflow(...));
            $worker->declareSignal(Scenario::WORKFLOW, Scenario::SIGNAL, static function (string $value): void {});
            $worker->registerWorkflow(Scenario::CHILD, Scenario::child(...));
            $worker->run(2);
        } finally {
            posix_kill(getmypid(), SIGKILL);
        }
    }
}
