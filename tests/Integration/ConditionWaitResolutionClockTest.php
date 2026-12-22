<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Integration;

use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Exception\ReplayClockUnavailable;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\ConditionWaitResolutionClock;
use DurableWorkflow\Worker\HandlerDefinition;
use DurableWorkflow\Worker\WorkflowDefinitionFingerprint;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\Replayer;
use DurableWorkflow\Worker\WorkflowContext;
use DurableWorkflow\WorkflowHandle;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

/**
 * The condition-wait resolution clock against a live Native Server
 * (server#1424, .github#525). Opt in with a disposable Server that carries
 * the v1 producer and DW_ORDERED_CONDITION_WAIT_AUTHORING=1:
 *
 *     DURABLE_WORKFLOW_CONDITION_CLOCK_QUALIFICATION=1
 *     DURABLE_WORKFLOW_RUNTIME_URL=http://127.0.0.1:8080
 *     DURABLE_WORKFLOW_AUTH_TOKEN=test-token
 *
 * Each case uses its own task queue. Worker processes are forked, stopped and
 * reaped by the case.
 */
final class ConditionWaitResolutionClockTest extends TestCase
{
    private const FORMAT = 'Y-m-d\TH:i:s.u\Z';
    private const BUILD = 'condition-clock-qualification';

    private string $runtimeUrl;
    private string $token;
    private Client $client;

    /** @var list<array{int, resource}> */
    private array $workers = [];

    protected function setUp(): void
    {
        $url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
        if (getenv('DURABLE_WORKFLOW_CONDITION_CLOCK_QUALIFICATION') !== '1' || !is_string($url) || trim($url) === '') {
            self::markTestSkipped('Set DURABLE_WORKFLOW_CONDITION_CLOCK_QUALIFICATION=1 and DURABLE_WORKFLOW_RUNTIME_URL.');
        }
        if (!function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('The pcntl and posix extensions are required for worker replacement.');
        }
        $token = getenv('DURABLE_WORKFLOW_AUTH_TOKEN');
        $this->runtimeUrl = $url;
        $this->token = is_string($token) && $token !== '' ? $token : 'test-token';
        $this->client = new Client($this->runtimeUrl, namespace: 'default', token: $this->token);
    }

    protected function tearDown(): void
    {
        foreach ($this->workers as [$pid, $readiness]) {
            if (is_resource($readiness)) {
                fclose($readiness);
            }
            $this->stopWorker($pid, false);
        }
        $this->workers = [];
    }

    /**
     * A signal confirms the marked wait. The instant is read on the first
     * execution by a replacement worker, then by a cold replacement and by an
     * offline replay of the exported history, all identically.
     */
    public function testConfirmationClockSurvivesWorkerReplacementAndOfflineReplay(): void
    {
        [$queue, $activities, $workflowId] = self::names('signal');
        $activityWorker = $this->spawn($activities, 'activities-1', activities: true);
        $first = $this->spawn($queue, 'workflow-1');
        $handle = $this->client->startWorkflow('tests.condition-clock.signal', $workflowId, $queue, [$activities]);
        $runId = (string) $handle->selectedRunId;

        $opened = $this->awaitEvent($workflowId, $runId, 'ConditionWaitOpened');
        self::assertSame(ConditionWaitResolutionClock::POLICY, $opened['payload'][ConditionWaitResolutionClock::POLICY_FIELD] ?? null);
        self::assertSame('php:condition-wait:0', $opened['payload']['condition_wait_occurrence_id']);
        $this->assertWorkerRegisteredCapability($queue.'-workflow-1');
        $this->stop($first);
        $this->stop($activityWorker);

        $handle->signal('approve');
        $replacement = $this->spawn($queue, 'workflow-2');
        $satisfied = $this->awaitEvent($workflowId, $runId, 'ConditionWaitSatisfied');
        $this->awaitEvent($workflowId, $runId, 'ActivityScheduled', 2);
        $this->stop($replacement);

        $clock = $satisfied['payload'][ConditionWaitResolutionClock::CLOCK_FIELD] ?? null;
        $instant = ConditionWaitResolutionClock::read($clock);
        self::assertNotNull($instant, 'ConditionWaitSatisfied records a valid v1 clock: '.json_encode($clock));
        self::assertSame($opened['payload']['condition_wait_id'], $satisfied['payload']['condition_wait_id']);
        $resolvedAt = $instant->format(self::FORMAT);
        self::assertNotSame($resolvedAt, self::eventTime($satisfied), 'The clock is the task instant, not the insertion time.');

        $this->spawn($activities, 'activities-2', activities: true);
        $this->spawn($queue, 'workflow-3');
        $result = $handle->result(60, 0.2);
        self::assertSame(['satisfied' => true, 'first_execution' => $resolvedAt, 'replayed' => $resolvedAt], [
            'satisfied' => $result['satisfied'], 'first_execution' => $result['first_execution'], 'replayed' => $result['replayed'],
        ]);
        self::assertNotSame($resolvedAt, $result['before']);

        // Offline replay of the exported history reads the same instant.
        $history = $this->history($workflowId, $runId);
        $offline = (new Replayer(new AvroPayloadCodec()))->replay(self::signalWorkflow(), $history, [$activities], $queue,
            ['workflow_id' => $workflowId, 'run_id' => $runId]);
        $complete = array_column($offline->commands, null, 'type')['complete_workflow'] ?? null;
        self::assertIsArray($complete);
        self::assertSame($result, (new AvroPayloadCodec())->decodeEnvelope($complete['result']));
        self::assertNull($offline->conditionWaitResolutionClockWaitId);
    }

    /** A signal task without confirmation cannot complete; the exact confirmation records the bound candidate. */
    public function testTheServerRefusesAnUnconfirmedCompletion(): void
    {
        [$queue, $activities, $workflowId] = self::names('refused');
        $this->spawn($activities, 'activities-1', activities: true);
        $first = $this->spawn($queue, 'workflow-1');
        $handle = $this->client->startWorkflow('tests.condition-clock.signal', $workflowId, $queue, [$activities]);
        $runId = (string) $handle->selectedRunId;
        $opened = $this->awaitEvent($workflowId, $runId, 'ConditionWaitOpened');
        $this->stop($first);
        $handle->signal('approve');

        $worker = 'raw-'.bin2hex(random_bytes(4));
        $task = null;
        $response = null;
        $deadline = microtime(true) + 45;
        while ($task === null && microtime(true) < $deadline) {
            // Registering again keeps this protocol-level worker fresh between polls.
            $registration = $this->client->registerWorker($worker, $queue, ['tests.condition-clock.signal'], [],
                [ConditionWaitResolutionClock::CAPABILITY, 'durable_history_replay'], buildId: self::BUILD,
                workflowDefinitionFingerprints: ['tests.condition-clock.signal' => WorkflowDefinitionFingerprint::forHandler(
                    'tests.condition-clock.signal', HandlerDefinition::shared(self::signalWorkflow()))]);
            $response = $this->client->pollWorkflowTaskResponse($worker, $queue, 2);
            $task = is_array($response['task'] ?? null) ? $response['task'] : null;
        }
        self::assertIsArray($task, 'No signal task was leased: '.json_encode($response));
        self::assertSame('workflow_signal', $task['resume_source_kind'] ?? null);
        self::assertTrue($task[ConditionWaitResolutionClock::AUTHORING] ?? null);
        $waitId = $opened['payload']['condition_wait_id'];
        self::assertSame($waitId, $task[ConditionWaitResolutionClock::WAIT_FIELD] ?? null);
        $candidate = ConditionWaitResolutionClock::read($task[ConditionWaitResolutionClock::CLOCK_FIELD] ?? null);
        self::assertNotNull($candidate);

        $taskId = (string) $task['task_id'];
        $owner = (string) $task['lease_owner'];
        $attempt = (int) $task['workflow_task_attempt'];
        $complete = [['type' => 'complete_workflow', 'result' => (new AvroPayloadCodec())->envelope('raw')]];
        try {
            $this->client->completeWorkflowTask($taskId, $owner, $attempt, $complete);
            self::fail('The Server accepted complete_workflow without confirming the marked wait.');
        } catch (ServerException $refused) {
            self::assertSame(409, $refused->status);
            self::assertSame('condition_wait_resolution_clock_confirmation_required', $refused->reason);
        }
        self::assertSame([], self::events($this->history($workflowId, $runId), 'ConditionWaitSatisfied'));

        // A bare confirmation (server#1424 rule 1). A Native without rule 6 refuses it
        // with the validation shape the SDK falls back from (rule 10), recording nothing.
        [$status, $reply] = $this->rawCompletion($taskId, ['lease_owner' => $owner, 'workflow_task_attempt' => $attempt,
            'registration_token' => $registration['registration_token'] ?? null, 'commands' => [], ConditionWaitResolutionClock::WAIT_FIELD => $waitId]);
        if ($status === 422) {
            self::assertSame('validation_failed', $reply['reason'] ?? null, json_encode($reply));
            self::assertArrayHasKey('commands', $reply['errors'] ?? []);
            self::assertSame([], self::events($this->history($workflowId, $runId), 'ConditionWaitSatisfied'));
            $this->client->completeWorkflowTask($taskId, $owner, $attempt, $complete, conditionWaitResolutionClockWaitId: $waitId);
        } else {
            self::assertLessThan(300, $status, json_encode($reply));
        }
        $satisfied = $this->awaitEvent($workflowId, $runId, 'ConditionWaitSatisfied');
        self::assertSame($candidate->format(self::FORMAT),
            ConditionWaitResolutionClock::read($satisfied['payload'][ConditionWaitResolutionClock::CLOCK_FIELD] ?? null)?->format(self::FORMAT));
        if ($status === 422) {
            self::assertSame('raw', $handle->result(30, 0.2));
        }
    }

    /**
     * @param array<string, mixed> $body
     * @return array{int, array<string, mixed>}
     */
    private function rawCompletion(string $taskId, array $body): array
    {
        $context = stream_context_create(['http' => ['method' => 'POST', 'ignore_errors' => true, 'timeout' => 10,
            'header' => implode("\r\n", ['Authorization: Bearer '.$this->token, 'X-Namespace: default',
                'X-Durable-Workflow-Protocol-Version: 1.20', 'Content-Type: application/json', 'Accept: application/json']),
            'content' => json_encode($body, JSON_THROW_ON_ERROR)]]);
        $reply = file_get_contents(rtrim($this->runtimeUrl, '/').'/api/worker/workflow-tasks/'.rawurlencode($taskId).'/complete', false, $context);
        $status = 0;
        foreach ($http_response_header ?? [] as $line) {
            if (preg_match('~^HTTP/\S+ (\d{3})~', $line, $match) === 1) {
                $status = (int) $match[1];
            }
        }
        $decoded = is_string($reply) ? json_decode($reply, true) : null;

        return [$status, is_array($decoded) ? $decoded : []];
    }

    /** A throwing predicate fails the run without confirmation, and no satisfaction is recorded. */
    public function testAnUnconfirmedFailureClosesTheRun(): void
    {
        [$queue, , $workflowId] = self::names('fails');
        $this->spawn($queue, 'workflow-1');
        $handle = $this->client->startWorkflow('tests.condition-clock.fails', $workflowId, $queue);
        $runId = (string) $handle->selectedRunId;
        $this->awaitEvent($workflowId, $runId, 'ConditionWaitOpened');

        $handle->signal('boom');
        $this->awaitStatus($handle, 'failed');
        $history = $this->history($workflowId, $runId);
        self::assertSame([], self::events($history, 'ConditionWaitSatisfied'));
        self::assertCount(1, self::events($history, 'WorkflowFailed'));
    }

    /** Native ordered input: an explicit positive resolution records the candidate the claim bound to that wait. */
    public function testAnOrderedUpdateResolutionAdvancesTheClock(): void
    {
        [$queue, $activities, $workflowId] = self::names('ordered');
        $this->spawn($activities, 'activities-1', activities: true);
        $this->spawn($queue, 'workflow-1');
        $handle = $this->client->startWorkflow('tests.condition-clock.update', $workflowId, $queue, [$activities, true]);
        $runId = (string) $handle->selectedRunId;
        $opened = $this->awaitEvent($workflowId, $runId, 'ConditionWaitOpened');
        if (($opened['payload']['condition_wait_input_order'] ?? null) !== 'durable_receipt_order') {
            self::markTestSkipped('This Server does not offer ordered condition authoring (DW_ORDERED_CONDITION_WAIT_AUTHORING).');
        }
        self::assertSame(ConditionWaitResolutionClock::POLICY, $opened['payload'][ConditionWaitResolutionClock::POLICY_FIELD] ?? null);

        $handle->update('approve', [true]);
        $result = $handle->result(60, 0.2);
        $satisfied = self::events($this->history($workflowId, $runId), 'ConditionWaitSatisfied');
        self::assertCount(1, $satisfied);
        $instant = ConditionWaitResolutionClock::read($satisfied[0]['payload'][ConditionWaitResolutionClock::CLOCK_FIELD] ?? null);
        self::assertNotNull($instant);
        self::assertSame(['satisfied' => true, 'after' => $instant->format(self::FORMAT)],
            ['satisfied' => $result['satisfied'], 'after' => $result['after']]);
        $this->assertOfflineReplay($workflowId, $runId, 'tests.condition-clock.update', [$activities, true], $queue, $result);
    }

    /** @return array{string, string, string} */
    private static function names(string $case): array
    {
        $suffix = bin2hex(random_bytes(4));

        return ["condition-clock-{$case}-{$suffix}", "condition-clock-{$case}-activities-{$suffix}", "condition-clock-{$case}-{$suffix}"];
    }

    private static function read(WorkflowContext $context): ?string
    {
        try {
            return $context->replayNow()->format(self::FORMAT);
        } catch (ReplayClockUnavailable) {
            return null;
        }
    }

    private static function signalWorkflow(): \Closure
    {
        return static function (WorkflowContext $context, string $activities): array {
            $context->activity('tests.condition-clock.echo', ['anchor'], ['queue' => $activities]);
            $before = self::read($context);
            $satisfied = $context->waitCondition(static fn (): bool => $context->signals('approve') !== [], key: 'approval');
            $after = self::read($context);
            $echoed = $context->activity('tests.condition-clock.echo', [$after], ['queue' => $activities]);

            return ['before' => $before, 'satisfied' => $satisfied, 'first_execution' => $echoed, 'replayed' => $after];
        };
    }

    private static function updateWorkflow(): \Closure
    {
        return static function (WorkflowContext $context, string $activities, bool $timed): array {
            $context->activity('tests.condition-clock.echo', ['anchor'], ['queue' => $activities]);
            $before = self::read($context);
            $satisfied = $context->waitCondition(static fn (): bool => $context->updates('approve') !== [], key: 'approval',
                timeout: $timed ? 600 : null);
            $after = self::read($context);

            return ['before' => $before, 'satisfied' => $satisfied, 'after' => $after];
        };
    }

    private static function failingWorkflow(): \Closure
    {
        return static function (WorkflowContext $context): string {
            $context->waitCondition(static function () use ($context): bool {
                if ($context->signals('boom') !== []) {
                    throw new RuntimeException('The predicate failed after the signal.');
                }

                return false;
            }, key: 'boom');

            return 'unreachable';
        };
    }

    /** @return array{int, resource} */
    private function spawn(string $queue, string $workerId, bool $activities = false): array
    {
        $sockets = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        if ($sockets === false) {
            self::fail('Could not create the worker readiness socket pair.');
        }
        [$parent, $child] = $sockets;
        $pid = pcntl_fork();
        if ($pid === -1) {
            self::fail('Could not fork a worker.');
        }
        if ($pid === 0) {
            fclose($parent);
            try {
                $worker = new Worker(new Client($this->runtimeUrl, namespace: 'default', token: $this->token), $queue,
                    workerId: $queue.'-'.$workerId,
                    buildId: self::BUILD,
                    diagnosticListener: static function (string $event) use ($child): void {
                        if ($event === 'worker.registered') {
                            fwrite($child, "registered\n");
                            fflush($child);
                        }
                    });
                if ($activities) {
                    $worker->registerActivity('tests.condition-clock.echo', static fn (ActivityContext $context, mixed $value): mixed => $value);
                } else {
                    $worker->registerWorkflow('tests.condition-clock.signal', self::signalWorkflow())
                        ->registerWorkflow('tests.condition-clock.update', self::updateWorkflow())
                        ->registerWorkflow('tests.condition-clock.fails', self::failingWorkflow())
                        ->declareSignal('tests.condition-clock.signal', 'approve')
                        ->declareSignal('tests.condition-clock.fails', 'boom')
                        ->registerUpdate('tests.condition-clock.update', 'approve',
                            static fn (QueryContext $context, bool $approved): bool => $approved);
                }
                $worker->run(1);
                fclose($child);
                exit(0);
            } catch (Throwable $exception) {
                fwrite($child, 'error:'.$exception::class.':'.$exception->getMessage()."\n");
                fflush($child);
                exit(1);
            }
        }
        fclose($child);
        stream_set_timeout($parent, 15);
        $message = fgets($parent);
        if ($message === false || trim($message) !== 'registered') {
            $this->stopWorker($pid, false);
            self::fail("Worker {$workerId} did not register: ".trim((string) $message));
        }
        $this->workers[] = [$pid, $parent];

        return [$pid, $parent];
    }

    /** @param array{int, resource} $worker */
    private function stop(array $worker): void
    {
        foreach ($this->workers as $index => [$pid, $readiness]) {
            if ($pid === $worker[0]) {
                fclose($readiness);
                unset($this->workers[$index]);
            }
        }
        $this->workers = array_values($this->workers);
        $this->stopWorker($worker[0], true);
    }

    private function stopWorker(int $pid, bool $assert): void
    {
        posix_kill($pid, SIGTERM);
        $deadline = microtime(true) + 15;
        do {
            if (pcntl_waitpid($pid, $status, WNOHANG) === $pid) {
                if ($assert) {
                    self::assertSame(0, pcntl_wexitstatus($status), 'A worker process failed.');
                }

                return;
            }
            usleep(50_000);
        } while (microtime(true) < $deadline);
        posix_kill($pid, SIGKILL);
        pcntl_waitpid($pid, $status);
        if ($assert) {
            self::fail('A worker did not stop after SIGTERM.');
        }
    }

    private function assertWorkerRegisteredCapability(string $workerId): void
    {
        $worker = $this->client->describeWorker($workerId);
        self::assertContains(ConditionWaitResolutionClock::CAPABILITY, $worker['capabilities'] ?? $worker['worker']['capabilities'] ?? [],
            'The worker registers condition_wait_resolution_clock: '.json_encode($worker));
    }

    /**
     * @param list<mixed> $input
     * @param array<string, mixed> $result
     */
    private function assertOfflineReplay(string $workflowId, string $runId, string $type, array $input, string $queue, array $result): void
    {
        $handler = $type === 'tests.condition-clock.update' ? self::updateWorkflow() : self::signalWorkflow();
        $offline = (new Replayer(new AvroPayloadCodec()))->replay($handler, $this->history($workflowId, $runId), $input, $queue,
            ['workflow_id' => $workflowId, 'run_id' => $runId]);
        $complete = array_column($offline->commands, null, 'type')['complete_workflow'] ?? null;
        self::assertIsArray($complete);
        self::assertSame($result, (new AvroPayloadCodec())->decodeEnvelope($complete['result']));
    }

    /** @return list<array<string, mixed>> */
    private function history(string $workflowId, string $runId): array
    {
        $events = [];
        $token = null;
        do {
            $page = $this->client->workflowHistory($workflowId, $runId, 500, $token);
            foreach ($page['events'] ?? $page['history_events'] ?? [] as $event) {
                $events[] = $event;
            }
            $token = $page['next_page_token'] ?? null;
        } while (is_string($token) && $token !== '');

        return $events;
    }

    /**
     * @param list<array<string, mixed>> $history
     * @return list<array<string, mixed>>
     */
    private static function events(array $history, string $type): array
    {
        return array_values(array_filter($history, static fn (array $event): bool => ($event['event_type'] ?? null) === $type));
    }

    /** @return array<string, mixed> */
    private function awaitEvent(string $workflowId, string $runId, string $type, int $count = 1): array
    {
        $deadline = microtime(true) + 45;
        do {
            $events = self::events($this->history($workflowId, $runId), $type);
            if (count($events) >= $count) {
                return $events[$count - 1];
            }
            usleep(200_000);
        } while (microtime(true) < $deadline);

        throw new RuntimeException("{$workflowId} did not record {$count} {$type} event(s).");
    }

    private function awaitStatus(WorkflowHandle $handle, string $status): void
    {
        $deadline = microtime(true) + 45;
        $last = null;
        do {
            $last = strtolower((string) $handle->describe()->status);
            if ($last === $status) {
                return;
            }
            usleep(200_000);
        } while (microtime(true) < $deadline);

        throw new RuntimeException("The run did not reach {$status} (last status: {$last}).");
    }

    /** @param array<string, mixed> $event */
    private static function eventTime(array $event): ?string
    {
        $time = $event['timestamp'] ?? $event['recorded_at'] ?? null;
        if (!is_string($time)) {
            return null;
        }

        return (new \DateTimeImmutable($time))->setTimezone(new \DateTimeZone('UTC'))->format(self::FORMAT);
    }
}
