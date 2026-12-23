<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\FakeTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\QueryContext;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class WorkerTerminalTaskRaceTest extends TestCase
{
    #[DataProvider('workflowTerminalAcknowledgementProvider')]
    public function testManagedWorkerProcessesTheNextWorkflowAfterATerminalAcknowledgementRace(
        string $failurePoint,
        string $terminalReason,
        string $taskStatus = 'cancelled',
    ): void {
        $workflowPolls = 0;
        $fallbackAcknowledgements = 0;
        $nextWorkflowCompleted = false;
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use (
            $failurePoint,
            $terminalReason,
            $taskStatus,
            &$workflowPolls,
            &$fallbackAcknowledgements,
            &$nextWorkflowCompleted,
        ): ?array {
            if (str_ends_with($uri, '/api/worker/register')) {
                return ['registered' => true];
            }

            if (str_ends_with($uri, '/api/worker/workflow-tasks/poll')) {
                ++$workflowPolls;

                $response = self::leasedWorkflowTask($workflowPolls === 1 ? 'closed-task' : 'next-task');
                if ($workflowPolls === 1 && $failurePoint === 'fallback') {
                    $response['task']['history_events'] = [[
                        'event_type' => 'ActivityScheduled',
                        'payload' => ['sequence' => 1, 'activity_type' => 'unresolved.activity'],
                    ]];
                }

                return $response;
            }

            if (str_ends_with($uri, '/workflow-tasks/closed-task/heartbeat')) {
                if ($failurePoint === 'heartbeat') {
                    throw self::workflowTerminalConflict('closed-task', $terminalReason, $taskStatus);
                }

                return self::renewedWorkflowTaskLease('closed-task');
            }

            if (str_ends_with($uri, '/workflow-tasks/closed-task/complete')) {
                if ($failurePoint === 'completion') {
                    throw self::workflowTerminalConflict('closed-task', $terminalReason, $taskStatus);
                }

                self::fail('The closed workflow task should not complete.');
            }

            if (str_ends_with($uri, '/workflow-tasks/closed-task/fail')) {
                ++$fallbackAcknowledgements;
                throw self::workflowTerminalConflict('closed-task', $terminalReason, $taskStatus);
            }

            if (str_ends_with($uri, '/workflow-tasks/next-task/heartbeat')) {
                return self::renewedWorkflowTaskLease('next-task');
            }

            if (str_ends_with($uri, '/workflow-tasks/next-task/complete')) {
                $nextWorkflowCompleted = true;

                return ['completed' => true];
            }

            if (str_ends_with($uri, '/api/worker/activity-tasks/poll')) {
                return $nextWorkflowCompleted
                    ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                    : ['task' => null, 'poll_status' => 'empty'];
            }

            if (str_ends_with($uri, '/api/worker/query-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }

            self::fail("Unexpected worker request: {$method} {$uri}");
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
        );
        $worker->registerWorkflow(
            'race.workflow',
            static fn (WorkflowContext $context): string => 'completed',
        );

        $worker->run(0);

        self::assertTrue($nextWorkflowCompleted);
        self::assertSame($failurePoint === 'fallback' ? 1 : 0, $fallbackAcknowledgements);
    }

    /** @return iterable<string, array{0: string, 1: string, 2?: string}> */
    public static function workflowTerminalAcknowledgementProvider(): iterable
    {
        yield 'run closed during workflow heartbeat' => ['heartbeat', 'run_closed'];
        yield 'run closed during workflow completion' => ['completion', 'run_closed'];
        yield 'deadline expires during workflow completion' => ['completion', 'run_timed_out'];
        yield 'run closed before fallback workflow failure' => ['fallback', 'run_closed'];
        yield 'cancelled workflow loses lease before heartbeat' => ['heartbeat', 'task_not_leased'];
        yield 'cancelled workflow loses lease before completion' => ['completion', 'task_not_leased'];
        yield 'cancelled workflow loses lease before fallback failure' => ['fallback', 'task_not_leased'];
        yield 'repaired Ready task loses lease before heartbeat' => ['heartbeat', 'task_not_leased', 'ready'];
        yield 'repaired Ready task loses lease before completion' => ['completion', 'task_not_leased', 'ready'];
        yield 'repaired Ready task loses lease before fallback failure' => ['fallback', 'task_not_leased', 'ready'];
        yield 'expired original lease before heartbeat' => ['heartbeat', 'lease_expired', 'leased'];
        yield 'expired original lease before completion' => ['completion', 'lease_expired', 'leased'];
        yield 'expired original lease before fallback failure' => ['fallback', 'lease_expired', 'leased'];
    }

    #[DataProvider('activityTerminalAcknowledgementProvider')]
    public function testManagedWorkerProcessesTheNextActivityAfterATerminalAcknowledgementRace(
        string $failurePoint,
    ): void {
        $activityPolls = 0;
        $fallbackAcknowledgements = 0;
        $nextActivityCompleted = false;
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use (
            $failurePoint,
            &$activityPolls,
            &$fallbackAcknowledgements,
            &$nextActivityCompleted,
        ): ?array {
            if (str_ends_with($uri, '/api/worker/register')) {
                return ['registered' => true];
            }

            if (str_ends_with($uri, '/api/worker/workflow-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }

            if (str_ends_with($uri, '/api/worker/activity-tasks/poll')) {
                ++$activityPolls;

                return self::leasedActivityTask($activityPolls === 1 ? 'closed-activity' : 'next-activity');
            }

            if (str_ends_with($uri, '/activity-tasks/closed-activity/heartbeat')) {
                return [
                    'cancel_requested' => true,
                    'can_continue' => false,
                    'reason' => 'run_terminated',
                ];
            }

            if (str_ends_with($uri, '/activity-tasks/closed-activity/complete')) {
                if ($failurePoint === 'completion') {
                    throw self::activityRunClosedConflict('closed-activity');
                }

                self::fail('The closed activity task should not complete.');
            }

            if (str_ends_with($uri, '/activity-tasks/closed-activity/fail')) {
                ++$fallbackAcknowledgements;
                throw self::activityRunClosedConflict('closed-activity');
            }

            if (str_ends_with($uri, '/activity-tasks/next-activity/complete')) {
                $nextActivityCompleted = true;

                return ['completed' => true];
            }

            if (str_ends_with($uri, '/api/worker/query-tasks/poll')) {
                return $nextActivityCompleted
                    ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                    : ['task' => null, 'poll_status' => 'empty'];
            }

            self::fail("Unexpected worker request: {$method} {$uri}");
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
        );
        $worker->registerActivity(
            'race.activity',
            static function (ActivityContext $context) use ($failurePoint): string {
                if ($context->taskId === 'closed-activity') {
                    if ($failurePoint === 'heartbeat') {
                        $context->heartbeat();
                    }
                    if ($failurePoint === 'fallback') {
                        throw new \RuntimeException('Activity execution failed while the run closed.');
                    }
                }

                return 'completed';
            },
        );

        $worker->run(0);

        self::assertTrue($nextActivityCompleted);
        self::assertSame($failurePoint === 'completion' ? 0 : 1, $fallbackAcknowledgements);
    }

    /** @return iterable<string, array{string}> */
    public static function activityTerminalAcknowledgementProvider(): iterable
    {
        yield 'activity heartbeat and fallback failure' => ['heartbeat'];
        yield 'activity completion' => ['completion'];
        yield 'fallback activity failure' => ['fallback'];
    }

    /**
     * Workflow #1117 / Server #1193: a run that closes by completing, failing or
     * continuing as new settles its open activities. A late heartbeat, outcome
     * or failure for one of them is refused with run_closed and nothing is
     * recorded. That refusal is final: the Worker neither retries the outcome
     * nor re-reports it, and moves on to the next task.
     */
    #[DataProvider('runClosedActivityRefusalProvider')]
    public function testRunClosedActivityRefusalIsFinalAndNeverRetried(
        string $failurePoint,
        int $expectedCompletions,
        int $expectedFailures,
        string $expectedLevel,
        ?string $activityStatus = null,
    ): void {
        $activityPolls = 0;
        $completions = 0;
        $failures = 0;
        $nextActivityCompleted = false;
        $diagnostics = [];
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use (
            $failurePoint,
            $activityStatus,
            &$activityPolls,
            &$completions,
            &$failures,
            &$nextActivityCompleted,
        ): ?array {
            if (str_ends_with($uri, '/api/worker/register')) {
                return ['registered' => true];
            }
            if (str_ends_with($uri, '/api/worker/workflow-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }
            if (str_ends_with($uri, '/api/worker/activity-tasks/poll')) {
                ++$activityPolls;

                return self::leasedActivityTask($activityPolls === 1 ? 'closed-activity' : 'next-activity');
            }
            if (str_ends_with($uri, '/activity-tasks/closed-activity/heartbeat')) {
                // The bridge answers a closed run's heartbeat with 200.
                return [
                    'task_id' => 'closed-activity',
                    'activity_attempt_id' => 'closed-activity-attempt',
                    'lease_owner' => 'worker-1',
                    'cancel_requested' => false,
                    'can_continue' => false,
                    'reason' => 'run_closed',
                    'run_closed_reason' => 'completed',
                    'heartbeat_recorded' => false,
                ];
            }
            if (str_ends_with($uri, '/activity-tasks/closed-activity/complete')) {
                ++$completions;
                throw self::activityRunClosedRefusal('closed-activity', 'completed', $activityStatus);
            }
            if (str_ends_with($uri, '/activity-tasks/closed-activity/fail')) {
                ++$failures;
                throw self::activityRunClosedRefusal('closed-activity', 'failed', $activityStatus);
            }
            if (str_ends_with($uri, '/activity-tasks/next-activity/complete')) {
                $nextActivityCompleted = true;

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/api/worker/query-tasks/poll')) {
                return $nextActivityCompleted
                    ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                    : ['task' => null, 'poll_status' => 'empty'];
            }

            self::fail("Unexpected worker request: {$method} {$uri}");
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
            diagnosticListener: static function (string $event, array $context) use (&$diagnostics): void {
                $diagnostics[] = [$event, $context];
            },
        );
        $worker->registerActivity(
            'race.activity',
            static function (ActivityContext $context) use ($failurePoint): string {
                if ($context->taskId === 'closed-activity') {
                    if ($failurePoint === 'heartbeat') {
                        $context->heartbeat();
                        self::fail('A run_closed heartbeat must stop the activity.');
                    }
                    if ($failurePoint === 'failure') {
                        throw new \RuntimeException('Activity failed after its run closed.');
                    }
                }

                return 'completed';
            },
        );

        $worker->run(0);

        self::assertTrue($nextActivityCompleted);
        self::assertSame($expectedCompletions, $completions);
        self::assertSame($expectedFailures, $failures);
        $runClosed = array_values(array_filter(
            $diagnostics,
            static fn (array $diagnostic): bool => $diagnostic[0] === 'worker.activity_run_closed',
        ));
        self::assertCount(1, $runClosed);
        self::assertSame('closed-activity', $runClosed[0][1]['task_id']);
        self::assertSame('run_closed', $runClosed[0][1]['reason']);
        self::assertSame([], array_filter(
            $diagnostics,
            static fn (array $diagnostic): bool => $diagnostic[0] === 'worker.retrying',
        ));
        self::assertStringContainsString(
            $expectedLevel === 'info' ? 'left this activity running' : 'will not be retried',
            $runClosed[0][1]['message'],
        );
    }

    /** @return iterable<string, array{string, int, int, string, 4?: ?string}> */
    public static function runClosedActivityRefusalProvider(): iterable
    {
        yield 'heartbeat reports run_closed, cancellation report refused' => ['heartbeat', 0, 1, 'warning'];
        yield 'completion refused' => ['completion', 1, 0, 'warning'];
        yield 'failure refused' => ['failure', 0, 1, 'warning'];
        yield 'abandoned activity outcome accepted without recording' => ['completion', 1, 0, 'info', 'completed'];
    }

    #[DataProvider('queryTerminalAcknowledgementProvider')]
    public function testManagedWorkerProcessesTheNextQueryAfterATerminalAcknowledgementRace(
        string $failurePoint,
    ): void {
        $queryPolls = 0;
        $fallbackAcknowledgements = 0;
        $nextQueryCompleted = false;
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use (
            $failurePoint,
            &$queryPolls,
            &$fallbackAcknowledgements,
            &$nextQueryCompleted,
        ): ?array {
            if (str_ends_with($uri, '/api/worker/register')) {
                return ['registered' => true];
            }

            if (str_ends_with($uri, '/api/worker/workflow-tasks/poll')) {
                return $nextQueryCompleted
                    ? ['task' => null, 'poll_status' => 'stopped', 'reason' => 'worker_stopped']
                    : ['task' => null, 'poll_status' => 'empty'];
            }

            if (str_ends_with($uri, '/api/worker/activity-tasks/poll')) {
                return ['task' => null, 'poll_status' => 'empty'];
            }

            if (str_ends_with($uri, '/api/worker/query-tasks/poll')) {
                ++$queryPolls;

                return self::leasedQueryTask($queryPolls === 1 ? 'timed-out-query' : 'next-query');
            }

            if (str_ends_with($uri, '/query-tasks/timed-out-query/complete')) {
                throw self::queryTimedOutConflict('timed-out-query');
            }

            if (str_ends_with($uri, '/query-tasks/timed-out-query/fail')) {
                ++$fallbackAcknowledgements;
                throw self::queryTimedOutConflict('timed-out-query');
            }

            if (str_ends_with($uri, '/query-tasks/next-query/complete')) {
                $nextQueryCompleted = true;

                return ['completed' => true];
            }

            self::fail("Unexpected worker request: {$method} {$uri}");
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
        );
        $worker->registerQuery(
            'race.workflow',
            'status',
            static function (QueryContext $context) use ($failurePoint): string {
                if ($context->workflowId === 'timed-out-workflow' && $failurePoint === 'fallback') {
                    throw new \RuntimeException('Query execution failed while its deadline expired.');
                }

                return 'ready';
            },
        );

        $worker->run(0);

        self::assertTrue($nextQueryCompleted);
        self::assertSame($failurePoint === 'fallback' ? 1 : 0, $fallbackAcknowledgements);
    }

    /** @return iterable<string, array{string}> */
    public static function queryTerminalAcknowledgementProvider(): iterable
    {
        yield 'query completion' => ['completion'];
        yield 'fallback query failure' => ['fallback'];
    }

    #[DataProvider('unrelatedAcknowledgementFailureProvider')]
    public function testUnrelatedAcknowledgementFailureStillStopsTheWorker(
        string $failurePoint,
        int $expectedStatus,
        string $expectedReason,
        bool $expectedFallbackAcknowledgement,
    ): void
    {
        $fallbackAcknowledged = false;
        $transport = FakeTransport::forWorker(handler: static function (
            string $method,
            string $uri,
            array $headers,
            ?array $body,
        ) use ($failurePoint, &$fallbackAcknowledged): ?array {
            if (str_ends_with($uri, '/api/worker/workflow-tasks/poll')) {
                $response = self::leasedWorkflowTask('owned-task');
                if ($failurePoint === 'fallback') {
                    $response['task']['history_events'] = [[
                        'event_type' => 'ActivityScheduled',
                        'payload' => ['sequence' => 1, 'activity_type' => 'unresolved.activity'],
                    ]];
                }

                return $response;
            }

            if (str_ends_with($uri, '/workflow-tasks/owned-task/heartbeat')) {
                if ($failurePoint === 'primary') {
                    throw TransportException::fromResponse(
                        503,
                        ['error' => 'Temporary acknowledgement failure.', 'reason' => 'backend_unavailable'],
                        '',
                    );
                }
                if ($failurePoint === 'mismatched_terminal_task') {
                    throw self::workflowTerminalConflict('different-task', 'task_not_leased');
                }
                if ($failurePoint === 'active_task_not_leased') {
                    $response = [
                        'task_id' => 'owned-task',
                        'reason' => 'task_not_leased',
                        'task_status' => 'ready',
                    ];
                    throw TransportException::fromResponse(
                        409,
                        $response,
                        json_encode($response, JSON_THROW_ON_ERROR),
                    );
                }

                return self::renewedWorkflowTaskLease('owned-task');
            }

            if (str_ends_with($uri, '/workflow-tasks/owned-task/fail')) {
                $fallbackAcknowledged = true;
                $response = [
                    'error' => 'Workflow task lease is owned by another worker.',
                    'reason' => 'lease_owner_mismatch',
                    'lease_owner' => 'worker-2',
                ];
                throw TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
            }

            if (str_ends_with($uri, '/workflow-tasks/owned-task/complete') && str_starts_with($failurePoint, 'timeout_')) {
                $overrides = match ($failurePoint) {
                    'timeout_task' => ['task_id' => 'different-task'],
                    'timeout_attempt' => ['workflow_task_attempt' => 2],
                    'timeout_run' => ['run_id' => 'different-run'],
                    'timeout_recorded' => ['recorded' => true],
                    'timeout_active' => ['run_status' => 'waiting'],
                    'timeout_missing_run' => ['run_id' => null],
                    'timeout_outcome' => ['outcome' => 'failed'],
                    'timeout_status' => [],
                    default => throw new \LogicException('Unknown timeout fixture.'),
                };
                throw self::workflowTimeoutConflict('owned-task', $overrides, $failurePoint === 'timeout_status' ? 503 : 409);
            }

            self::fail("Unexpected worker request: {$method} {$uri}");
        });
        $worker = new Worker(
            new Client('https://server.example', transport: $transport),
            'queue',
            workerId: 'worker-1',
        );
        $worker->registerWorkflow(
            'race.workflow',
            static fn (WorkflowContext $context): string => 'completed',
        );

        try {
            $worker->tick(0);
            self::fail('An unrelated acknowledgement failure must remain fatal to the managed worker.');
        } catch (ServerException $exception) {
            self::assertSame($expectedStatus, $exception->status);
            self::assertSame($expectedReason, $exception->reason);
        }
        self::assertSame($expectedFallbackAcknowledgement, $fallbackAcknowledged);
    }

    /** @return iterable<string, array{string, int, string, bool}> */
    public static function unrelatedAcknowledgementFailureProvider(): iterable
    {
        yield 'primary server failure' => ['primary', 503, 'backend_unavailable', false];
        yield 'terminal conflict for another task' => ['mismatched_terminal_task', 409, 'task_not_leased', false];
        yield 'active task is no longer leased' => ['active_task_not_leased', 409, 'task_not_leased', false];
        yield 'fallback lease conflict' => ['fallback', 409, 'lease_owner_mismatch', true];
        foreach (['task', 'attempt', 'run', 'recorded', 'active', 'missing_run', 'outcome'] as $field) {
            yield 'timeout mismatch '.$field => ['timeout_'.$field, 409, 'run_timed_out', false];
        }
        yield 'timeout body on a server error' => ['timeout_status', 503, 'run_timed_out', false];
    }

    public function testLowLevelCompletionStillExposesTheTerminalTimeoutRejection(): void
    {
        $transport = FakeTransport::forWorker([self::workflowTimeoutConflict('closed-task')]);
        $client = new Client('https://server.example', transport: $transport);

        try {
            $client->completeWorkflowTask('closed-task', 'worker-1', 1, []);
            self::fail('Only the managed worker may absorb the terminal completion rejection.');
        } catch (ServerException $exception) {
            self::assertSame(409, $exception->status);
            self::assertSame('run_timed_out', $exception->reason);
            self::assertFalse($exception->details['recorded']);
        }
    }

    /** @return array{poll_status: string, task: array<string, mixed>} */
    private static function leasedWorkflowTask(string $taskId): array
    {
        return [
            'poll_status' => 'leased',
            'task' => [
                'task_id' => $taskId,
                'workflow_task_attempt' => 1,
                'lease_owner' => 'worker-1',
                'workflow_id' => $taskId.'-workflow',
                'run_id' => $taskId.'-run',
                'workflow_type' => 'race.workflow',
                'payload_codec' => 'avro',
                'history_events' => [],
            ],
        ];
    }

    /** @return array<string, mixed> */
    private static function renewedWorkflowTaskLease(string $taskId): array
    {
        return [
            'task_id' => $taskId,
            'workflow_task_attempt' => 1,
            'lease_owner' => 'worker-1',
            'renewed' => true,
            'reason' => null,
        ];
    }

    /** @return array{poll_status: string, task: array<string, mixed>} */
    private static function leasedActivityTask(string $taskId): array
    {
        return [
            'poll_status' => 'leased',
            'task' => [
                'task_id' => $taskId,
                'activity_attempt_id' => $taskId.'-attempt',
                'lease_owner' => 'worker-1',
                'activity_type' => 'race.activity',
                'payload_codec' => 'avro',
            ],
        ];
    }

    /** @return array{poll_status: string, task: array<string, mixed>} */
    private static function leasedQueryTask(string $taskId): array
    {
        return [
            'poll_status' => 'leased',
            'task' => [
                'query_task_id' => $taskId,
                'query_task_attempt' => 1,
                'lease_owner' => 'worker-1',
                'workflow_id' => $taskId === 'timed-out-query' ? 'timed-out-workflow' : 'next-workflow',
                'run_id' => $taskId.'-run',
                'workflow_type' => 'race.workflow',
                'query_name' => 'status',
                'payload_codec' => 'avro',
                'history_events' => [],
            ],
        ];
    }

    private static function workflowRunClosedConflict(string $taskId): TransportException
    {
        $response = [
            'task_id' => $taskId,
            'workflow_task_attempt' => 1,
            'error' => 'Workflow run is already closed.',
            'reason' => 'run_closed',
            'stop_reason' => 'run_terminated',
            'task_status' => 'cancelled',
            'can_continue' => false,
        ];

        return TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }

    private static function workflowTerminalConflict(string $taskId, string $reason, string $taskStatus = 'cancelled'): TransportException
    {
        if ($reason === 'lease_expired') {
            $response = ['task_id' => $taskId, 'workflow_task_attempt' => 1, 'task_status' => 'leased',
                'lease_owner' => 'worker-1', 'reason' => 'lease_expired'];

            return TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
        }
        if ($reason === 'run_timed_out') {
            return self::workflowTimeoutConflict($taskId);
        }
        if ($reason === 'run_closed') {
            return self::workflowRunClosedConflict($taskId);
        }

        $response = [
            'task_id' => $taskId,
            'workflow_task_attempt' => 1,
            'reason' => 'task_not_leased',
            'task_status' => $taskStatus,
        ];

        return TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }

    /** @param array<string, mixed> $overrides */
    private static function workflowTimeoutConflict(string $taskId, array $overrides = [], int $status = 409): TransportException
    {
        $response = array_replace([
            'task_id' => $taskId,
            'workflow_task_attempt' => 1,
            'outcome' => 'completed',
            'recorded' => false,
            'run_id' => $taskId.'-run',
            'run_status' => 'failed',
            'created_task_ids' => [],
            'reason' => 'run_timed_out',
        ], $overrides);

        return TransportException::fromResponse($status, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }

    private static function activityRunClosedConflict(string $taskId): TransportException
    {
        $response = [
            'task_id' => $taskId,
            'activity_attempt_id' => $taskId.'-attempt',
            'error' => 'Activity outcome ignored because the workflow run is already closed.',
            'reason' => 'run_terminated',
            'task_status' => 'cancelled',
            'can_continue' => false,
        ];

        return TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }

    /** The Server's reply to a late outcome of an activity its run closed without (Workflow #1117). */
    private static function activityRunClosedRefusal(string $taskId, string $outcome, ?string $activityStatus): TransportException
    {
        $response = [
            'task_id' => $taskId,
            'activity_attempt_id' => $taskId.'-attempt',
            'outcome' => $outcome,
            'recorded' => false,
            'reason' => 'run_closed',
            'next_task_id' => null,
        ];
        if ($activityStatus !== null) {
            $response['activity_status'] = $activityStatus;
        }

        return TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }

    private static function queryTimedOutConflict(string $taskId): TransportException
    {
        $response = [
            'query_task_id' => $taskId,
            'outcome' => 'rejected',
            'reason' => 'query_task_timed_out',
            'error' => 'Query task timed out before completion.',
        ];

        return TransportException::fromResponse(409, $response, json_encode($response, JSON_THROW_ON_ERROR));
    }
}
