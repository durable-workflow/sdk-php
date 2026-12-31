<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Tests\Support\CooperativeWorkerTransport;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowClaimAborted;
use DurableWorkflow\Worker\WorkflowContext;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class CooperativeCancellationWorkerTest extends TestCase
{
    private string $directory;

    protected function setUp(): void
    {
        if (!\DurableWorkflow\Worker\CooperativeActivityExecutor::available()) {
            self::markTestSkipped('Cooperative worker execution requires Unix process control.');
        }
        $this->directory = sys_get_temp_dir().'/dw-cooperative-worker-'.bin2hex(random_bytes(8));
        self::assertTrue(mkdir($this->directory, 0700));
    }

    protected function tearDown(): void
    {
        if (isset($this->directory)) {
            foreach (glob($this->directory.'/*') ?: [] as $file) { unlink($file); }
            rmdir($this->directory);
        }
    }

    #[DataProvider('cancelledEndingProvider')]
    public function testOnlyTheRunsOwnCancellationIsNoErrorInTheLog(bool $requested, \Throwable $ending, string $level): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = $requested;
        if (!$requested) {
            $transport->history = [$transport->history[0]];
        }
        $logger = new class () extends \Psr\Log\AbstractLogger {
            /** @var list<string> */
            public array $failures = [];

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                if ((string) $message === 'worker.handler_failed') {
                    $this->failures[] = (string) $level;
                }
            }
        };
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            logger: $logger, activityProcesses: true, clock: static fn (): float => 1790812800.0);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use ($requested, $ending): string {
            try {
                if ($requested) {
                    $context->sleep(10);
                }
            } catch (\DurableWorkflow\Exception\WorkflowCancelled $cancelled) {
                throw $ending instanceof \DurableWorkflow\Exception\WorkflowCancelled ? $cancelled : $ending;
            }
            throw $ending;
        });
        self::assertTrue($worker->tick(0));
        self::assertSame(['fail_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame([$level], $logger->failures);
    }

    public static function cancelledEndingProvider(): iterable
    {
        yield 'the cancellation, passed on' => [true, new \DurableWorkflow\Exception\WorkflowCancelled(), 'info'];
        yield 'an error during the cleanup' => [true, new CooperativeBusinessFailure('cleanup failed'), 'error'];
        yield 'no request for this run' => [false, new \DurableWorkflow\Exception\WorkflowCancelled('own'), 'error'];
    }

    #[DataProvider('deliveryReplyProvider')]
    public function testDeliveryRequiresCanonicalHistoryBeforeCleanup(string $reply): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->deliveryReply = $reply;
        $seen = null;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use (&$seen): string {
            try {
                $context->sleep(10);
            } catch (\DurableWorkflow\Exception\WorkflowCancelled $error) {
                $seen = $error->requestId;
                $context->cancellationShield(static fn () => $context->activity('cleanup'));
            }
            return 'done';
        });
        self::assertTrue($worker->tick(0));
        self::assertSame('request-1', $seen);
        self::assertSame(['schedule_activity'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame('cleanup', $transport->completions[0]['commands'][0]['activity_type']);
        self::assertSame([], $transport->failures);
        self::assertSame(1, count($transport->deliveries));
        self::assertSame(['lease_owner' => 'worker-1', 'workflow_task_attempt' => 3,
            'request_id' => 'request-1', 'sequence' => 1, 'call_kind' => 'timer', 'sequence_span' => 1], $transport->deliveries[0]);
        self::assertSame(['opaque-start', 'opaque-start'], array_column($transport->historyRequests, 'next_history_page_token'));
        foreach ([...$transport->historyRequests, ...$transport->deliveries, ...$transport->completions] as $body) {
            self::assertSame('worker-1', $body['lease_owner']);
            self::assertSame(3, $body['workflow_task_attempt']);
        }
    }

    /**
     * #269 witness: a claim that replays twice (refresh for the cancellation,
     * delivery, refresh again) reports each pass's exact refreshed input, so a
     * qualifier can refuse the attempt as ambiguous; the accepted report
     * follows the returned completion with the same commands.
     */
    public function testTheDeliveredHistoryObserverReportsEveryReplayPass(): void
    {
        $transport = new CooperativeWorkerTransport();
        $seen = [];
        $worker = $this->worker($transport);
        $worker->observeDeliveredWorkflowHistory(static function (string $kind, string $taskId, int $attempt, array $items) use (&$seen): void {
            $seen[] = [$kind, $taskId, $attempt, $items];
        });
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try {
                $context->sleep(10);
            } catch (\DurableWorkflow\Exception\WorkflowCancelled) {
                $context->cancellationShield(static fn () => $context->activity('cleanup'));
            }

            return 'done';
        });

        self::assertTrue($worker->tick(0));

        self::assertSame(['history', 'history', 'completion', 'accepted'], array_column($seen, 0));
        foreach ($seen as [, $taskId, $attempt]) {
            self::assertSame(['task-1', 3], [$taskId, $attempt]);
        }
        // The poll carried only WorkflowStarted; each pass reports its own refreshed input.
        self::assertSame(['WorkflowStarted', 'CooperativeCancellationRequested'], array_column($seen[0][3], 'event_type'),
            'the first pass replays the history refreshed for the cancellation');
        self::assertSame(['WorkflowStarted', 'CooperativeCancellationRequested', 'CooperativeCancellationDelivered'],
            array_column($seen[1][3], 'event_type'), 'the second pass replays the history refreshed after delivery');
        self::assertSame($transport->completions[0]['commands'], $seen[2][3]);
        self::assertSame($seen[2][3], $seen[3][3]);
    }

    public function testAFailedCompletionIsNeverReportedAsAccepted(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $transport->onComplete = static function (): void {
            // A definitive refusal (not transient), so the completion is never retried.
            throw new \DurableWorkflow\Exception\ServerException('Completion refused.', 409, 'workflow_task_completion_rejected');
        };
        $kinds = [];
        $worker = $this->worker($transport);
        $worker->observeDeliveredWorkflowHistory(static function (string $kind) use (&$kinds): void {
            $kinds[] = $kind;
        });
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context): string => 'done');

        try {
            $worker->tick(0);
        } catch (\Throwable) {
            // The refused completion's handling is not under test; only the reports are.
        }

        self::assertContains('completion', $kinds);
        self::assertNotContains('accepted', $kinds);
    }

    public static function deliveryReplyProvider(): array
    {
        return [['accepted'], ['lost acknowledgment'], ['malformed acknowledgment']];
    }

    public function testCooperativeWorkerRegistersUsingOnlyItsWorkerCredential(): void
    {
        $transport = new CooperativeWorkerTransport();
        $client = new Client('https://server.example', transport: $transport,
            workerToken: 'worker-test');
        $worker = new Worker($client, 'queue', workerId: 'worker-1', activityProcesses: true,
            clock: static fn (): float => 1790812800.0,
            diagnosticListener: static function (string $event, array $details) use (&$worker): void {
                if ($event === 'worker.registered') {
                    $worker->requestShutdown();
                }
            });
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context): string => 'done');

        $worker->run(0);
        self::assertSame('https://server.example/api/cluster/info', $transport->requests[0]['uri']);
        self::assertNotEmpty(array_filter($transport->requests,
            static fn (array $request): bool => str_ends_with($request['uri'], '/worker/register')));
        $registration = array_values(array_filter($transport->requests,
            static fn (array $request): bool => str_ends_with($request['uri'], '/worker/register')))[0]['body'];
        self::assertContains('cooperative_cancellation', $registration['capabilities']);
        self::assertContains('nexus_cooperative_cancellation', $registration['capabilities']);
        self::assertSame(['workflow_run'], $registration['capability_manifest']['nexus_cooperative_cancellation']['binding_kinds']);
        foreach ($transport->requests as $request) {
            self::assertSame('Bearer worker-test', $request['headers']['Authorization']);
        }
    }

    public function testCooperativeWorkerAdvertisesTimeoutCleanupVersionOne(): void
    {
        $transport = new CooperativeWorkerTransport();
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            activityProcesses: true, clock: static fn (): float => 1790812800.0,
            diagnosticListener: static function (string $event) use (&$worker): void {
                if ($event === 'worker.registered') {
                    $worker->requestShutdown();
                }
            });
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context): string => 'done');
        $worker->run(0);
        $registration = array_values(array_filter($transport->requests,
            static fn (array $request): bool => str_ends_with($request['uri'], '/worker/register')))[0]['body'];
        self::assertContains('timeout_cleanup', $registration['capabilities']);
        self::assertSame(['supported' => true, 'minimum_protocol_version' => '1.20', 'version' => 1],
            $registration['capability_manifest']['timeout_cleanup']);
    }

    /** @return array<string, array{\Closure(WorkflowContext): mixed, ?string, string, ?array<string, string>}> */
    public static function timeoutCleanupOutcomeProvider(): array
    {
        $marker = ['interruption' => 'timeout_cleanup'];
        $timeout = \DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested::class;
        $cancelled = \DurableWorkflow\Exception\WorkflowCancelled::class;
        $asked = ['interruption' => 'cancellation'];

        return [
            'uncaught interruption' => [static fn (WorkflowContext $context): mixed => $context->sleep(10),
                'timeout', $timeout, $marker],
            'rethrown after compensation' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interrupted) {
                    throw $interrupted;
                }
            }, 'timeout', $timeout, $marker],
            'compensation failure' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled) {
                    throw new CooperativeBusinessFailure('Compensation failed.');
                }
            }, 'timeout', CooperativeBusinessFailure::class, null],
            'wrapped interruption' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interrupted) {
                    throw new CooperativeBusinessFailure('Wrapped.', previous: $interrupted);
                }
            }, 'timeout', CooperativeBusinessFailure::class, null],
            'raised again by throwIfCancellationRequested' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled) {
                    $context->throwIfCancellationRequested();

                    return 'unreachable';
                }
            }, 'timeout', $timeout, $marker],
            'constructed with the delivered context' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interrupted) {
                    throw new \DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested(
                        requestId: $interrupted->requestId, context: $interrupted->context);
                }
            }, 'timeout', $timeout, null],
            'ordinary cancellation' => [static fn (WorkflowContext $context): mixed => $context->sleep(10),
                null, $cancelled, $asked],
            'explicit cancellation cause' => [static fn (WorkflowContext $context): mixed => $context->sleep(10),
                'cancellation', $cancelled, $asked],
            'cancellation that the workflow throws again' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interrupted) {
                    throw $interrupted;
                }
            }, null, $cancelled, $asked],
            'cleanup after a cancellation fails' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interrupted) {
                    throw new CooperativeBusinessFailure('The refund failed.', previous: $interrupted);
                }
            }, null, CooperativeBusinessFailure::class, null],
            'an error of its own that looks like the cancellation' => [static function (WorkflowContext $context): mixed {
                try {
                    return $context->sleep(10);
                } catch (\DurableWorkflow\Exception\WorkflowCancelled $interrupted) {
                    throw new \DurableWorkflow\Exception\WorkflowCancelled('The refund failed.', previous: $interrupted);
                }
            }, null, $cancelled, null],
        ];
    }

    #[DataProvider('timeoutCleanupOutcomeProvider')]
    public function testOnlyAnUncaughtInterruptionCarriesThePortableMarker(
        \Closure $workflow,
        ?string $cause,
        string $exceptionType,
        ?array $failure,
    ): void {
        $transport = new CooperativeWorkerTransport();
        $transport->useCancellationContext($cause);
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', $workflow);
        self::assertTrue($worker->tick(0));
        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->deliveries);
        $commands = $transport->completions[0]['commands'];
        self::assertSame(['fail_workflow'], array_column($commands, 'type'));
        self::assertSame($exceptionType, $commands[0]['exception_type']);
        self::assertSame($failure, $commands[0]['failure'] ?? null);
    }

    public function testCleanupThatReturnsSendsAnOrdinaryCompletion(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->useCancellationContext('timeout');
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try {
                $context->sleep(10);
            } catch (\DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested) {
                return 'compensated';
            }

            return 'finished';
        });
        self::assertTrue($worker->tick(0));
        $commands = $transport->completions[0]['commands'];
        self::assertSame(['complete_workflow'], array_column($commands, 'type'));
        self::assertArrayNotHasKey('failure', $commands[0]);
    }

    public function testAWorkflowsOwnTimeoutErrorIsNotTheMarker(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1',
            clock: static fn (): float => 1790812800.0);
        $snapshot = CooperativeWorkerTransport::cancellationContext('timeout');
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use ($snapshot): never {
            throw new \DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested(requestId: 'request-1',
                context: \DurableWorkflow\Worker\CancellationContext::fromArray($snapshot));
        });
        self::assertTrue($worker->tick(0));
        $commands = $transport->completions[0]['commands'];
        self::assertSame(['fail_workflow'], array_column($commands, 'type'));
        self::assertArrayNotHasKey('failure', $commands[0]);
    }

    #[DataProvider('cancellationPolicyProvider')]
    public function testADefaultWorkerSendsEveryCancellationPolicy(\DurableWorkflow\Worker\CancellationPolicy $policy): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1');
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->all([
            $context->deferActivity('work', [], ['cancellation_policy' => $policy, 'schedule_to_close_timeout' => 60]),
            $context->deferChildWorkflow('child', [], ['cancellation_policy' => $policy]),
        ]));

        self::assertTrue($worker->tick(0));
        self::assertSame([], $transport->failures);
        self::assertSame([$policy->value, $policy->value], array_column($transport->completions[0]['commands'], 'cancellation_policy'));
    }

    public static function cancellationPolicyProvider(): iterable
    {
        foreach (\DurableWorkflow\Worker\CancellationPolicy::cases() as $policy) {
            yield $policy->value => [$policy];
        }
    }


    public function testCapableWorkerTransmitsBothTypedChildPolicies(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->childWorkflow('python.child', [], [
            'parent_close_policy' => \DurableWorkflow\Worker\ParentClosePolicy::RequestCancellation,
            'cancellation_policy' => \DurableWorkflow\Worker\CancellationPolicy::WaitCancellationCompleted,
        ]));

        self::assertTrue($worker->tick(0));
        self::assertSame([], $transport->failures);
        self::assertSame('request_cancellation', $transport->completions[0]['commands'][0]['parent_close_policy']);
        self::assertSame('wait_cancellation_completed', $transport->completions[0]['commands'][0]['cancellation_policy']);
    }

    #[DataProvider('childPolicyProvider')]
    public function testADefaultWorkerSendsEveryChildPolicy(\DurableWorkflow\Worker\ParentClosePolicy $policy): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue', workerId: 'worker-1');
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->childWorkflow('child', [], [
            'parent_close_policy' => $policy,
            'cancellation_policy' => \DurableWorkflow\Worker\CancellationPolicy::Abandon,
        ]));

        self::assertTrue($worker->tick(0));
        self::assertSame([], $transport->failures);
        self::assertSame($policy->value, $transport->completions[0]['commands'][0]['parent_close_policy']);
    }

    public static function childPolicyProvider(): iterable
    {
        foreach ([\DurableWorkflow\Worker\ParentClosePolicy::Abandon, \DurableWorkflow\Worker\ParentClosePolicy::RequestCancellation, \DurableWorkflow\Worker\ParentClosePolicy::Terminate] as $policy) {
            yield [$policy];
        }
    }

    public function testPendingChildReleasesTheWorkerAndCleanupReplaysOnANewClaim(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->stopAuxiliaryPolls = false;
        $transport->pendingDeliveries = 1;
        $parentHistory = $transport->history;
        $seen = null;
        $worker = new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'worker-1', activityProcesses: true,
            clock: static fn (): float => 1790812800.0);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use (&$seen): string {
            try { $context->childWorkflow('child'); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled $error) { $seen = $error->requestId; }
            return 'cleanup complete';
        });
        $worker->registerWorkflow('child', static fn (WorkflowContext $context): string => 'child complete');
        $worker->tick(0);

        self::assertNull($seen);
        self::assertCount(1, $transport->deliveries);
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->completions);
        self::assertSame(['opaque-start'], array_column($transport->historyRequests, 'next_history_page_token'));

        $transport->workflowType = 'child';
        $transport->taskId = 'child-task';
        $transport->requestVisible = false;
        $transport->history = [$parentHistory[0]];
        $worker->tick(0);
        self::assertNull($seen);
        self::assertCount(1, $transport->completions);
        self::assertSame('complete_workflow', $transport->completions[0]['commands'][0]['type']);

        $transport->workflowType = 'cancel';
        $transport->taskId = 'parent-resume-task';
        $transport->workflowTaskAttempt = 1;
        $transport->requestVisible = true;
        $transport->history = $parentHistory;
        $worker->tick(0);
        self::assertSame('request-1', $seen);
        self::assertCount(2, $transport->deliveries);
        self::assertCount(2, $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame(1, $transport->deliveries[1]['workflow_task_attempt']);
        foreach ($transport->deliveries as $body) {
            self::assertSame('request-1', $body['request_id']);
            self::assertSame('child', $body['call_kind']);
        }
        self::assertSame('2026-10-01T00:01:00Z', $transport->observation['cleanup_deadline_at']);
    }

    public function testExpiredChildWaitDoesNotRequestDeliveryOrPublishCleanupOrFailure(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->pendingDeliveries = 100;
        $seen = false;
        $worker = new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'worker-1', activityProcesses: true,
            clock: static fn (): float => 1790812861.0);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use (&$seen): void {
            try { $context->childWorkflow('child'); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled) { $seen = true; }
        });
        $worker->tick(0);
        self::assertFalse($seen);
        self::assertSame([], $transport->deliveries);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame('2026-10-01T00:01:00Z', $transport->observation['cleanup_deadline_at']);
    }

    #[DataProvider('cleanupTerminalFenceProvider')]
    public function testPendingChildHonorsTerminalClaimFenceWithoutSuppressingMismatchedDiagnostics(bool $matchingTask): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->pendingDeliveries = 100;
        $transport->onDelivery = static function () use ($matchingTask): void {
            throw new \DurableWorkflow\Exception\ServerException('Workflow run is already closed.', 409, 'run_closed', [
                'task_id' => $matchingTask ? 'task-1' : 'different-task',
                'can_continue' => false, 'task_status' => 'cancelled',
            ]);
        };
        $worker = $this->worker($transport);
        $seen = false;
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use (&$seen): void {
            try { $context->childWorkflow('child'); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled) { $seen = true; }
        });
        $worker->tick(0);
        self::assertFalse($seen);
        self::assertCount(1, $transport->deliveries);
        self::assertSame([], $transport->completions);
        self::assertCount($matchingTask ? 0 : 1, $transport->failures);
    }

    public function testCanonicalRefreshPreservesAcceptedStartBeforeWorkflowStarted(): void
    {
        $transport = new CooperativeWorkerTransport();
        array_unshift($transport->history, ['event_type' => 'StartAccepted', 'payload' => []]);
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try { $context->sleep(10); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled $error) { return (string) $error->requestId; }
            return 'done';
        });
        $worker->tick(0);
        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->deliveries);
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
    }

    public function testObservedRequestRefreshesBothCanonicalPages(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->paginate = true;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try { $context->sleep(10); } catch (\DurableWorkflow\Exception\WorkflowCancelled) { return 'cancelled'; }
            return 'done';
        });
        $worker->tick(0);
        self::assertSame(['opaque-start', 'opaque-next', 'opaque-start', 'opaque-next'],
            array_column($transport->historyRequests, 'next_history_page_token'));
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
    }

    #[DataProvider('unprovenDeliveryProvider')]
    public function testUnprovenDeliveryDoesNotRunCleanupOrFailWorkflow(string $reply): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->deliveryReply = $reply;
        $caught = false;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use (&$caught): void {
            try { $context->sleep(10); } catch (\DurableWorkflow\Exception\WorkflowCancelled) { $caught = true; }
        });
        $worker->tick(0);
        self::assertFalse($caught);
        self::assertSame([], $transport->completions);
        self::assertSame(WorkflowClaimAborted::class, $transport->failures[0]['failure']['type']);
    }

    public static function unprovenDeliveryProvider(): array
    {
        return [['not committed'], ['lost uncommitted acknowledgment']];
    }

    #[DataProvider('invalidRefreshProvider')]
    public function testMalformedCanonicalRefreshFailsClaimBeforeApplicationCode(string $fault): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->refreshFault = $fault;
        $called = false;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context) use (&$called): void { $called = true; });
        $worker->tick(0);
        self::assertFalse($called);
        self::assertSame([], $transport->deliveries);
        self::assertSame([], $transport->completions);
        self::assertSame(WorkflowClaimAborted::class, $transport->failures[0]['failure']['type']);
    }

    public static function invalidRefreshProvider(): array
    {
        return [['missing request'], ['missing start'], ['malformed page'], ['malformed event'], ['malformed token'], ['repeated token']];
    }

    #[\PHPUnit\Framework\Attributes\TestWith([true])]
    #[\PHPUnit\Framework\Attributes\TestWith([false])]
    public function testADefaultWorkerLetsACancelledWorkflowCleanUp(bool $bounded): void
    {
        $transport = new CooperativeWorkerTransport();
        // An application's own transport may not be able to cut a request off.
        $plain = new class($transport) implements \DurableWorkflow\Transport\Transport {
            public function __construct(private readonly CooperativeWorkerTransport $inner) {}
            public function send(string $method, string $uri, array $headers, ?array $body = null): ?array
            {
                return $this->inner->send($method, $uri, $headers, $body);
            }
        };
        $worker = new Worker(new Client('https://server.example', transport: $bounded ? $transport : $plain), 'queue', workerId: 'worker-1',
            clock: static fn (): float => 1790812800.0);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): void {
            try {
                $context->sleep(10);
            } catch (\DurableWorkflow\Exception\WorkflowCancelled $cancelled) {
                $context->cancellationShield(static fn (): mixed => $context->activity('cleanup'));
                throw $cancelled;
            }
        });
        $worker->tick(0);
        self::assertSame([], $transport->failures);
        self::assertCount(1, $transport->deliveries);
        self::assertSame(['cleanup'], array_column($transport->completions[0]['commands'], 'activity_type'));
    }

    #[DataProvider('changedObservationProvider')]
    public function testChangedHeartbeatCannotReplaceClaimObservation(string $field, string $value): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($field, $value): void {
            $transport->observation[$field] = $value;
        };
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->sleep(10));
        $worker->tick(0);
        self::assertSame([], $transport->deliveries);
        self::assertSame([], $transport->completions);
        self::assertSame(WorkflowClaimAborted::class, $transport->failures[0]['failure']['type']);
    }

    public static function changedObservationProvider(): array
    {
        return [['request_id', 'replacement'], ['requested_at', '2026-10-01T00:00:01Z'],
            ['cleanup_deadline_at', '2026-10-01T00:02:00Z']];
    }

    public function testLostLocalLeaseDiscardsResultWithoutFailingWorkflow(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($entered): void {
            if (is_file($entered)) { $transport->renewed = false; }
        };
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->localActivity('effect'));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return 'too late';
        });
        $started = microtime(true);
        $worker->tick(0);
        self::assertLessThan(3, microtime(true) - $started);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->deliveries);
        self::assertSame(WorkflowClaimAborted::class, $transport->failures[0]['failure']['type']);
    }

    public function testAnActivityStoppedAtItsHeartbeatGetsTheCancellationAtItsCall(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $entered = $this->directory.'/entered';
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($entered): void {
            if (is_file($entered) && !$transport->requestVisible) { $transport->makeRequestVisible(); }
        };
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): void {
            try { $context->localActivity('effect'); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled) { $context->activity('cleanup'); }
        });
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): \stdClass {
            file_put_contents($entered, 'entered', FILE_APPEND);
            $context->heartbeat();
            return new \stdClass();
        });
        $worker->tick(0);
        self::assertSame('entered', file_get_contents($entered));
        self::assertSame('local_activity', $transport->deliveries[0]['call_kind']);
        self::assertSame(1, $transport->deliveries[0]['sequence']);
        self::assertSame(['schedule_activity'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame('cleanup', $transport->completions[0]['commands'][0]['activity_type']);
        self::assertSame([], $transport->failures);
    }

    /** The request arrives while the first activity runs. It still ends by itself, so the second is cancelled. */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testALocalActivityThatEndsByItselfKeepsItsOutcome(bool $processes): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $ran = $this->directory.'/ran';
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($ran, $processes): void {
            // With processes, the request arrives when the activity's process has ended.
            if (is_file($ran) && !$transport->requestVisible && (!$processes || !posix_kill((int) file_get_contents($ran), 0))) {
                $transport->makeRequestVisible();
            }
        };
        $worker = $this->worker($transport, activityProcesses: $processes);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): void {
            $context->localActivity('first');
            $context->localActivity('second');
        });
        $worker->registerActivity('first', static function (ActivityContext $context) use ($ran, $processes): string {
            file_put_contents($ran, (string) getmypid());
            if (!$processes) {
                try { $context->heartbeat(); } catch (\Throwable) {}
            }
            usleep(1_100_000); // The worker asks at most once a second.
            return 'done anyway';
        });
        $second = $this->directory.'/second';
        $worker->registerActivity('second', static function (ActivityContext $context) use ($second): void { touch($second); });
        $worker->tick(0);
        self::assertTrue($transport->requestVisible);
        self::assertFileDoesNotExist($second);
        $commands = $transport->completions[0]['commands'];
        self::assertSame(['record_local_activity'], array_column($commands, 'type'));
        self::assertSame(['first', 'completed'], [$commands[0]['activity_type'], $commands[0]['outcome']]);
        self::assertSame([], $transport->deliveries);
        self::assertSame([], $transport->failures);
    }

    public function testEarlierLocalReportCommitsBeforeLaterCallDelivery(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $entered = $this->directory.'/second-entered';
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($entered): void {
            if (is_file($entered) && !$transport->requestVisible) { $transport->makeRequestVisible(); }
        };
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): void {
            $context->localActivity('first');
            $context->localActivity('second');
        });
        $worker->registerActivity('first', static fn (ActivityContext $context) => 'committed first');
        $worker->registerActivity('second', static function (ActivityContext $context) use ($entered): void {
            file_put_contents($entered, 'entered');
            $context->heartbeat();
        });
        $worker->tick(0);
        self::assertSame(['record_local_activity'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame('first', $transport->completions[0]['commands'][0]['activity_type']);
        self::assertSame([], $transport->deliveries);
        self::assertSame([], $transport->failures);
    }

    public function testDeliveredRequestAllowsShieldedLocalCleanupWithOriginalIdentity(): void
    {
        $transport = new CooperativeWorkerTransport();
        $worker = $this->worker($transport);
        $entered = $this->directory.'/cleanup-entered';
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try { $context->sleep(10); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled $error) {
                $context->cancellationShield(static function () use ($context): void {
                    $context->throwIfCancellationRequested();
                    $context->localActivity('cleanup');
                });
                return (string) $error->requestId;
            }
            return 'done';
        });
        $worker->registerActivity('cleanup', static function (ActivityContext $context) use ($entered): string {
            file_put_contents($entered, 'entered', FILE_APPEND);
            $context->heartbeat();
            return 'cleaned';
        });
        $worker->tick(0);
        self::assertSame('entered', file_get_contents($entered));
        self::assertSame(['record_local_activity', 'complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame([], $transport->failures);
    }

    public function testShutdownDuringLocalCallbackAbandonsClaimWithoutRecordingResult(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        // A stopping worker finishes the callback, unless its time to stop is over (sdk-php#831).
        $worker = $this->worker($transport, shutdownTimeoutSeconds: 0.5);
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $transport->onHeartbeat = static function () use ($entered, $worker): void {
            if (is_file($entered)) { $worker->requestShutdown(); }
        };
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->localActivity('effect'));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered, $late): \stdClass {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return new \stdClass();
        });
        $worker->tick(0);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->deliveries);
    }

    public function testBlockingLocalCallbackObservesRequestWithoutUserHeartbeat(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($entered): void {
            if (is_file($entered) && !$transport->requestVisible) { $transport->makeRequestVisible(); }
        };
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try { $context->localActivity('effect'); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled $error) { return (string) $error->requestId; }
            return 'not cancelled';
        });
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered, $late): \stdClass {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return new \stdClass();
        });
        $started = microtime(true);
        $worker->tick(0);
        self::assertLessThan(3, microtime(true) - $started);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame('request-1', (new \DurableWorkflow\Codec\AvroPayloadCodec())->decodeEnvelope(
            $transport->completions[0]['commands'][0]['result']));
        self::assertCount(1, $transport->deliveries);
        self::assertSame('local_activity', $transport->deliveries[0]['call_kind']);
        self::assertSame([], $transport->failures);
    }

    /** The shield holds the cancellation back, so there is nothing to deliver before the local activity. */
    public function testAShieldedLocalActivityRunsWhileTheCancellationWaits(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->stopAuxiliaryPolls = false;
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context): mixed =>
            $context->cancellationShield(static fn (): mixed => $context->localActivity('book')));
        $worker->registerActivity('book', static fn (ActivityContext $context): string => 'booked');
        $worker->tick(0);
        self::assertSame([], $transport->failures);
        self::assertSame([], $transport->deliveries);
        self::assertSame(['record_local_activity', 'complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
    }

    public function testOriginalCleanupDeadlineStopsShieldedBlockedCallback(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->stopAuxiliaryPolls = false;
        $entered = $this->directory.'/cleanup-entered';
        $late = $this->directory.'/late';
        $now = 1790812800.0;
        $transport->onHeartbeat = static function () use ($entered, &$now): void {
            if (is_file($entered)) { $now = 1790812861.0; }
        };
        $worker = $this->worker($transport, static function () use (&$now): float { return $now; });
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): void {
            try { $context->sleep(10); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled) {
                $context->cancellationShield(static fn () => $context->localActivity('cleanup'));
            }
        });
        $worker->registerActivity('cleanup', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return 'too late';
        });
        $worker->tick(0);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertCount(1, $transport->deliveries);
        self::assertSame([], $transport->completions);
        self::assertSame([], $transport->failures);

        // A revoked claim must leave the worker available for unrelated work.
        $transport->onHeartbeat = null;
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker->registerWorkflow('next', static fn (WorkflowContext $context): string => 'next workflow');
        $transport->workflowType = 'next';
        self::assertTrue($worker->tick(0));
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        self::assertSame([], $transport->failures);
    }

    #[DataProvider('cleanupTerminalFenceProvider')]
    public function testTerminalFenceStopsCleanupWithoutPublishingFailureAndKeepsWorkerUsable(bool $matchingTask): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->stopAuxiliaryPolls = false;
        $entered = $this->directory.'/cleanup-entered';
        $late = $this->directory.'/late';
        $transport->onHeartbeat = static function () use ($entered, $matchingTask): void {
            if (is_file($entered)) {
                throw new \DurableWorkflow\Exception\ServerException('Workflow run is already closed.', 409, 'run_closed', [
                    'task_id' => $matchingTask ? 'task-1' : 'different-task',
                    'can_continue' => false, 'task_status' => 'cancelled',
                ]);
            }
        };
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): void {
            try { $context->sleep(10); }
            catch (\DurableWorkflow\Exception\WorkflowCancelled) {
                $context->cancellationShield(static fn () => $context->localActivity('cleanup'));
            }
        });
        $worker->registerActivity('cleanup', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return 'too late';
        });
        $worker->tick(0);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertSame([], $transport->completions);
        if ($matchingTask) {
            self::assertSame([], $transport->failures);
        } else {
            self::assertSame(WorkflowClaimAborted::class, $transport->failures[0]['failure']['type']);
        }

        $transport->onHeartbeat = null;
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $transport->workflowType = 'next';
        $worker->registerWorkflow('next', static fn (WorkflowContext $context): string => 'next workflow');
        self::assertTrue($worker->tick(0));
        self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
    }

    public static function cleanupTerminalFenceProvider(): array
    {
        return [[true], [false]];
    }

    #[DataProvider('isolatedFailureProvider')]
    public function testIsolatedLocalFailureKeepsItsPublishedClassification(string $kind, string $type,
        string $outcome, bool $nonRetryable): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = $this->worker($transport);
        $entered = $this->directory.'/entered';
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->localActivity('effect', [], [
            'retry_policy' => ['max_attempts' => 3, 'non_retryable_error_types' => [CooperativeBusinessFailure::class]],
        ]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($kind, $entered): mixed {
            file_put_contents($entered, 'call', FILE_APPEND);
            return match ($kind) {
                'business' => throw new CooperativeBusinessFailure('business failure'),
                'cancelled' => throw new \DurableWorkflow\Exception\ActivityCancelled('cancelled'),
                'timeout' => throw new \DurableWorkflow\Exception\LocalActivityTimedOut('heartbeat', 'timed out'),
                'invalid utf8' => throw new \RuntimeException("invalid\xFF"),
                'unencodable' => new \stdClass(),
            };
        });
        $worker->tick(0);
        $report = $transport->completions[0]['commands'][0];
        self::assertSame('record_local_activity', $report['type']);
        self::assertSame($type, $report['exception_type']);
        self::assertSame($outcome, $report['outcome']);
        self::assertSame($nonRetryable, $report['non_retryable']);
        self::assertCount($nonRetryable ? 1 : 3, $report['attempts']);
        self::assertSame(str_repeat('call', $nonRetryable ? 1 : 3), file_get_contents($entered));
        if ($kind === 'timeout') { self::assertSame('heartbeat', $report['timeout_kind']); }
        self::assertSame([], $transport->failures);
    }

    public static function isolatedFailureProvider(): array
    {
        return [
            ['business', CooperativeBusinessFailure::class, 'failed', true],
            ['cancelled', \DurableWorkflow\Exception\ActivityCancelled::class, 'cancelled', true],
            ['timeout', \DurableWorkflow\Exception\LocalActivityTimedOut::class, 'timed_out', false],
            ['invalid utf8', \DurableWorkflow\Exception\InvalidLocalActivityReport::class, 'failed', true],
            ['unencodable', \DurableWorkflow\Exception\ActivityCodecError::FAILURE_TYPE, 'failed', true],
        ];
    }

    public function testLeaseRenewalsDoNotCountAsUserProgressForHeartbeatTimeout(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = $this->worker($transport, static fn (): float => microtime(true));
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->localActivity('effect', [], [
            'heartbeat_timeout' => 1,
        ]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return 'late';
        });
        $worker->tick(0);
        $report = $transport->completions[0]['commands'][0];
        self::assertSame('timed_out', $report['outcome']);
        self::assertSame('heartbeat', $report['timeout_kind']);
        self::assertSame([], $report['attempts'][0]['heartbeats']);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
        self::assertGreaterThan(1, $transport->heartbeatCount);
    }

    #[DataProvider('executionTimeoutProvider')]
    public function testExecutionTimeoutStopsTheActiveProcess(string $option, string $kind): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $entered = $this->directory.'/entered';
        $late = $this->directory.'/late';
        $now = 1790812800.0;
        $transport->onHeartbeat = static function () use ($entered, &$now): void {
            if (is_file($entered)) { $now = 1790812802.0; }
        };
        $worker = $this->worker($transport, static function () use (&$now): float { return $now; });
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->localActivity('effect', [], [$option => 1]));
        $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered, $late): string {
            file_put_contents($entered, 'entered');
            sleep(60);
            file_put_contents($late, 'late');
            return 'late';
        });
        $worker->tick(0);
        $report = $transport->completions[0]['commands'][0];
        self::assertSame('timed_out', $report['outcome']);
        self::assertSame($kind, $report['timeout_kind']);
        self::assertFileExists($entered);
        self::assertFileDoesNotExist($late);
    }

    public static function executionTimeoutProvider(): array
    {
        return [['start_to_close_timeout', 'start_to_close'], ['schedule_to_close_timeout', 'schedule_to_close']];
    }

    public function testCallbackStorageRefusalAbandonsClaimWithoutApplicationFailure(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $worker = $this->worker($transport);
        $worker->registerWorkflow('cancel', static fn (WorkflowContext $context) => $context->localActivity('effect'));
        $worker->registerActivity('effect', static function (ActivityContext $context): never {
            throw new \DurableWorkflow\Exception\ServerException('storage fenced', 503, 'storage_pressure', [
                'reason' => 'storage_pressure', 'retryable' => true, 'retry_after_seconds' => 1,
                'storage_state' => 'fenced', 'request_admitted' => false,
            ]);
        });
        $worker->tick(0);
        self::assertSame([], $transport->completions);
        self::assertSame(WorkflowClaimAborted::class, $transport->failures[0]['failure']['type']);
    }

    public function testCancellationDuringRetryBackoffStopsFurtherAttempts(): void
    {
        $transport = new CooperativeWorkerTransport();
        $transport->requestVisible = false;
        $transport->history = [$transport->history[0]];
        $entered = $this->directory.'/entered';
        $requested = $this->directory.'/requested';
        $transport->onHeartbeat = static function (CooperativeWorkerTransport $transport) use ($requested): void {
            if (is_file($requested) && !$transport->requestVisible) { $transport->makeRequestVisible(); }
        };
        $producer = pcntl_fork();
        self::assertNotSame(-1, $producer);
        if ($producer === 0) {
            $deadline = microtime(true) + 5;
            while (!is_file($entered) && microtime(true) < $deadline) { usleep(10_000); }
            usleep(200_000);
            file_put_contents($requested, 'requested');
            exit(0);
        }
        try {
            $worker = $this->worker($transport);
            $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
                try { $context->localActivity('effect', [], ['retry_policy' => ['max_attempts' => 2, 'backoff_seconds' => [5]]]); }
                catch (\DurableWorkflow\Exception\WorkflowCancelled $error) { return (string) $error->requestId; }
                return 'not cancelled';
            });
            $worker->registerActivity('effect', static function (ActivityContext $context) use ($entered): never {
                file_put_contents($entered, 'call', FILE_APPEND);
                throw new \RuntimeException('retry me');
            });
            $started = microtime(true);
            $worker->tick(0);
            self::assertLessThan(3, microtime(true) - $started);
            self::assertSame('call', file_get_contents($entered));
            self::assertCount(1, $transport->deliveries);
            self::assertSame(['complete_workflow'], array_column($transport->completions[0]['commands'], 'type'));
        } finally {
            if (pcntl_waitpid($producer, $status, WNOHANG) === 0) {
                posix_kill($producer, SIGKILL);
                pcntl_waitpid($producer, $status);
            }
        }
    }

    public function testCompletionLockPressureCannotRestartTheOriginalCleanupDeadline(): void
    {
        $transport = new CooperativeWorkerTransport();
        $now = 1790812859.5;
        $transport->onComplete = static function (CooperativeWorkerTransport $transport): void {
            $response = ['reason' => 'backend_lock_pressure', 'operation' => 'complete_workflow_task',
                'task_id' => $transport->taskId, 'workflow_task_attempt' => $transport->workflowTaskAttempt,
                'lease_owner' => 'worker-1', 'outcome' => 'deferred', 'recorded' => false,
                'retryable' => true, 'retry_after_seconds' => 1, 'backend' => ['driver' => 'sqlite', 'lock_pressure' => true]];
            throw TransportException::fromResponse(503, $response, json_encode($response, JSON_THROW_ON_ERROR));
        };
        $worker = new Worker(new Client('https://server.example', transport: $transport), 'queue',
            workerId: 'worker-1', activityProcesses: true,
            clock: static function () use (&$now): float { return $now; },
            sleeper: static function (int $microseconds) use (&$now): void { $now += $microseconds / 1000000; });
        $worker->registerWorkflow('cancel', static function (WorkflowContext $context): string {
            try { $context->timer(1); } catch (\DurableWorkflow\Exception\WorkflowCancelled) {}

            return 'cleanup';
        });
        self::assertTrue($worker->tick(0));
        self::assertCount(1, $transport->completions);
        self::assertSame([], $transport->failures);
        self::assertSame('2026-10-01T00:01:00Z', $transport->observation['cleanup_deadline_at']);
        self::assertGreaterThanOrEqual(1790812860.0, $now);
        self::assertLessThan(1790812860.7, $now);
    }

    private function worker(CooperativeWorkerTransport $transport, ?\Closure $clock = null, bool $activityProcesses = true, ?float $shutdownTimeoutSeconds = null): Worker
    {
        return new Worker(new Client('https://server.example', transport: $transport),
            'queue', workerId: 'worker-1', activityProcesses: $activityProcesses, shutdownTimeoutSeconds: $shutdownTimeoutSeconds,
            clock: $clock ?? static fn (): float => 1790812800.0);
    }
}

final class CooperativeBusinessFailure extends \RuntimeException {}
