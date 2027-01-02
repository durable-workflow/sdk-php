<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Worker\PreparedLocalActivityAttempt;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class PreparedLocalActivityAttemptTest extends TestCase
{
    public function test_admission_uses_backend_identity_and_keeps_the_original_claim(): void
    {
        $attempt = self::attempt();
        self::assertSame('backend-attempt', $attempt->attemptId);
        self::assertSame('sdk-nonce', $attempt->workerAttemptId);
        self::assertSame(4, $attempt->workflowTaskAttempt);
        self::assertSame(2, $attempt->attemptNumber);
        $attempt->validateObservation(self::control());
        $attempt->validateOutcome(self::outcome());
    }

    #[DataProvider('invalidPreparationProvider')]
    public function test_refused_or_malformed_admission_cannot_authorize_a_callback(array $changes): void
    {
        $this->expectException(InvalidArgumentException::class);
        self::attempt([...self::preparation(), ...$changes]);
    }

    public static function invalidPreparationProvider(): array
    {
        $cases = [];
        foreach ([
            'prepared' => false, 'duplicate' => 'false', 'reason' => 'stale_claim',
            'workflow_task_id' => 'other', 'workflow_task_attempt' => 5, 'lease_owner' => 'replacement',
            'worker_attempt_id' => 'other-nonce', 'attempt_number' => '2', 'activity_attempt_id' => '',
            'server_time' => 'tomorrow', 'lease_expires_at' => '2026-02-30T01:00:00Z',
        ] as $field => $value) {
            $cases[$field] = [[$field => $value]];
        }
        return $cases;
    }

    #[DataProvider('invalidControlProvider')]
    public function testAnAnswerAboutAnotherAttemptOrWithoutALeaseIsRefused(array $changes): void
    {
        $this->expectException(InvalidArgumentException::class);
        self::attempt()->validateObservation([...self::control(), ...$changes]);
    }

    public static function invalidControlProvider(): array
    {
        $cases = [];
        foreach ([
            'activity_attempt_id' => 'replacement-attempt', 'activity_execution_id' => 'other-execution',
            'workflow_task_attempt' => 5, 'workflow_task_id' => 'other-task', 'lease_owner' => 'replacement',
            'active' => 'true', 'server_time' => null, 'lease_expires_at' => null, 'workflow_lease_expires_at' => 'soon',
        ] as $field => $value) {
            $cases[$field] = [[$field => $value]];
        }
        return $cases;
    }

    /** The Server decides about them: a heartbeat whose answer was lost, another Server's clock, a limit that ends while the request is on its way. */
    #[DataProvider('newerAnswers')]
    public function testEachNewerAnswerCountsAsItIs(array $changes): void
    {
        self::attempt()->validateObservation([...self::control(), ...$changes]);
        self::attempt([...self::preparation(), ...$changes]);
        self::expectNotToPerformAssertions();
    }

    public static function newerAnswers(): array
    {
        return ['a later heartbeat limit' => [['heartbeat_deadline_at' => '2026-10-02T00:00:45Z']],
            'an earlier heartbeat limit' => [['heartbeat_deadline_at' => '2026-10-01T23:59:58Z']],
            'other limits' => [['start_to_close_deadline_at' => '2026-10-02T00:01:30Z', 'schedule_to_close_deadline_at' => null]],
            'after a limit' => [['server_time' => '2026-10-02T00:00:31Z', 'lease_expires_at' => '2026-10-02T00:00:41Z']],
            'not renewed' => [['renewed' => false]]];
    }

    public function test_a_fenced_attempt_can_report_stop_without_a_live_lease(): void
    {
        self::attempt()->validateObservation([...self::control(), 'active' => false, 'renewed' => false,
            'stop_required' => true, 'reason' => 'cancellation_requested', 'lease_expires_at' => null,
        ]);
        self::expectNotToPerformAssertions();
    }

    public function test_scope_stop_preserves_original_membership_identity_and_narrower_budget(): void
    {
        $attempt = self::scopeAttempt();
        $stop = self::scopeStop();
        $attempt->validateObservation($stop);
        $context = $attempt->scopedCancellation($stop);
        self::assertSame('inner', $attempt->cancellationScopeId);
        self::assertSame('inner-request', $context->requestId);
        self::assertSame('root-request', $context->rootContext->rootRequestId);
        self::assertSame('2026-10-04T00:00:20.123456Z', $context->deadline()->format('Y-m-d\TH:i:s.u\Z'));
        self::assertSame($context->toArray(), $attempt->scopedCancellation([
            ...$stop, 'reason' => 'cancellation_scope_deadline_expired', 'history_refresh_page_token' => 'later-cursor',
        ])->toArray());
        $this->expectException(InvalidArgumentException::class);
        $attempt->scopedCancellation([...$stop, 'cancellation_scope' => [
            ...$stop['cancellation_scope'], 'authority_deadline_at' => '2026-10-04T00:00:16.123456Z',
        ]]);
    }

    #[DataProvider('invalidScopeStopProvider')]
    public function test_scope_stop_requires_the_original_fence_and_authored_membership(array $changes, array $scopeChanges): void
    {
        $stop = self::scopeStop();
        $this->expectException(InvalidArgumentException::class);
        self::scopeAttempt()->scopedCancellation([
            ...$stop, 'cancellation_scope' => [...$stop['cancellation_scope'], ...$scopeChanges], ...$changes,
        ]);
    }

    public static function invalidScopeStopProvider(): array
    {
        $cases = [];
        foreach (['active' => true, 'renewed' => true, 'stop_required' => false, 'fenced' => false,
            'activity_attempt_id' => 'replacement', 'workflow_task_attempt' => 5, 'lease_owner' => 'replacement',
            'reason' => 'cancellation_requested', 'cancellation_request' => ['request_id' => 'root-request'],
            'cancellation_scope' => null, 'cancellation_history_event_id' => '', 'history_refresh_page_token' => null] as $field => $value) {
            $cases[$field] = [[$field => $value], []];
        }
        foreach (['schema' => 'unknown', 'workflow_run_id' => 'other-run', 'scope_id' => 'sibling',
            'request_id' => 'other-request', 'request_history_event_id' => '', 'cancellation' => [],
            'authority_deadline_at' => '2026-10-04T00:00:21.123456Z', 'extra_authority' => true] as $field => $value) {
            $cases['scope '.$field] = [[], [$field => $value]];
        }
        $cases['authority before request'] = [[], ['authority_deadline_at' => '2026-10-04T00:00:00.123456Z']];
        $cases['invalid authority timestamp'] = [[], ['authority_deadline_at' => 'tomorrow']];
        return $cases;
    }

    public function test_scope_stop_cannot_reassign_an_unscoped_admitted_callback(): void
    {
        $attempt = PreparedLocalActivityAttempt::fromPreparation(self::preparation(), 'task', 'root-run', 'original', 4, 'sdk-nonce');
        self::assertSame('root', $attempt->cancellationScopeId);
        $this->expectException(InvalidArgumentException::class);
        $attempt->scopedCancellation(self::scopeStop());
    }

    public function test_repeat_stop_cannot_replace_numeric_history_identities(): void
    {
        $stop = [...self::scopeStop(), 'cancellation_history_event_id' => '1'];
        $attempt = self::scopeAttempt();
        $attempt->scopedCancellation($stop);
        $this->expectException(InvalidArgumentException::class);
        $attempt->scopedCancellation([...$stop, 'cancellation_history_event_id' => '01']);
    }

    public function test_admission_refuses_an_empty_authored_scope(): void
    {
        $this->expectException(InvalidArgumentException::class);
        PreparedLocalActivityAttempt::fromPreparation(self::preparation(), 'task', 'run', 'original', 4, 'sdk-nonce', cancellationScopeId: ' ');
    }

    private static function scopeAttempt(): PreparedLocalActivityAttempt
    {
        return PreparedLocalActivityAttempt::fromPreparation(self::preparation(), 'task', 'root-run', 'original', 4, 'sdk-nonce', cancellationScopeId: 'inner');
    }

    private static function scopeStop(): array
    {
        $fixture = json_decode((string) file_get_contents(__DIR__.'/fixtures/scoped-run-cancellation-context.json'), true, flags: JSON_THROW_ON_ERROR);
        return [...self::control(), 'active' => false, 'renewed' => false, 'stop_required' => true,
            'reason' => 'cancellation_scope_requested', 'fenced' => true,
            'history_refresh_page_token' => 'canonical-cursor', 'cancellation_history_event_id' => 'original-fence',
            'cancellation_scope' => ['schema' => 'durable-workflow.activity-scope-cancellation/v1',
                'workflow_run_id' => 'root-run', 'scope_id' => 'inner', 'request_id' => 'inner-request',
                'request_history_event_id' => 'original-scope-request', 'cancellation' => $fixture['child']['scope_origin'],
                'authority_deadline_at' => '2026-10-04T00:00:15.123456Z']];
    }

    public function testOnlyARetryCanReleaseTheTask(): void
    {
        $retry = [...self::outcome(), 'event_type' => 'ActivityRetryScheduled'];
        self::attempt()->validateOutcome([...$retry, 'claim_released' => true, 'created_task_ids' => ['durable-retry-task']]);
        // Another attempt of this task still runs.
        self::attempt()->validateOutcome([...$retry, 'claim_released' => false, 'created_task_ids' => ['durable-retry-task']]);
        $this->expectException(InvalidArgumentException::class);
        self::attempt()->validateOutcome([...self::outcome(), 'claim_released' => true]);
    }

    public function test_cleanup_admission_and_control_preserve_canonical_root_budget(): void
    {
        $cleanup = self::cleanup();
        $response = [...self::preparation(), 'cancellation_cleanup' => array_reverse($cleanup, true),
            'schedule_to_close_deadline_at' => $cleanup['cleanup_deadline_at'],
            'heartbeat_deadline_at' => $cleanup['cleanup_deadline_at']];
        $attempt = PreparedLocalActivityAttempt::fromPreparation($response, 'task', 'run', 'original', 4, 'sdk-nonce', expectedCleanup: $cleanup);
        $attempt->validateObservation([...$response, 'active' => true, 'renewed' => true, 'stop_required' => false,
            'workflow_lease_expires_at' => '2026-10-02T00:00:10Z']);
        self::expectNotToPerformAssertions();
    }

    #[DataProvider('invalidCleanupProvider')]
    public function test_changed_cleanup_identity_or_budget_is_refused(array $changes): void
    {
        $cleanup = self::cleanup();
        $response = [...self::preparation(), 'cancellation_cleanup' => [...$cleanup, ...$changes],
            'schedule_to_close_deadline_at' => $cleanup['cleanup_deadline_at'], 'heartbeat_deadline_at' => $cleanup['cleanup_deadline_at']];
        $this->expectException(InvalidArgumentException::class);
        PreparedLocalActivityAttempt::fromPreparation($response, 'task', 'run', 'original', 4, 'sdk-nonce', expectedCleanup: $cleanup);
    }

    public function test_descendant_cleanup_retains_ancestor_receipt(): void
    {
        $cleanup = [...self::cleanup(), 'scope_id' => 'ancestor', 'operation_scope_id' => 'descendant',
            'preparation_history_event_id' => 'ancestor-prepared', 'authority_deadline_at' => '2026-10-02T00:00:20Z'];
        $response = [...self::preparation(), 'cancellation_scope_id' => 'descendant', 'cancellation_cleanup' => $cleanup,
            'start_to_close_deadline_at' => $cleanup['authority_deadline_at'],
            'schedule_to_close_deadline_at' => $cleanup['authority_deadline_at'],
            'heartbeat_deadline_at' => $cleanup['authority_deadline_at']];
        $attempt = PreparedLocalActivityAttempt::fromPreparation($response, 'task', 'run', 'original', 4, 'sdk-nonce',
            expectedCleanup: $cleanup, cancellationScopeId: 'descendant');
        $attempt->validateObservation([...$response, 'active' => true, 'renewed' => true, 'stop_required' => false,
            'workflow_lease_expires_at' => '2026-10-02T00:00:10Z']);
        self::addToAssertionCount(1);
        foreach (array_keys($cleanup) as $field) {
            try {
                PreparedLocalActivityAttempt::fromPreparation(
                    [...$response, 'cancellation_cleanup' => [...$cleanup, $field => str_ends_with($field, 'deadline_at')
                        ? '2026-10-02T00:00:40Z' : 'replacement']],
                    'task', 'run', 'original', 4, 'sdk-nonce', expectedCleanup: $cleanup, cancellationScopeId: 'descendant',
                );
                self::fail('Changed ancestor receipt or descendant authority was accepted.');
            } catch (InvalidArgumentException) {
                self::addToAssertionCount(1);
            }
        }
    }

    public static function invalidCleanupProvider(): array
    {
        return ['local request' => [['request_id' => 'other']], 'root request' => [['root_request_id' => 'other']],
            'delivery' => [['delivery_history_event_id' => 'other']], 'renewed budget' => [['cleanup_deadline_at' => '2026-10-02T00:00:31Z']],
            'extra authority' => [['lease_owner' => 'other']]];
    }

    private static function cleanup(): array
    {
        return ['request_id' => 'child-request', 'root_request_id' => 'root-request',
            'delivery_history_event_id' => 'canonical-delivery', 'cleanup_deadline_at' => '2026-10-02T00:00:30Z'];
    }

    public function test_a_receipt_from_another_attempt_or_run_cannot_resume_the_workflow(): void
    {
        foreach (['activity_attempt_id' => 'stale-attempt', 'workflow_run_id' => 'other-run',
            'worker_attempt_id' => 'other-nonce', 'workflow_task_attempt' => 3] as $key => $value) {
            try {
                self::attempt()->validateOutcome([...self::outcome(), $key => $value]);
                self::fail('Another activity authority was accepted.');
            } catch (InvalidArgumentException) {
                self::assertTrue(true);
            }
        }
    }

    private static function attempt(?array $response = null): PreparedLocalActivityAttempt
    {
        return PreparedLocalActivityAttempt::fromPreparation($response ?? self::preparation(), 'task', 'run', 'original', 4, 'sdk-nonce');
    }

    private static function preparation(): array
    {
        return ['prepared' => true, 'duplicate' => false, 'reason' => null,
            'workflow_task_id' => 'task', 'workflow_task_attempt' => 4, 'lease_owner' => 'original',
            'activity_execution_id' => 'backend-execution', 'activity_attempt_id' => 'backend-attempt',
            'worker_attempt_id' => 'sdk-nonce', 'attempt_number' => 2,
            'server_time' => '2026-10-02T00:00:00Z', 'lease_expires_at' => '2026-10-02T00:00:10Z',
            'start_to_close_deadline_at' => '2026-10-02T00:00:30Z',
            'schedule_to_close_deadline_at' => '2026-10-02T00:01:00Z', 'heartbeat_deadline_at' => null,
        ];
    }

    private static function control(): array
    {
        $control = self::preparation();
        unset($control['prepared'], $control['duplicate']);
        return [...$control, 'active' => true, 'renewed' => true, 'stop_required' => false,
            'workflow_lease_expires_at' => '2026-10-02T00:00:10Z'];
    }

    private static function outcome(): array
    {
        return ['recorded' => true, 'duplicate' => false, 'reason' => null,
            'workflow_run_id' => 'run', 'workflow_task_id' => 'task', 'workflow_task_attempt' => 4,
            'activity_execution_id' => 'backend-execution', 'activity_attempt_id' => 'backend-attempt',
            'worker_attempt_id' => 'sdk-nonce', 'event_type' => 'ActivityCompleted', 'event_id' => 'canonical-event',
            'recorded_at' => '2026-10-02T00:00:03Z', 'claim_released' => false, 'created_task_ids' => [],
        ];
    }
}
