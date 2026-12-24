<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests\Support;

use DurableWorkflow\Client;
use DurableWorkflow\Exception\TransportException;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;

/**
 * Server #1477: a history page that retains activity failure causes is refused
 * with 409 activity_failure_causes_reader_required when the lease owner's
 * current registration no longer declares the reader. The Worker abandons only
 * that task to its lease, neither failing nor completing it, and keeps polling.
 */
final class ActivityCauseReaderRequiredScenario
{
    /** @return array{abandon_reason: ?string, failed: bool, completed: bool, worker_kept_polling: bool, reader_registered: bool} */
    public static function run(): array
    {
        $completed = $failed = $reader = false;
        $polls = 0;
        $abandon = null;
        $worker = null;
        $transport = FakeTransport::forWorker(handler: static function (string $method, string $uri, array $headers, ?array $body) use (&$completed, &$failed, &$reader, &$polls, &$worker): array {
            if (str_ends_with($uri, '/api/worker/register')) {
                $reader = in_array('activity_failure_cause_chain_reader', $body['capabilities'] ?? [], true);

                return ['registered' => true, 'heartbeat_interval_seconds' => 30];
            }
            if (str_ends_with($uri, '/workflow-tasks/poll')) {
                if (++$polls > 1) {
                    $worker?->requestShutdown();

                    return ['task' => null, 'poll_status' => 'empty'];
                }

                return ['poll_status' => 'leased', 'task' => ['task_id' => 'task', 'workflow_task_attempt' => 1,
                    'workflow_id' => 'w', 'run_id' => 'r', 'workflow_type' => 'golden.activity-causes-reader-required',
                    'lease_owner' => 'corpus-worker', 'payload_codec' => 'avro',
                    'history_events' => [['sequence' => 1, 'event_type' => 'WorkflowStarted',
                        'payload' => ['workflow_type' => 'golden.activity-causes-reader-required']]],
                    'next_history_page_token' => 'page-2']];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/history')) {
                throw new TransportException('reader required', 409, ['reason' => 'activity_failure_causes_reader_required',
                    'message' => 'This workflow history retains activity failure causes. Register activity_failure_cause_chain_reader to read it.']);
            }
            if (str_ends_with($uri, '/workflow-tasks/task/complete')) {
                $completed = true;

                return ['completed' => true];
            }
            if (str_ends_with($uri, '/workflow-tasks/task/fail')) {
                $failed = true;

                return ['failed' => true];
            }

            return ['task' => null, 'poll_status' => 'empty', 'acknowledged' => true];
        });
        $worker = new Worker(new Client('https://replay.invalid', transport: $transport), 'corpus-queue',
            workerId: 'corpus-worker', clock: static fn (): float => 0.0,
            diagnosticListener: static function (string $event, array $context) use (&$abandon): void {
                if ($event === 'worker.claim_aborted') {
                    $abandon = $context['reason'] ?? null;
                }
            });
        $worker->registerWorkflow('golden.activity-causes-reader-required', static fn (WorkflowContext $context): string => 'done');
        $worker->run(0);

        return [
            'abandon_reason' => $abandon,
            'failed' => $failed,
            'completed' => $completed,
            'worker_kept_polling' => $polls > 1,
            'reader_registered' => $reader,
        ];
    }
}
