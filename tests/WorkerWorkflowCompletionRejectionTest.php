<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Tests\Support\WorkflowCompletionRejectionScenario;
use PHPUnit\Framework\TestCase;

final class WorkerWorkflowCompletionRejectionTest extends TestCase
{
    public function testRejectedCompletionFailsOneTaskAndKeepsServingWorkflows(): void
    {
        $observed = WorkflowCompletionRejectionScenario::run();

        self::assertSame(['schedule_activity', 'complete_workflow'], array_column($observed['commands'], 'type'));
        self::assertSame(3, $observed['polls']);
        self::assertSame(['healthy-task'], $observed['accepted']);
        self::assertSame('served', $observed['healthy_result']);
        self::assertSame(1, $observed['failures']);
        self::assertSame('workflow_task_refused', $observed['failure']['reason'], 'The Server retries it with a growing delay.');
        self::assertStringContainsString('validation_failed', $observed['failure']['message']);
        self::assertStringContainsString('commands.0.start_to_close_timeout: Must fit within the schedule deadline.', $observed['failure']['message']);
        self::assertSame('broken-workflow', $observed['rejection']['workflow_id']);
        self::assertSame('orders.broken', $observed['rejection']['workflow_type']);
        self::assertSame(422, $observed['rejection']['status']);
        self::assertSame('validation_failed', $observed['rejection']['reason']);
    }

    public function testCompletionAuthorizationErrorStillPropagates(): void
    {
        $this->expectException(ServerException::class);
        $this->expectExceptionCode(401);

        WorkflowCompletionRejectionScenario::run(status: 401);
    }
}
