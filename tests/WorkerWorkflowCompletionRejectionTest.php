<?php

declare(strict_types=1);

namespace DurableWorkflow\Tests;

use DurableWorkflow\Exception\ServerException;
use DurableWorkflow\Tests\Support\WorkflowCompletionRejectionScenario;
use PHPUnit\Framework\TestCase;

final class WorkerWorkflowCompletionRejectionTest extends TestCase
{
    public function testRejectedCompletionAbandonsOneTaskAndKeepsServingWorkflows(): void
    {
        $observed = WorkflowCompletionRejectionScenario::run();

        self::assertSame(['schedule_activity', 'complete_workflow'], array_column($observed['commands'], 'type'));
        self::assertSame(3, $observed['polls']);
        self::assertSame(['healthy-task'], $observed['accepted']);
        self::assertSame('served', $observed['healthy_result']);
        self::assertSame(0, $observed['failures']);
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
