<?php

declare(strict_types=1);

namespace App\DurableWorkflowFixture;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\WorkflowContext;

final class SharedQueueWorkflow
{
    #[Workflow('shared-default.php-workflow')]
    public function run(WorkflowContext $context): string
    {
        return $context->activity('shared-default.rust-activity');
    }
}
