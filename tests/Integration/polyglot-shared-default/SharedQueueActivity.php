<?php

declare(strict_types=1);

namespace App\DurableWorkflowFixture;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Worker\ActivityContext;

final class SharedQueueActivity
{
    #[Activity('shared-default.php-activity')]
    public function run(ActivityContext $context): string
    {
        return 'php';
    }
}
