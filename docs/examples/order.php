<?php

declare(strict_types=1);

// Charges for an order, waits 30 seconds and ships it.
//
//     php order.php         runs the worker
//     php order.php 1001    places order 1001
//
// The part between the two homepage lines stands on the start pages of
// php.durable-workflow.com and durable-workflow.com. CI runs this file and
// restarts the worker during the wait (scripts/ci/run-first-install.py).

require_once __DIR__.'/vendor/autoload.php';

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;

// homepage:start
final class OrderWorkflow
{
    #[Workflow('order')]
    public function run(
        WorkflowContext $context, string $order
    ): string {
        // The Server records each finished step.
        // After a crash, the workflow goes on
        // from there.
        $context->activity('charge', [$order]);

        // 30 seconds or three days:
        // no process has to stay up.
        $context->sleep(30);

        return $context->activity('ship', [$order]);
    }
}
// homepage:end

final class OrderActivities
{
    #[Activity('charge')]
    public function charge(ActivityContext $context, string $order): void
    {
        echo "Charging for order {$order}\n";
    }

    #[Activity('ship')]
    public function ship(ActivityContext $context, string $order): string
    {
        echo "Shipping order {$order}\n";

        return "tracking-{$order}";
    }
}

$client = new Client('http://localhost:8080', token: 'dev-token');

if (isset($argv[1])) {
    $client->startWorkflow('order', "order-{$argv[1]}", 'orders', [$argv[1]]);
} else {
    Worker::create($client, 'orders')
        ->register(OrderWorkflow::class, OrderActivities::class)
        ->run();
}
