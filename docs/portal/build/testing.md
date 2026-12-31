---
layout: layout.njk
title: Testing
description: Test PHP workflows and activities without a Server, fake the client in your application's tests, and replay recorded runs before you deploy.
lead: Workflows and activities are ordinary PHP classes. Most tests need no Server, no worker process and no waiting.
previous:
  label: Interceptors
  url: /build/interceptors/
next:
  label: Laravel
  url: /frameworks/laravel/
---
## Test a workflow and its activities

`WorkerTestHarness` calls the handlers of a worker directly. This test is for the worker of [your first workflow](/getting-started/first-workflow/), with its two classes in files that Composer loads:

```php
use DurableWorkflow\Client;
use DurableWorkflow\Testing\WorkerTestHarness;
use DurableWorkflow\Worker;
use PHPUnit\Framework\TestCase;

final class GreeterTest extends TestCase
{
    private WorkerTestHarness $harness;

    protected function setUp(): void
    {
        $worker = Worker::create(new Client('http://not-used'), 'php-quickstart')
            ->register(GreeterWorkflow::class, GreetingActivities::class);
        $this->harness = new WorkerTestHarness($worker);
    }

    public function testTheActivityGreets(): void
    {
        self::assertSame('hello, Ada', $this->harness->runActivity('quickstart.php.greet', ['Ada']));
    }

    public function testTheWorkflowStartsTheActivity(): void
    {
        $commands = $this->harness->runWorkflow('quickstart.php.greeter', ['Ada'])->commands;

        self::assertSame('schedule_activity', $commands[0]['type']);
        self::assertSame('quickstart.php.greet', $commands[0]['activity_type']);
    }
}
```

`runWorkflow()` runs the code up to the first step that has to wait. It doesn't call the activity, but returns the commands that the worker would send. To test what comes after that step, [replay a recorded run](#replay-recorded-runs).

An activity with dependencies gets fakes the usual way: pass an object instead of the class name, for example `register(new PaymentActivities($fakeGateway))`.

The harness also has `runQuery()`, `runUpdate()` and short checks such as `assertWorkflowEmits()` and `assertActivityResult()`.

## Test code that starts workflows

Type the dependency as `WorkflowClientInterface`, and pass a `WorkflowClientFake` in the test:

```php
use DurableWorkflow\Testing\WorkflowClientFake;
use DurableWorkflow\WorkflowClientInterface;

final class Checkout
{
    public function __construct(private readonly WorkflowClientInterface $workflows)
    {
    }

    public function pay(string $orderId): mixed
    {
        $handle = $this->workflows->startWorkflow('orders.process', "order-{$orderId}", 'orders', [$orderId]);

        return $handle->result();
    }
}

$workflows = (new WorkflowClientFake())->setWorkflowResult('order-7', 'paid');

self::assertSame('paid', (new Checkout($workflows))->pay('7'));
$workflows->assertWorkflowStarted('orders.process', ['7']);
```

There are checks for signals, queries, updates and cancellations too, such as `assertSignalSent()`. Laravel and Symfony have fakes of their own: see [Laravel](/frameworks/laravel/) and [Symfony](/frameworks/symfony/).

## Replay recorded runs

A run that is open during a deployment goes on with your new code. If that code takes other steps than the recorded ones, the run stops. A replay test finds this before the deployment.

Save the history of a real run once, and keep the file with your tests:

```php
file_put_contents(
    'tests/histories/greeter.json',
    $client->exportPortableWorkflowHistory($workflowId, $runId),
);
```

Then replay it with the current code:

```php
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;

$result = (new Replayer(new AvroPayloadCodec()))->replayPortableHistory(
    [new GreeterWorkflow(), 'run'],
    file_get_contents('tests/histories/greeter.json'),
    'php-quickstart',
);

self::assertSame('complete_workflow', $result->commands[0]['type']);
```

- The replay calls no activity. It gives the workflow the recorded results.
- It throws `NonDeterministicWorkflow` when a step is missing, new or in another place, and names the step. To change the steps of open runs safely, use [versions](/build/workflows-activities/#evolve-workflow-code-with-version-markers).
- It also fails when a step gets other **arguments** than the recorded ones, and shows both values. That finds a renamed input field that an open run reads as empty. If you changed them on purpose, add `acceptChangedArguments: ['quickstart.php.greet']`.
- It also fails when a run that has ended would now **end in another way**: with another result, with an error of another class, with one more step before it, or not at all. If you changed that on purpose, save a new history. A run that failed throws the workflow's own error, so expect it in the test.
- Changed options, such as a timeout or a retry policy, don't fail it. A step that is already there keeps the recorded ones.
- Keep one history for each way through a workflow. The file has the real input and results, so take a run without private data.

## Run one test with a real Server

One test in your CI should start the Server's image, the worker and a client, as in [your first workflow](/getting-started/first-workflow/). It finds what fakes can't: a wrong address, a refused token, or a client and a worker with different task queues.
