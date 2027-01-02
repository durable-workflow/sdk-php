---
layout: layout.njk
title: Workflows & activities
description: Write workflows and activities in PHP, wait, run steps side by side, start child workflows, undo steps and change the code of open runs.
lead: A workflow says what has to happen, step by step. Activities do the work. If a worker stops in the middle, another one goes on at the same step.
previous:
  label: Client setup
  url: /getting-started/client-setup/
next:
  label: Workers
  url: /build/workers/
---
## Write a workflow

```php
$worker->registerWorkflow(
    'orders.process',
    static function (WorkflowContext $context, array $order): array {
        $reservation = $context->activity('inventory.reserve', [$order['id']], [
            'start_to_close_timeout' => 20,
        ]);
        $context->sleep('1 hour');
        $context->activity('orders.remind', [$order['id']], ['start_to_close_timeout' => 20]);

        return ['order' => $order['id'], 'reservation' => $reservation];
    },
);
```

The code reads from top to bottom. Each call on `$context` is a step that the Server records:

| Step | What it does |
| --- | --- |
| `activity()` | [runs an activity](#put-side-effects-in-activities) and returns its result |
| `sleep()` | waits, also for months. No worker is busy meanwhile |
| `waitCondition()` | [waits for a signal or an update](#wait-for-something) |
| `childWorkflow()`, `startChildWorkflow()` | [starts another workflow](#start-a-child-and-keep-its-identity) |
| `all()`, `select()` | [several steps at once](#do-several-things-at-once), all of them or the first |
| `saga()` | [undoes finished steps](#compensate-completed-work-with-a-saga) when a later one fails |
| `sideEffect()` | records a small value that can change, such as a random number |
| `getVersion()`, `patched()` | [change the code](#evolve-workflow-code-with-version-markers) while runs are open |
| `continueAsNew()` | [starts the next run](#bound-long-histories) before the history gets too long |
| `upsertSearchAttributes()` | [makes the run easy to find](#declare-search-attribute-types) |

## Keep workflow code deterministic

A worker often runs the workflow's code again from the beginning, for example after a restart. Steps that have already
happened aren't repeated: they return the recorded result at once. That works only if the code takes the same path every time. So in workflow code:

- **No outside work.** Databases, HTTP and files belong in activities.
- **No `time()`, `sleep()`, `random_int()`** and no global state that changes. Use `$context->replayNow()`, `$context->sleep()` and `$context->sideEffect()`.
- **No values kept in objects that are shared.** A workflow class gets a new object each time. Services that it's given are shared, so
  don't store anything about a run in them, nor in static properties.
- **Constructors run each time too.** Nothing in them should have an effect outside.

If the code takes another path, the worker reports `NonDeterministicWorkflow`, and the run waits until you deploy code that fits.
[Change the code of open runs](#evolve-workflow-code-with-version-markers) shows how to avoid it.

If your workflow class needs a special construction, give the worker a factory:

```php
use DurableWorkflow\Worker\WorkflowFactory;

$worker->register(new WorkflowFactory(
    static fn (): OrderWorkflow => new OrderWorkflow($sharedClient),
));
```

A PSR-11 container has to return a new workflow object each time. In Laravel, bind workflows with `bind()`, not `singleton()`. Symfony does it by itself.

## Put side effects in activities

```php
$worker->registerActivity(
    'inventory.reserve',
    static function (ActivityContext $context, string $orderId): array {
        return reserveInventory($orderId);
    },
);
```

**An activity can run more than once,** for example if its worker is killed before it can send the result. Use a key for the order
or the [activity](#inspect-retry-budget-and-the-owning-workflow) in the other system, so that a second attempt changes nothing.

Options go into the third argument of `activity()`. All times accept the [forms below](#durations):

| Option | Meaning |
| --- | --- |
| `start_to_close_timeout` | how long one attempt may take. Set it for every activity |
| `schedule_to_close_timeout` | how long it may take overall, with all attempts and waits |
| `schedule_to_start_timeout` | how long it may wait for a worker |
| `heartbeat_timeout` | how long it may be silent. The activity then has to call `$context->heartbeat()` in time |
| `retry_policy` | [how often it's tried](/build/failures-retries/#how-often-an-activity-is-tried) |
| `cancellation_policy` | what a cancellation does with it, see below |
| `queue`, `connection` | where it runs |
| `worker_session` | [the same worker for several activities](/build/workers/#run-a-series-of-activities-on-one-worker) |

The first two limits and `heartbeat_timeout` also include the way to the Server: an activity is in time if its result or its heartbeat arrives before the limit.

**When the workflow is cancelled**, a running activity learns of it at its next heartbeat: `heartbeat()` throws `ActivityCancelled`. With

- `try_cancel`, the default, the workflow doesn't wait for the activity to stop.
- `wait_cancellation_completed`, the workflow waits until it has stopped, at most until the cleanup time is over.
- `abandon`, the activity runs on.

With [`activityProcesses: true`](/build/workers/#run-each-activity-in-its-own-process), the worker also stops an activity that sends no heartbeat.

## Wait for something

`waitCondition()` waits until your function returns `true`. The worker asks it again whenever a [signal or an update](/build/messages/) arrives:

```php
$approved = $context->waitCondition(
    static fn (): bool => $context->signals('approve') !== [],
    key: 'order-approved',
    timeout: '3 days',
);

if (!$approved) {
    return ['status' => 'timed_out'];
}
```

- With a `timeout`, it returns `false` when the time is over. The time counts from the first wait. Signals don't start it again.
- Give each wait its own `key`.
- If the condition is true already, the workflow goes on at once.
- **Don't change the key or the code of the condition while runs wait in it.** The SDK compares the code, without spaces and comments. For a
  change, use a [version marker](#evolve-workflow-code-with-version-markers). Write each condition on a line of its own, and deploy the
  PHP sources together with the worker.

To read many messages one after the other, use a [message stream](/build/message-streams/).

### Durations

Wherever a time is asked for, you can write:

- **seconds:** `1800`
- **text:** `'30 minutes'`, `'1h 30m'`, `'1.5 hours'`, `'1 hour and 30 minutes'`
- **an interval:** `new DateInterval('PT30M')` or `CarbonInterval::minutes(30)`

The result is rounded up to whole seconds. Text accepts these units, in upper or lower case:

| Unit | Spellings |
|---|---|
| Microseconds | `microsecond`, `microseconds`, `micro`, `µs` |
| Milliseconds | `millisecond`, `milliseconds`, `milli`, `ms` |
| Seconds | `second`, `seconds`, `s` |
| Minutes | `minute`, `minutes`, `m` |
| Hours | `hour`, `hours`, `h` |
| Days | `day`, `days`, `d` |
| Weeks | `week`, `weeks`, `w` |
| Months | `month`, `months`, `mo`, `mos` |
| Quarters | `quarter`, `quarters` |
| Years | `year`, `years`, `y`, `yr`, `yrs` |
| Decades, centuries, millennia | `decade`, `century`, `millennium` and their plurals |

- **A month has 4 weeks and a year has 12 such months**, as in Carbon. For a date in the calendar, calculate the seconds yourself, for example with
  `$start->diffInSeconds($end)`.
- **Whole numbers only** for months and longer units: `'1.5 months'` is refused.
- **Not accepted:** infinity and NaN, `'next weekday'`, and ISO texts such as `'PT30M'`. Put an ISO text into a `DateInterval`.
- **Zero** is fine for `sleep()` and conditions, and a time below zero counts as zero there: the timer fires at once, and the wait ends at
  once if its condition isn't true. Activities and child workflows need at least one second.

You can change a time while runs are open. A step that's already waiting keeps its old one.

## Do several things at once

`all()` starts several steps and waits for all of them. The results come in the order in which you wrote them:

```php
[$profile, $orders, $advice] = $context->all([
    $context->deferActivity('customers.profile', [$customerId]),
    $context->deferActivity('customers.orders', [$customerId]),
    $context->deferChildWorkflow('recommendations.build', [$customerId]),
]);
```

`select()` waits for the first one:

```php
$first = $context->select([
    'quote' => $context->deferActivity('shipping.quote', [$orderId]),
    'too late' => $context->deferTimer('30 seconds'),
]);

if ($first->key === 'too late') {
    // go on without a quote
}
```

A `defer…()` method only prepares a step: `deferActivity()`, `deferChildWorkflow()`, `deferTimer()` or `deferCondition()`. `all()` or `select()`
starts it. If you prepare a step and never start it, the worker reports `StepNeverStarted` with the line, and the run waits for the corrected code. To leave a
step out on purpose, call its `cancel()`.

**If a step in `all()` fails,** the failure is thrown at once, and the other steps run on. Choose something else with `failurePolicy`:

- `'cancel_remaining'` also cancels the other steps, except those with the cancellation policy `abandon`.
- `'settle'` waits for every step and throws nothing. You get a `ParallelOutcome` for each step, with `succeeded()` and `result()`.

**What fits together:**

- `all()` takes up to 1,000 steps. It can contain another group, `static fn () => $context->all([...])`, with the same `failurePolicy`.
- `select()` takes two steps: a timer with an activity, a child workflow, a group of child workflows or a condition, or a condition with a child
  workflow or such a group. The Server refuses other pairs with `development_selection_shape_unqualified`.

**The step that loses in `select()`** runs on. `cancel()` on its handle stops an activity or a timer. To stop a child workflow or a group, call
`select()` in a [cancellation scope](#cancel-part-of-a-workflow-with-a-scope) and cancel the scope. A step that is already decided when `select()` begins, such as a condition
that is true, wins at once, and nothing else starts.

A condition that loses can be awaited again with `await()` on its handle. That is always a new wait: its `timeout` starts again, and if the condition is
true by then, the workflow goes on at once. If its cancellation scope was cancelled,
`await()` gives that cancellation. To wait again in the cleanup, call `waitCondition()`.

Don't change the number, order or kind of the steps in a group while a run can still get there.
[Version markers](#evolve-workflow-code-with-version-markers) help here too.

## Start a child and keep its identity

`childWorkflow()` starts another workflow and waits for its result:

```php
$summary = $context->childWorkflow('billing.reconcile', [$accountId]);
```

To know the child's ID while it runs, use `startChildWorkflow()`:

```php
use DurableWorkflow\Worker\ParentClosePolicy;

$child = $context->startChildWorkflow('billing.reconcile', [$accountId], [
    'parent_close_policy' => ParentClosePolicy::Abandon,
]);
$context->activity('notify.reconcile-started', [$child->identity()->workflowId]);

$summary = $child->await();
```

- **`await()`** returns the child's result or throws `ChildWorkflowFailed`, whose `nonRetryable` says whether the child's error could be retried. It follows the child through retries and through `continueAsNew()`.
- **`identity()`** has the `workflowId`, the `initialRunId` of its first run, and the `callId` of this call in the parent.
- **`signal()`** sends the child a [signal](/build/messages/#signal-another-workflow-from-workflow-code).
- **`parent_close_policy`** says what happens to the child when the parent ends first: `Abandon` lets it run on, `RequestCancellation` cancels it, so that it can clean
  up, and `Terminate` closes it at once.
- **`cancellation_policy`** says what happens to the child when the parent is cancelled while it waits for the child, or when `all()` cancels the remaining steps:
  with `try_cancel`, the default, the child is cancelled too. With `wait_cancellation_completed`, the parent also waits until the child has ended, wherever it stands
  in its code.
- **To keep a child running,** set `'cancellation_policy' => 'abandon'`. A child that the parent isn't waiting for runs on anyway, unless it was
  started in a [scope](#cancel-part-of-a-workflow-with-a-scope) that is cancelled.
- **In `all()` and `select()`**, use `deferChildWorkflow()` instead.

A complete example that you can run is in the repository:
[worker](https://github.com/durable-workflow/sdk-php/blob/main/examples/child-workflow-worker.php),
[client](https://github.com/durable-workflow/sdk-php/blob/main/examples/child-workflow-client.php) and
[bootstrap](https://github.com/durable-workflow/sdk-php/blob/main/examples/bootstrap.php).

## Evolve workflow code with version markers

You can change a workflow's code while runs are open. What a run has already recorded has to stay the same: which steps there are, their order, their names and their arguments.

**You can change options without a version:** timeouts, retry policies, task queues, cancellation policies, the duration of a timer, the time limit of a condition, and whether a scope is shielded. A step that a run has already started keeps its recorded options. The next steps get the new ones.

Three things look like options and still have to stay: the `workflow_id` that you give a child workflow, the key and the code of a condition, and whether `all()` waits for every member (`settle`) or ends at the first failure.

For every other change, use a version marker. A run asks once which version it has, and keeps the answer:

```php
$version = $context->getVersion('inventory-reservation', -1, 1);

$reservation = $version === -1
    ? $context->activity('inventory.reserve-old', [$orderId])
    : $context->activity('inventory.reserve', [$orderId]);
```

- **`-1`** is the version of runs that passed this place before the marker existed. New runs get the highest version, here `1`.
- **The next change** raises the highest version to `2`. Keep the branches that open runs still need.
- **For a change with only two sides**, `$context->patched('inventory-reservation')` is shorter: `false` for the old code, `true` for the new. When no run needs the old
  code any more, replace it with `deprecatePatch()`, and later remove that too.
- **Use a new name for every change.**

To try the new code against recorded runs before you deploy it, write a [replay test](/build/testing/#replay-recorded-runs).

### Inspect open-run version usage

Before you remove an old branch, ask which open runs still need it:

```php
$page = $client->workflowVersionUsage(
    workflowType: 'shipment',
    changeId: 'carrier-api',
    minVersion: 2,    // the lowest version that you want to keep
    state: 'legacy',  // list the runs below it
    limit: 50,
);

echo $page->counts->unknown; // counts cover all states
foreach ($page->runs as $run) {
    echo $run->instanceId, ' ', $run->runId, "\n";
}
$next = $page->nextCursor;
```

Runs in the state `unknown` haven't come to the marker yet, or their history couldn't be read. They may still need the old branch. The numbers are from this moment: runs start and end
while you read the pages.

## Compensate completed work with a saga

When a later step fails, a saga undoes the earlier ones, the last one first:

```php
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowContext;

return $context->saga()->run(
    static function (Saga $saga) use ($context, $tripId): array {
        $flight = $context->activity('trip.reserve-flight', [$tripId]);
        $saga->addCompensation('trip.cancel-flight', [$flight]);

        $hotel = $context->activity('trip.reserve-hotel', [$tripId]);
        $saga->addCompensation('trip.cancel-hotel', [$hotel]);

        $context->activity('trip.charge', [$tripId]);

        return compact('flight', 'hotel');
    },
);
```

- **Report a failure that can't be fixed as [non-retryable](/build/failures-retries/#report-a-portable-activity-failure).** Otherwise the Server tries `trip.charge` again and again,
  and the saga never undoes anything.
- **Compensations are ordinary activities.** They take the same options, and a worker in another language can run them.
- **Afterwards, the original failure is thrown again**, and the run fails. To end the run normally instead, catch the failure yourself and call `$saga->compensate($failure)`:

```php
$saga = $context->saga();

try {
    // The steps, each followed by $saga->addCompensation(...).
} catch (\DurableWorkflow\Exception\ActivityFailed $failure) {
    $saga->compensate($failure);

    return ['status' => 'compensated', 'reason' => $failure->getMessage()];
}
```

- **If a compensation fails**, the saga stops there and throws `SagaCompensationFailed`, with both failures. The compensations that were still to come don't run.
- **A cancelled run** is undone too.
- **A saga in a saga** undoes its own steps first.

## Cancel part of a workflow with a scope

Steps in a cancellation scope can be cancelled together, while the workflow goes on:

```php
use DurableWorkflow\Exception\WorkflowCancelled;
use DurableWorkflow\Worker\CancellationScope;

try {
    $context->cancellationScope(static function (CancellationScope $scope) use ($context, $orderId): void {
        $hold = $context->startChildWorkflow('inventory.hold', [$orderId]);
        $first = $context->select([
            'quote' => $context->deferActivity('shipping.quote', [$orderId]),
            'too late' => $context->deferTimer(30),
        ]);
        if ($first->key === 'too late') {
            $scope->cancel('no quote within 30 seconds');
        }
        $hold->await(); // throws WorkflowCancelled if the scope was cancelled
    });
} catch (WorkflowCancelled $cancelled) {
    // The activity and the child workflow were cancelled.
    $context->activity('order.release', [$orderId]);
    if ($context->isCancellationRequested()) {
        throw $cancelled; // The whole run was cancelled, not only the scope.
    }
}
$context->activity('order.notify', [$orderId]);
```

**If the whole run was cancelled,** the workflow gets the same exception, once, and all its next steps are cleanup. So check
`isCancellationRequested()` before you go on with other work: no later step tells you. If code inside the scope catches the exception and doesn't throw it
again, the next step outside the scope throws `WorkflowCancelled` for the run.

- **Everything started in the scope belongs to it:** activities, timers, child workflows and conditions. Steps that ended before the cancellation keep their result.
- **`cancel()` doesn't throw.** The next step in the scope that waits throws `WorkflowCancelled`. Catch it outside the scope.
- **After the scope's body has ended**, `cancel()` still stops the steps in it that are open, such as a child workflow that you only started. The workflow gets no
  exception then. A step belongs to the scope it was started in, so cancelling the whole run stops it too. If a child has to outlive that, set
  `'cancellation_policy' => 'abandon'`.
- **Cleanup inside the scope** goes into `$context->cancellationShield()`. The scope has 30 seconds for it. Allow more, up to an hour, with
  `$scope->cancel($reason, cleanupTimeoutSeconds: 600)`.
- **A shield holds a cancellation back.** While the workflow is in the shield, the cancellation of the run and of the scopes around the shield waits.
  - If the workflow has left a scope, that scope's own `cancel()` still reaches its steps, also while the workflow waits for them in a shield.
  - After the shield, a waiting cancellation arrives at the next wait. It stops all open steps that it covers, including those that were started in the
    shield. Start a step that must outlive it in a scope with `shieldParent: true`.
- **Scopes can contain scopes.** Cancelling the outer one, or the whole run, cancels the inner ones too. With `shieldParent: true`, a scope is left out.
- **An activity or a child workflow with the policy `abandon`** runs on. The activity needs a `schedule_to_close_timeout`.

### Run a local activity in a group or a scope

`$context->localActivity()` runs an activity in the worker that has the workflow task. You can call it wherever you can call `activity()`, except in
`select()`: a race with a local activity ends the workflow task with `local_activity_race_not_supported`, and the run waits for the corrected code.
Use a normal activity there.

- **Local activities in the same group run one after the other,** in the order in which you wrote them. While one runs, this worker does nothing else.
  The other steps of the group are recorded before the first one starts, so timers run and other workers can take the normal activities.
  An update reaches the workflow when the last one has ended.
- **Between two attempts, the worker waits and does nothing else,** unless the local activity is in a group, in a scope or has a `cancellation_policy`.
  If it may have to wait longer than a few seconds, use a normal activity.
- **A cancellation reaches a running local activity at its next `heartbeat()`,** or at once with
  [`activityProcesses: true`](/build/workers/#run-each-activity-in-its-own-process), outside a group or a scope only if it also has a
  `cancellation_policy`. In a shield, the activity runs on.
- **Between two local activities, a cancellation reaches the workflow within about a second.** After a very short one, another may still start. It runs
  once, and its result is recorded.
- **After a crash,** a local activity in a group, in a scope or with a `cancellation_policy` follows its retry policy, and those that have ended don't
  run again. The Server records each of them before it starts and when it ends, which takes two more requests. Any other local activity is recorded
  at the latest when the workflow task ends. If the worker dies before that, the activity runs again, whatever its retry policy says. So give a refund or a payment
  an idempotency key.
- **`failurePolicy` isn't possible** in a group with a local activity. If you need it, use a normal activity instead.

### Cancel a scope from an update

An update can cancel the scope in which the workflow waits. A query can't:

```php
use DurableWorkflow\Worker\QueryContext;

$worker->registerUpdate('order.workflow', 'stopShipping', static function (QueryContext $context): ?string {
    $scopeId = $context->cancellationScopeId(); // null if the workflow doesn't wait in a scope
    if ($scopeId !== null) {
        $context->requestScopeCancellation($scopeId, 'the customer cancelled shipping', 30);
    }

    return $scopeId;
});
```

An update that arrives before the workflow has opened the scope finds none. If that can happen, look at `$context->updates('stopShipping')` in the workflow when you open the scope.

## Bound long histories

A run that goes on for months collects a long history. `continueAsNew()` ends it and starts the next one with the values you pass. The workflow ID stays the same, and so do your handles:

```php
$context->continueAsNew(arguments: [['cursor' => $nextCursor]]);
```

### Continue as new when the Server recommends it

```php
while (true) {
    $cursor = $context->activity('reports.page', [$cursor]);
    if ($context->historyBudget()->continueAsNewRecommended) {
        $context->continueAsNew([['cursor' => $cursor]]);
    }
}
```

The Server recommends a new run at 5,000 events. A run with more than 10,000 events can't take another step.

- The Server also recommends a new run at 5 MiB, or when a run started 200 steps side by side. `pressureDimensions` names the reason, and `sizeBytes` and `fanOut` have the numbers.
- Every call adds an event, so ask once per round.
- A longer history also needs [more memory](/build/workers/#how-much-memory-a-worker-needs).

### Move the next run to the promoted build

If your workers have build IDs, the next run stays with the build of the one before. To move it to the promoted build:

```php
use DurableWorkflow\Worker\ContinueAsNewTargetBuild;

$context->continueAsNew(
    arguments: [['cursor' => $nextCursor]],
    targetBuild: ContinueAsNewTargetBuild::Promoted,
);
```

That build has to accept the arguments. If no worker has it, the step is tried again later.

## Read the time and the schedule

`$context->replayNow()` is the time in the workflow: the start of the run at first, then the time when the last wait ended. It's the same on every replay. After `waitCondition()`, it's the time
when the workflow went on. What doesn't wait, such as `sideEffect()` or a local activity, leaves it as it is. It never goes back: if you `await()` a step that ended earlier, the time stays as it is.

Conditions, queries and updates have no time. There it throws `ReplayClockUnavailable`. Read it in the workflow before the wait.

If a schedule started the run, `$context->scheduleOrigin()?->occurrenceTime` is the time for which it was planned. Use it to choose the data to work on. Then a run that's made up for later works on the right day.

## Log from workflow code

The worker runs workflow code again from the start for every step, so an ordinary log call writes the same line many times. `$context->logger()` writes each line once:

```php
$context->logger()->info('Approval started', ['order_id' => $orderId]);
$decision = $context->activity('review', [$orderId]);
$context->logger()->info('Review finished', ['decision' => $decision]);
```

- It's a PSR-3 logger. The lines go to the `logger` that you gave the `Worker`, with the namespace, workflow type, workflow ID and run ID.
- A line is written after the Server has accepted the step. If the worker dies in between, the line is lost, so don't use the log for anything that has to happen.
- In `sideEffect()`, the logger writes nothing.

## Declare search-attribute types

Search attributes make a run easy to find in Waterline and in lists. Give the types too:

```php
$context->upsertSearchAttributes(
    ['Stage' => 'approved', 'Attempts' => 2],
    ['Stage' => 'keyword', 'Attempts' => 'int'],
);
```

The types are `string`, `keyword`, `keyword_list`, `int`, `float`, `bool` and `datetime`. They have to fit those of the namespace. `null` removes an attribute.

A name has 1 to 64 letters, digits and underscores, and begins with a letter. A text can have at most 2,048 bytes. A keyword and each item of a list can have at most 255. If the Server refuses an attribute, the run waits and names the reason under `task_attention`. It goes on once a worker has the corrected code.

## Inspect retry budget and the owning workflow

An activity can ask about itself:

| `$context->` | Meaning |
| --- | --- |
| `workflowId`, `runId` | the workflow that it belongs to |
| `activityExecutionId` | the same for all attempts. Use it as a key in other systems, so that a second attempt changes nothing |
| `activityAttemptId` | different for each attempt |
| `retryInfo->attemptNumber` | the number of this attempt |
| `retryInfo->isLastConfiguredAttempt()` | `true` in the last attempt, `null` if the limit isn't known |

An activity that signals its own workflow should name the run and a request ID. If it runs twice, the signal arrives only once:

```php
$client->signalWorkflow(
    $context->workflowId,
    'order_shipped',
    [$orderId],
    runId: $context->runId,
    requestId: 'order-shipped:'.$context->activityExecutionId,
);
```

In local activities and in tests without a Server, some of these values are `null`.

## Check the kind of a result

If the workflow relies on a certain kind of result, say so:

```php
use DurableWorkflow\Worker\ActivityResultKind;

$invoice = $context->activity('invoices.load', [$invoiceId], resultKind: ActivityResultKind::Map);
```

If something else arrives, or a stored result can't be read, the run doesn't fail. The task fails with `payload_type_mismatch`, and the run waits until you deploy a worker that fits, or restore the stored data. It
works for `childWorkflow()` and `await()` too.

### Read Avro maps in PHP

An empty map, or a map with numbers as keys, arrives as an `AvroMapValue`, because a PHP array can't tell it from a list. Read it like an array: `count($map)`, `foreach`, `$map['42'] ?? null`. `toArray()` makes an array of it, and `"42"` then
becomes the number `42`. Handlers that ask for an `array` get one. To send an empty map, use `AvroMapValue::fromPairs([])`: `[]` is sent as a list.

## Call a registered service

`serviceOperation()` calls a service that's registered on the Server, also in another namespace, and waits for its result:

```php
use DurableWorkflow\Exception\ServiceOperationFailed;
use DurableWorkflow\Model\ServiceOperationOptions;

try {
    $call = $context->serviceOperation('billing', 'invoices', 'create',
        ['invoice_id' => $invoiceId],
        new ServiceOperationOptions(waitTimeoutSeconds: 30, targetNamespace: 'billing'));

    return $call->responsePayload;
} catch (ServiceOperationFailed $failure) {
    return ['call_id' => $failure->serviceCallId, 'error' => $failure->failureType];
}
```

The worker's token needs the permission for it. With `wait_for=accepted`, the workflow goes on as soon as the call is accepted. A call can't be part of a group or a scope.
