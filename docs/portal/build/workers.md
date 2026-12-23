---
layout: layout.njk
title: Workers
description: Register, run, supervise, scale, and observe managed Durable Workflow PHP workers.
lead: A worker is a long-running PHP process that advertises type names, polls one task queue, replays workflows, runs activities, and heartbeats its registration.
previous:
  label: Workflows & activities
  url: /build/workflows-activities/
next:
  label: Signals, queries & updates
  url: /build/messages/
---
## Register every handler before polling

Choose one registration style for each handler. Attribute discovery is the
preferred class-oriented path; direct registration is useful when an
application already produces callables.

<div class="choice-grid registration-options">
  <div class="choice">
    <h3>Discover attributed classes</h3>
    <p><code>register()</code> discovers every <code>#[Workflow]</code> and <code>#[Activity]</code> method in the supplied services.</p>
    <pre><code class="language-php">final class OrderWorkflow
{
    #[Workflow('orders.process')]
    public function run(WorkflowContext $context): array
    {
        $reservation = $context->activity('orders.reserve');

        return ['reservation' => $reservation];
    }
}

final class OrderActivities
{
    #[Activity('orders.reserve')]
    public function reserve(ActivityContext $context): array
    {
        // ...
    }
}

$worker = Worker::create($client, 'orders')
    -&gt;register(OrderWorkflow::class, OrderActivities::class);</code></pre>
  </div>
  <div class="choice">
    <h3>Register direct callables</h3>
    <p>Name each protocol type explicitly when handlers are generated or already available as callables.</p>
    <pre><code class="language-php">$worker = Worker::create($client, 'orders')
    -&gt;registerWorkflow(
        'orders.process',
        $orderWorkflow,
    )
    -&gt;registerActivity(
        'orders.reserve',
        $reserveInventory,
    );</code></pre>
  </div>
</div>

`register()` validates all supplied services before the worker contacts the
runtime. Passing an un-attributed class raises `InvalidWorkerDefinition` before
registration or polling begins. Add a Durable Workflow handler attribute, or
use the direct callable API instead.

Handler registration configures this PHP object. `run()` separately registers
the worker with the runtime before its first poll.

Add the other handler types to the same worker before starting its loop:

```php
$worker = new Worker(
    client: $client,
    taskQueue: 'orders',
    buildId: getenv('APP_RELEASE') ?: null,
);

$worker
    ->declareSignal('orders.process', 'approve')
    ->registerQuery('orders.process', 'status', $statusQuery)
    ->registerUpdate('orders.process', 'change-address', $addressUpdate);

$worker->run();
```

Workflow and activity type names are protocol identities. Keep them stable even when PHP class names or namespaces change. Duplicate registrations fail during bootstrap rather than becoming order-dependent.

## One task queue is one routing boundary

Scale a queue by starting more workers with the same registered types and a compatible build ID. Split queues when work needs different dependencies, resource limits, deployment cadence, or trust boundaries.

Do not send a workflow to a queue that has no compatible workflow handler. Inspect `listWorkers()` and `describeTaskQueue()` before assuming a deployment received traffic.

An activity option such as `['queue' => 'payments-v2']` selects the queue of a newly scheduled activity execution. The runtime stores that resolved queue. Pending activities, their retries and repaired tasks keep it. Changing a worker's `taskQueue` does not move recorded work, and existing workflow runs keep their own workflow queue. Retain compatible workers on old queues while those dependencies remain. Follow the [recorded-queue transition and diagnostics procedure](https://durable-workflow.com/docs/polyglot/task-matching-dispatch/#recorded-activity-queues).

## Run a series of activities on one worker

A worker session keeps a series of activities on the worker that holds the
session, for work that leaves state on one host, such as a downloaded model or
a scratch directory. Give each activity the same `worker_session` option:

```php
use DurableWorkflow\Worker\WorkerSessionOptions;

$session = (new WorkerSessionOptions(
    'render-'.$order['id'],
    requirements: ['gpu:nvidia-l4', 'fs:documents'],
))->toWire();

$frames = $context->activity('render.frames', [$order['id']], ['worker_session' => $session]);
$context->activity('render.encode', [$frames], ['worker_session' => $session]);
```

The Server offers a session's activities only to a worker whose registration
lists every one of its `requirements`. Name what a worker offers with
`sessionCapabilities`, and cap how many sessions it holds at once with
`maxConcurrentWorkerSessions`:

```php
Worker::create(
    $client,
    'render',
    sessionCapabilities: ['gpu:nvidia-l4', 'fs:documents'],
    maxConcurrentWorkerSessions: 4,
)->register(RenderActivities::class)->run();
```

- **Capability names.** Each is 1 to 255 bytes of UTF-8 without surrounding
  whitespace. It can't be a protocol capability the worker declares itself,
  such as `query_tasks`, or start with `activity_`, `avro_json_`,
  `cancellation_scope`, `prepared_local_`, `sdk_`, `worker_session` or
  `workflow_`. Repeats are dropped. A name the worker refuses throws
  `InvalidArgumentException` from the constructor, before registration.
- **Matching.** A worker may list more capabilities than a session requires.
  A worker that lacks one never receives the session's activities, and the
  Server refuses to open the session on it with `409
  session_requirements_not_met`, naming the `missing_requirements`.
- **Limit.** `maxConcurrentWorkerSessions` is at least 1. Left at `null`, the
  registration sends 10, Native's default. A worker at its limit is refused
  one more session with `409 worker_session_limit_exceeded`.

In Laravel, set `worker.session_capabilities` and
`worker.max_concurrent_worker_sessions` in `config/durable-workflow.php`. In
Symfony, set `session_capabilities` and `max_concurrent_worker_sessions` under
`durable_workflow.worker`.

## Staged workflow patches

Pass `supportedPatchIds` to the worker when it can replay those patch IDs.
An empty list registers for tracked workflow turns before you introduce a
patch. Omit the option to keep ordinary registration.

```php
$worker = Worker::create($client, 'orders', supportedPatchIds: ['shipping-rate']);
```

Use the same ID in the workflow, for example
`$context->patched('shipping-rate')`. The worker negotiates tracked protocol
1.24 with a supporting Native Server. A Server that does not offer the
capability gets ordinary registration. On that Server a declared patch keeps
the legacy branch and records no marker until the Server negotiates staged
patches, as in the Go, Python and Rust SDKs. A run that already recorded a
decision replays it. A registered worker releases a tracked claim with an
unknown recorded patch so a compatible worker can take it.

Enable workflow turn enrollment for the rollout and stage the patch inactive.
Deploy compatible workers that advertise the patch ID, then activate it for the
queue. Keep the previous branch while runs can still replay it. Follow the
[staged workflow patch runbook](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/staged-workflow-patches.md)
for the activation checks and deprecation sequence.

A worker using tracked turns completes activities through the ordinary
path and applies the result in the subsequent workflow claim.

## SDK behaviour flags

A worker that negotiates tracked turns also reads SDK behaviour flags. When
the Server advertises `sdk_behavior_flags_reader` at protocol 1.24, the
worker offers it in its registration with `workflow_task_turns`. A
registration that does not acknowledge the offer fails with
`sdk_behavior_flags_reader_registration_mismatch`. Without
`supportedPatchIds` the worker negotiates no tracked turns and is not a
reader, so a Native Server keeps flagged runs away from it and it still takes
ordinary work.

A flag recorded by one logical turn applies to every later turn of that run,
and turns up to and including the recording turn replay without it. This
release knows no flags. If a claim's effective flags include one it does not
know, the worker releases the claim as `unsupported_sdk_behavior_flag` before
any workflow code runs. The task keeps its retry budget, and a worker that
knows the flag continues the run. Queries and update validations refuse such
a snapshot with the same reason. Offline replay with `Replayer` raises
`UnsupportedSdkBehaviorFlag`, which names the flag and the first logical turn
it affects. A history that ends at the recording turn still replays. Go, PHP,
Python and Rust read flags the same way; see the
[flag lifecycle guide](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/sdk-behavior-flags.md#introduce-enable-and-retire-a-flag).


## Let the managed loop own the protocol

`Worker::run()` registers, negotiates heartbeat cadence, polls workflow/activity/query tasks, renews workflow-task leases, and reports terminal outcomes. Typed transient poll pressure is retried with capped backoff while registration heartbeats and shutdown checks remain responsive.

An untyped outage does not stop the Worker either. That covers a connection that is refused, reset or timed out; a 502/503/504 with no protocol body; a 503 `storage_unavailable` or `backend_unavailable`, for example while the Server's database warms up; and any 5xx or 429 with `retryable: true`. The Worker retries using the schedule all SDKs share: 0.25 s doubling to a 4 s cap, with full random jitter. This applies to polls, and to any request that fails a tick, such as a completion; the Server re-delivers a claimed task when its lease ends. When a poll gets a protocol refusal or an explicit `retryable: false`, the Worker stops. A 401 or 403 stops it only after a while, see [A refused token](#a-refused-token). It logs `worker.fatal_failure` before `run()` rethrows. An error that concerns a single task doesn't stop it, as the next section describes.

**Startup and long outages.** A Worker started while the Server or its load balancer is unavailable keeps retrying registration on the same schedule instead of exiting. Registration is safe to repeat: the Server accepts the same worker ID registering again. An outage that lasts 60 s is reported as a `worker.outage_persisting` error, then every 5 minutes until a request succeeds.

**Cluster info.** Reads of `GET /api/cluster/info` are read-only, so any outage of them is retried: a refused, reset or timed-out connection, or any 5xx or 429 unless it says `retryable: false`. At startup, a Worker that needs discovery waits for it as it waits for registration. While running, the transport keeps the last payload policy it discovered and tries discovery again later. If it has none yet, the request that needed it is not sent and is retried. A lasting outage is reported as `worker.outage_persisting`.

**A lowered payload limit.** If the Server refuses a completion for its size (`413 payload_too_large`), for example because its inline limit was lowered after the Worker read it, the Worker reads the payload policy again, encodes the same outcome under it (externalising large values when storage is configured) and sends it once more. The result is never recomputed. An activity result that is still too large fails the attempt as a non-retryable `ActivityResultTooLarge`; the Worker keeps running.

**Completions.** A completion that meets an outage is retried with the same attempt fence on that schedule. With activity lease maintenance, the retries stop when the claim's grant ends; without it, they stop after a bounded number of attempts. A worker that was asked to stop has [its own limit](/operate/graceful-shutdown/#when-the-server-is-away-during-a-stop). Retrying is safe: the Server records one outcome per attempt. A retry of a completion the Server already committed is answered `409 stale_attempt` with `recorded: false` and the attempt `completed`, and the Worker treats that as its own committed completion. A result that cannot be published before the retries end is logged as `worker.outcome_unpublished` and left to the Server, which re-delivers the attempt when its lease ends. It is never reported as an activity failure.

**Running activities.** An outage doesn't stop a running activity. With `enableCooperativeCancellation: true`, the Worker asks the Server about once a second whether the activity may continue. When it gets no answer, it logs `worker.activity_observation_unanswered` once, keeps the activity running and asks again with a delay of up to 5 seconds, so a cancellation is noticed soon after the Server is back. The Worker stops the activity when the Server refuses it, or shortly before the lease it last renewed ends, because the Server may then start another attempt. If the Server answers that the Worker's registration was superseded, the running activity still finishes and reports before `run()` ends.

Without that option, the activity's callback runs inside the Worker process, so the Worker can't stop it. If an outage lasts longer than the activity's lease (5 minutes), the Server starts another attempt while the first is still running. Both can then run to the end side by side, and only the new attempt's result counts. With the option on, the old attempt stops first. Only a Worker process that was frozen past its lease can still overlap with the new attempt, for about a second after it resumes. Make every activity with a retry policy safe to run twice.

### A refused token

- **A worker that starts** with a token that the Server refuses (401 or 403) stops at once with an error and a non-zero exit code.
- **A running worker** goes on: a proxy can have a short fault, and a token can change. It logs `worker.token_refused` with the kind of request and the status, never the token, and tries again after a growing delay of up to 4 seconds.
- **After 5 minutes** of refusals for one kind of request, for example activity polls or the worker heartbeat, it stops with an error and a non-zero exit code. Only a success of the same kind starts the 5 minutes again.

Change the time with `refusedTokenTimeout`, in seconds. In Laravel it's `DURABLE_WORKFLOW_REFUSED_TOKEN_TIMEOUT`, in Symfony `worker.refused_token_timeout`. Zero stops the worker at the first refusal.

A worker reads its token when it starts. After you change the token, restart the worker.

### Changed arguments

After a code change, an open run can reach a recorded activity with other arguments. By default, the worker goes on with the recorded result. With `changedArguments: ChangedArguments::Warn`, it logs a warning that names the activity and the changed fields. With `ChangedArguments::Block`, it fails the workflow task, and the run waits for a worker with matching code. In Laravel, set `DURABLE_WORKFLOW_CHANGED_ARGUMENTS`, in Symfony `worker.changed_arguments`.

Find such changes before the deployment with a [replay test](/build/testing/#replay-recorded-runs).

### One failing task doesn't stop the worker

Once `run()` has claimed a task, an error in that task fails or skips only that task. The worker logs it and polls again. It stops only when the Server refuses the worker itself: its registration, its protocol version or, for [longer than 5 minutes](#a-refused-token), its token.

| What goes wrong | What the worker does | What happens next |
| --- | --- | --- |
| An activity throws, also when its own `Client` call was refused | Fails the attempt | The activity's retry policy decides |
| A query handler throws | Fails the query | The caller gets the error |
| The workflow's code no longer matches its history | Fails the workflow task | The run waits. Deploy matching code, then [repair the run](https://durable-workflow.com/docs/failures-and-recovery) |
| The Server refuses a workflow's commands, for example a queue name over 255 characters | Fails the workflow task | The Server retries it after about 1, 2, 4, 8, 16, 32 and then every 60 seconds. Fix the code and deploy it, and the run continues |
| A stored payload of a task is missing or damaged | Fails the task | The Server retries it in the same way. An activity follows its retry policy |
| An activity's attempt is already closed, or has a different result (409 `stale_attempt`, `conflicting_completion`) | Logs an error and reports nothing | The Server keeps what it has. For a different result, check whether two workers use the same worker ID |
| The Server refuses to admit an activity | Skips the attempt | The Server offers it again when the reservation ends |
| A task can be neither finished nor failed | Leaves the task and waits up to 4 seconds | The Server hands it out again when its lease ends |

For a task that failed, the log has `worker.handler_failed`. For one that was left, it has `worker.task_abandoned`. Both name the workflow ID, the run ID, the task and the error. Alert on them: a run that keeps failing doesn't show up as a stopped worker.

This applies to `run()` and to the Laravel and Symfony worker commands. `tick()` has no loop to protect and still throws these errors to its caller.

PHP can't catch everything. See [errors that end the process](#errors-that-end-the-process).

### Let a cancelled workflow clean up

By default, a PHP worker can't process a cancellation request. The run then waits until its cleanup time is over and closes without its cleanup. Turn on cooperative cancellation on every worker of the task queue:

| Worker | Setting |
| --- | --- |
| Plain PHP | `new Worker(..., enableCooperativeCancellation: true)` |
| Laravel | `DURABLE_WORKFLOW_COOPERATIVE_CANCELLATION=true`, or `worker.cooperative_cancellation` in `config/durable-workflow.php` |
| Symfony | `durable_workflow.worker.cooperative_cancellation: true` |

Then ask for the cancellation with `requestCancellation()`:

```php
$handle->requestCancellation('Customer cancelled', cleanupTimeoutSeconds: 120);

// By workflow ID, with the plain client:
$client->requestWorkflowCancellation($workflowId, 'Customer cancelled');

// By workflow ID, with the Laravel facade or client:
DurableWorkflow::requestCancellation($workflowId, 'Customer cancelled');
```

**`cancel()` is different:** it closes the run at once, without its cleanup. So does `cancelWorkflow()` on the client.

**When the workflow waits in `select()` or `all()` for a condition or a child workflow,** put a cancellation scope around the wait, and the cleanup into a shield. Without the scope, the Server can't deliver the cancellation, and the run closes without its cleanup:

```php
try {
    $first = $context->cancellationScope(fn () => $context->select([
        'approved' => $context->deferCondition(fn (): bool => $context->signals('approve') !== [], 'approved'),
        'too late' => $context->deferTimer('2 days'),
    ]))->key;
} catch (WorkflowCancelled $cancelled) {
    $context->cancellationShield(fn () => $context->activity('release-order', [$orderId]));
    throw $cancelled;
}
```

- **One condition with a time limit needs no scope:** `$context->waitCondition($condition, 'approved', '2 days')`.
- **An `all()` of conditions only** can't be cancelled after a signal, not even in a scope. Wait for one condition that checks everything.

It needs the `pcntl` and `posix` extensions, so it doesn't work on Windows. It also turns on [cancellation scopes](/build/workflows-activities/).

**Run at least two worker processes per task queue.** A PHP worker does one task at a time. If your only worker is busy with an activity when its run is cancelled, nobody can tell the workflow about it. The cleanup starts only when that activity ends. If the cleanup time is over first, the run closes without its cleanup. With more long activities than workers, the same happens, so keep one process free for workflow tasks.

**Each activity then runs in its own child process.** That is how the worker can stop it in the middle of a query or a `sleep()`. For your handlers it means:

- **Memory isn't shared back.** A static property or a cached value that an activity changes is lost when it ends.
- **Each activity opens its own connections.** A child must not use a connection that the worker had already opened: both would read from the same socket. The Laravel bridge takes care of database and Redis connections, also when the cache or the queue uses them. The Symfony bridge takes care of Doctrine connections, except those with the `persistent` option. The worker's own connections and open transactions aren't touched.
- **No destructor runs when the activity ends.** Close files and send buffered data before your handler returns. Shutdown functions run only after `exit()` or a fatal error.
- **A stopping worker finishes its activity first.** Limit the wait with `shutdownTimeoutSeconds`. Read [Graceful shutdown](/operate/graceful-shutdown/).
- **Don't call `exit()` in an activity.** The worker can't report a result or an error then. The attempt ends with its `start_to_close_timeout`, or without one, when its lease ends.

**Other connections are up to you.** This concerns clients that already sent a request or connected in the worker process, for example in a service provider, in workflow code or in a query handler: Memcached, message brokers such as Beanstalkd or RabbitMQ, HTTP and gRPC clients that keep connections open, and log handlers that write to a socket. Create them inside the activity, or replace them in a listener for `DurableWorkflow\Bridge\Event\ActivityProcessStarted`. The Laravel and Symfony bridges dispatch it in the child process before each activity:

```php
use DurableWorkflow\Bridge\Event\ActivityProcessStarted;
use Illuminate\Support\Facades\Event;

Event::listen(ActivityProcessStarted::class, function (): void {
    static $inherited = []; // Keeps the old client: its destructor could close the shared connection.

    if (app()->resolved(BrokerClient::class)) {
        $inherited[] = app(BrokerClient::class);
        app()->forgetInstance(BrokerClient::class);
    }
});
```

### Activity continuations

After a successful activity, a worker can replay the run with that result and
send the next workflow commands with the activity completion. The Server
commits the result and the commands together when the run's history still
matches, so a step needs one write instead of two.

The `enableActivityContinuation` option of `Worker::create()` and the `Worker`
constructor selects the behavior. Laravel and Symfony workers read it from
`worker.activity_continuation`:

| Value | Server advertises v1 and v2 | Server advertises only v1 | Server without the capability |
| --- | --- | --- | --- |
| omitted (`null`, the default) | version 2 | ordinary completion | ordinary completion |
| `true` | version 2 | version 1 | ordinary completion |
| `false` | ordinary completion | ordinary completion | ordinary completion |

With the option omitted, the worker uses version 2 only when the Server
negotiates it, as described in
[Activity continuation version 2](#activity-continuation-version-2). In every
other case it completes activities the ordinary way and never sends a
version 1 request. Set `false` to keep the ordinary completion everywhere:

```php
$worker = Worker::create($client, 'orders', enableActivityContinuation: false);
```

In Laravel, set `DURABLE_WORKFLOW_ACTIVITY_CONTINUATION=false` or
`worker.activity_continuation` in `config/durable-workflow.php`. In Symfony, set
`activity_continuation: false` under `durable_workflow.worker`.

Set `true` only when you also want version 1 on a Server that does not
advertise version 2. Version 1 raised batch wall time by 24–49% under load.
[Version 1 benchmark](https://github.com/durable-workflow/server/issues/1078#issuecomment-6827690149)

In the published-artifact benchmark of 200 five-step workflows on MySQL with
six workers, version 2 cut median batch wall time by 27–29% and median commits
per workflow from about 26 to 12. Thirty sequential workflows finished 8–18%
faster.
[Version 2 benchmark](https://github.com/durable-workflow/server/issues/1181#issuecomment-7236357754)

Continuations support sequential remote activities, timers, workflow
completion and version markers. Local activities, parallel groups, selections,
cancellation scopes, message cursors/waits and update/cancellation state keep
ordinary execution. If workflow code reads business time at or after the
speculative result, the worker abandons speculation because only the Server can
assign that event's time. It does not repeat the activity callback. Workers
with interceptors and workers with payload protection also keep the ordinary
completion, whatever the option says.

A continuation changes how the worker reports a step, not the history it
records. Runs started with any setting replay with any other setting, and
workers with different settings can serve one queue. A Server that does not
implement version 2 refuses a version 2 request before writing anything, and
the worker then sends the ordinary completion. You can upgrade or downgrade
the Server while workers run with the default.

### Activity continuation version 2

A native Server that implements version 2 advertises it inside the same
capability, as `supported_versions` containing `2` and a `v2` member. The
worker uses version 2 when all of these hold:

- `enableActivityContinuation` is not `false`;
- the `v2` member is well formed, with `version` exactly `2` and the expected
  `complete_endpoint`;
- the registration negotiated sticky history suffixes;
- no worker interceptors are configured;
- the client has no payload protection;
- the worker registers at least one activity.

A malformed `v2` member turns off version 2 only. A Server refusal with
`unsupported_continuation_version` turns off version 2 until the worker
registers again. In both cases, and when version 2 is not advertised, the
worker falls back to version 1 only when `enableActivityContinuation` is
`true`. Otherwise it sends the ordinary completion.

Version 2 speculates from the worker's sticky cache and never asks the Server
for history:

1. A workflow task completion with a cached boundary asks for
   `continuation_tail`. The Server answers with the events it wrote after that
   boundary. With a tail requested, the carried activity poll leases only an
   activity this completion created.
2. The worker appends the tail only when it continues the cache exactly. A tail
   that does not continue the cache evicts the run's entry. An omitted tail
   (over a Server budget, or `tail_unavailable` on a retry) keeps the old
   boundary, and so does an empty tail at that boundary. Each appended tail
   renews the entry's TTL, so a long chain of accepted steps keeps its cache.
3. After an activity succeeds, the worker sends version 2 only when the cache
   starts with `WorkflowStarted`, is contiguous, and ends in this attempt's
   `ActivityStarted`. It also needs a reserved workflow poll slot, and the
   replay with the result must pass the version 1 checks. Otherwise it sends
   the ordinary completion, which costs nothing extra.
4. An accepted answer returns the next tail and may carry the next activity,
   which the worker runs in the same tick. After 16 such activities in one
   tick, the request carries no activity poll, so the tick ends and query and
   workflow polls get a turn.

Answers follow the
[contract](https://github.com/durable-workflow/server/blob/main/docs/contracts/activity-workflow-continuation-v2.md):

- **Decline.** The result is recorded. The worker processes the carried
  workflow poll answer. It evicts the cache entry for
  `cache_identity_mismatch` and `run_not_open`, and keeps it for every other
  reason.
- **Refusal** (a 4xx, or 500 `invalid_continuation_receipt` or
  `history_invariant_violated`). Nothing was written, so the worker sends the
  ordinary activity completion with the same carried workflow poll. The two
  500 reasons also evict the cache entry and log an error. 409 `stale_attempt`
  and `conflicting_completion` mean that this attempt is already closed or has
  another result. The worker logs them and sends nothing more.
- **Unknown outcome** (another 5xx, or a transport failure). The worker resends
  the identical request on the completion retry schedule, never an ordinary
  completion. A retry that outlasts its attempts is logged as
  `worker.outcome_unpublished`, and the Server re-delivers the attempt when
  its lease ends.

Diagnostics: `worker.activity_continuation` (with `version`, `outcome`,
`reason` and `tail`), `worker.activity_continuation_skipped`,
`worker.activity_continuation_refused`,
`worker.activity_continuation_tail_rejected` and
`worker.activity_continuation_tail_refused`.

### Poll timeouts and early disconnects

When the Server advertises `task_delivery`, the managed worker negotiates
offer/accept delivery. Receiving an offer does not reserve a task or start an
activity attempt. The SDK accepts the selected offer before running a handler.
If that response is lost, it retries the same packet and poll identity until
the Server confirms the claim or refuses it. The refusal can be expiry, a
rolled-back acceptance (unclaimable, ended lease, or conflicting offer), or
loss of registration authority. A retryable read-key outage on one replica
keeps the packet for a later replay. Without a definitive answer, the worker
releases the packet 30 seconds after its deadline and starts a new poll; a
claim that did commit expires and is redelivered.
After acceptance begins, an older node returning an error cannot switch that
poll to legacy delivery. If a node returns `404` or `405` for the offer route
before any packet is selected, the worker uses legacy polling for the rest of
that registration. A temporary `503 task_offer_issuance_unavailable` is
retried with backoff. A lease carried by a task completion is recovered
through the legacy poll route, where the Server bound it.
Servers without this capability continue using the existing poll protocol.
During acceptance, stop/drain hints and malformed replies retain that packet.
Only the protocol's closed HTTP `409` refusal shapes can release it or end
the original registration; a later replacement registration is preserved.

With the default cURL transport, supporting Servers send progress during idle
worker polls. Progress keeps an idle connection active while the complete
request remains bounded to the requested wait plus five seconds. Ordinary polls
honor a shorter injected Guzzle timeout. Cooperative polls retain their explicit
request budget. Older Servers continue returning ordinary JSON. Opaque PSR-18
clients retain ordinary JSON and their configured policies.

Keep proxy timeouts longer than the configured poll wait. A worker warning
named `worker.poll_ended_early` reports the observed duration and configured
wait when a connection failure or gateway cutoff ends a poll early. Inspect
the proxy and client timeout settings named in its remediation. Configure the
worker's PSR logger or diagnostic listener to collect these warnings.

### Large payloads on slower connections

Cooperative workers supervise external payload downloads while bytes arrive and
while the connection waits. Worker presence and workflow lease renewal use short
control requests. Activity status checks observe ownership and cancellation
without recording application heartbeats. Query leases and original cancellation
cleanup deadlines continue to limit loading.

The default transport allows 30 seconds for each supervised payload download.
Select a larger finite transfer timeout when your connection needs it:

```php
$client = new Client(
    baseUri: $serverUrl,
    transport: new Psr18Transport(payloadTransferTimeoutSeconds: 180),
);
```

The transfer timeout accepts 1 through 900 seconds. It does not extend a run,
activity, query, explicit request, or cancellation cleanup budget. Control RPCs
retain their bounded timeouts. A partial, unauthorized, or invalid body is
discarded before handler dispatch. Custom transports can implement the optional
`BoundedProgressPayloadTransport` interface to provide the same supervised
streaming support.

After a transient registration-heartbeat failure, the managed loop refreshes
that existing registration before acquiring another task. An already acquired
task continues without waiting for that retry. Server fencing, stopped and
draining responses remain authoritative, and the worker does not register again
to bypass them.

### Query execution authority

Query loading, preparation and result submission share the original query
deadline. On protocol 1.20 runtimes that advertise `query_task_authority`, a
bounded transport also observes the original claim without renewing its lease.
The worker checks ownership before entering the handler and discards a late
result. Registration heartbeats do not extend query authority.

Require this mode before registration when your application needs it:

```php
$worker = Worker::create(
    $client,
    'orders',
    requireQueryTaskAuthority: true,
);
```

This option refuses an unsupported runtime, protocol or transport before
registration. The default `Psr18Transport` supports bounded requests with Guzzle
and cURL. Custom transports must provide bounded requests and supervised payload
progress to bound external loading as well.

Without the option, protocol 1.19 and unbounded transports keep their compatible
mode. The worker enforces timing actually supplied in the delivery and reports
`worker.query_authority_unavailable` when live observation is unavailable. A
legacy delivery without timing cannot establish the original caller deadline.
Protocol 1.19 never calls the status endpoint.

Synchronous PHP handlers already running cannot be safely interrupted. Keep query
handlers short and avoid side effects. The worker checks authority again before
submitting their result. Transport timeouts use whole seconds. If the remaining
budget cannot cover bounded control I/O, the worker abandons that claim without
extending its deadline. Direct `Client` completion and failure calls retain the
Server's receipt and terminal-state semantics.

Keep `run()` inside your CLI command or supervised process:

```php
$worker->run(pollTimeoutSeconds: 1);
```

The supervisor starts the process and delivers shutdown signals. The managed
loop owns registration, heartbeat state and deregistration. Laravel and Symfony
applications can use their supplied [Laravel](/frameworks/laravel/) or
[Symfony](/frameworks/symfony/) worker commands.

`tick()` performs one polling iteration. It does not establish or close that
worker lifecycle. A fresh worker using `tick()` directly has no managed
registration; calling a low-level client registration method does not initialize
the Worker's heartbeat or cleanup state. Use `run()` for application workers.

The lower-level `poll*TaskResponse()` APIs are for adapters that intentionally own lease, attempt, completion, and failure semantics. Application workers should prefer the managed loop.

## Supervise the process

Run one process per container or a bounded number under systemd, Supervisor, Kubernetes, Laravel process management, or Symfony Process. A production supervisor should:

- restart unexpected exits with backoff;
- deliver `SIGTERM` and allow a drain window;
- report the worker build ID and task queue;
- cap memory, and start a new process when a worker [stops at its limit](#let-a-worker-stop-by-itself);
- keep client and worker credentials separate.

<div class="warning"><strong>Do not daemonize in a web request</strong><p>Workers need a real process lifecycle. Start them through your platform's process supervisor, not a controller, queue callback, or request shutdown hook.</p></div>

### When you need a second worker process

A worker process does one task at a time. While it runs a long activity, every other task on its queue waits: other workflows, signals, updates and queries. Start another process with the same command as soon as an activity takes longer than others may wait:

```bash
php worker.php
```

Under Supervisor, set `numprocs`, for example to 4. Under Kubernetes, raise `replicas`. With `enableCooperativeCancellation: true`, run at least two processes: one of them has to be free to tell a waiting workflow about its cancellation.

If the long activities would fill every process, give them a task queue and workers of their own.

### Errors that end the process

Some errors end a PHP process, and no code can catch them: running out of memory, `exit()` or `die()` in a handler, a crash in an extension, or the system killing the process. The worker can't report the task it held. The Server notices when the task's lease or timeout ends. It then gives a workflow task to a worker again, and an activity if its retry policy has attempts left. Without a retry policy, the activity fails.

So run every worker under a supervisor that always starts it again. With systemd:

```ini
[Service]
ExecStart=/usr/bin/php /srv/app/artisan durable-workflow:work
Restart=always
RestartSec=2
TimeoutStopSec=330
```

Supervisor needs `autorestart=true`. In Kubernetes, a Deployment restarts its containers. Set `TimeoutStopSec`, or your platform's equivalent, longer than your longest activity.

How often the process ends depends on where the error is:

- **In an activity:** once per attempt, until the retry policy is used up. Set `start_to_close_timeout`. Without a timeout, the Server waits for the lease to end, up to 5 minutes, before it starts the next attempt.
- **In an activity, with `enableCooperativeCancellation: true`:** the worker keeps running. Activities then run in a child process, and only that child ends.
- **In workflow code:** about every 30 seconds, until you deploy a fix or terminate the run. Workflow code has no retry limit. Other runs continue between the restarts.

The worker can't log which run it held. Compare the time of the exit with the last workflow or activity start in the Server's history, or log the workflow ID at the start of heavy handlers.

### How much memory a worker needs

A worker loads the whole history of a run to continue it, so the longest history decides how much memory the process needs. Measured with SDK 3.64.1 on Server 3.74.0, for a run that received signals of a few bytes:

| Events in the run's history | Highest memory use |
| --- | --- |
| 1,000 | 27 MB |
| 2,500 | 49 MB |
| 5,000 | 86 MB |
| 6,400 | 103 MB |

Payloads count on top, with several times their own size: 2,500 events with 1,000 bytes each needed 64 MB instead of 49. Your application's own memory comes on top as well.

The worker also keeps the histories of up to 100 recent runs for 5 minutes, so that it doesn't have to load them again. That took about 6 KB per event: 50 MB for 20 open runs with 400 events each. If you have many long runs, lower `stickyCacheCapacity`. In the Laravel and Symfony configuration it's `worker.sticky_cache.capacity`.

What to set:

- **`memory_limit`:** PHP's default of 128 MB fits runs of up to about 2,500 events. Use 256 MB for longer runs, and 512 MB if they carry large payloads or if one worker serves many of them.
- **Shorter histories:** let a run continue as new long before 10,000 events. On Server 3.74.0, a run with more than 10,000 events can't take another step: it can only complete or continue as new. The Server recommends continuing as new at the same number, which can be too late. [Continue as new when the Server recommends it](/build/workflows-activities/#continue-as-new-when-the-server-recommends-it) shows how to make the recommendation come earlier.

If one history needs more than the limit, every worker that picks up the run ends with `Allowed memory size of ... bytes exhausted`. The Server gives the task to a worker again after its lease ends, and that worker ends too. Raise `memory_limit` to let the run continue.

### Let a worker stop by itself

If your handlers leak memory, let the worker end before it runs out. It finishes its current task, deregisters and ends with exit code 0. Your supervisor then starts a fresh process.

| Stop | Plain PHP | Laravel and Symfony command |
| --- | --- | --- |
| after a number of tasks | `$worker->run(maxTasks: 1000)` | `--max-tasks=1000` |
| after a time in seconds | `$worker->run(maxSeconds: 3600)` | `--max-time=3600` |
| at a memory limit in megabytes | `$worker->run(maxMemoryMegabytes: 200)` | `--memory=200` |

All three are off by default, and you can combine them.

- **Restart after exit code 0 too:** that's `Restart=always` in systemd and `autorestart=true` in Supervisor. A Kubernetes Deployment always does it. If a container ran for less than 10 minutes, Kubernetes waits longer before each restart, so choose the limits high enough.
- **Run at least two processes,** so that one keeps working while the other starts.
- **The memory limit is checked after a task.** Set it well below PHP's `memory_limit`, so that the largest history still fits in between. Neither this nor the time limit interrupts a long activity.
- **Every kind of task counts:** workflow, activity and query tasks.
- **Runs aren't affected.** The next worker loads their histories from the Server again.

The worker logs `worker.limit_reached` with the limit and its current values.

For a Laravel application with PHP's `memory_limit` at 256 MB:

```ini
# systemd: /etc/systemd/system/orders-worker@.service, start with orders-worker@1, orders-worker@2
[Service]
WorkingDirectory=/srv/app
ExecStart=/usr/bin/php artisan durable-workflow:work --max-tasks=1000 --memory=200
Restart=always
RestartSec=1
TimeoutStopSec=60
```

```ini
; Supervisor
[program:orders-worker]
directory=/srv/app
command=php artisan durable-workflow:work --max-tasks=1000 --memory=200
process_name=%(program_name)s_%(process_num)02d
numprocs=2
autorestart=true
stopsignal=TERM
stopwaitsecs=60
```

```yaml
# Kubernetes: a Deployment restarts the container after every exit
spec:
  replicas: 2
  template:
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: orders-worker
          image: registry.example.com/orders:1.4.0
          command: ["php", "artisan", "durable-workflow:work", "--max-tasks=1000", "--memory=200"]
          resources:
            limits:
              memory: 384Mi
```

### When the registration on the Server is gone

A worker can lose its registration while it runs:

- The process stood still for too long, for example because the computer slept or the network was cut.
- The Server started with an empty database, for example after `docker compose down -v`.

`run()` then drops the tasks it held, registers again and goes on. It prints one line about it, logs `worker.reregistering` and `worker.reregistered`, and increments `durable_workflow_worker_reregistrations`. If that happens several times in a row, it waits longer each time, up to 60 seconds.

An activity that is running at that moment finishes, and the worker sends its result. If the Server has no record of the activity anymore, the worker logs `worker.activity_unknown`, and the result isn't recorded. With `enableCooperativeCancellation: true`, the worker stops such an activity early.

With `stopOnStaleRegistration: true`, the worker stops after it stood still, and your supervisor starts it again. If the Server doesn't know the worker at all, it registers again in any case.

## Observe worker health

On the command line, a worker prints one line when it's ready, with the Server, the namespace, the task queue and the registered types. After that it prints warnings, errors and one line for each task that failed, on standard error. It prints nothing for a task that worked. Pass your own `logger` to replace this output, or a `Psr\Log\NullLogger` to turn it off.

Use Server visibility to verify registration freshness, build compatibility, and queue depth. Treat “the process exists” and “the worker is admitted and polling” as different health checks.
