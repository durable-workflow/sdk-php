---
layout: layout.njk
title: Workers
description: Register, run, supervise, scale, and observe managed Durable Workflow PHP workers.
lead: A worker is a PHP process that keeps running. It asks the Server for tasks from one queue and runs your workflows and activities.
previous:
  label: Workflows & activities
  url: /build/workflows-activities/
next:
  label: Signals, queries & updates
  url: /build/messages/
---
## Register your workflows and activities

Register classes with attributes, or name the types yourself and pass callables:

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

Signals, queries and updates belong to the same worker:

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

**Keep the type names when you rename a class.** Running workflows and the Server know a workflow or an activity by
its type name.

## One worker, one task queue

A worker takes tasks from one queue. Start more workers with the same handlers to get more done at a time. Use a
second queue when work needs other extensions, more memory or its own deployment.

To run an activity on another queue, name it: `['queue' => 'payments-v2']`. An activity that's already scheduled
stays on its queue, also for its retries. So keep a worker on the old queue until it's empty.
[Move work to another queue](https://durable-workflow.com/docs/polyglot/task-matching-dispatch/#recorded-activity-queues)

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

- **Names:** 1 to 255 bytes, without spaces around them. Names that the SDK uses itself, such as `query_tasks`, are
  refused with an `InvalidArgumentException`.
- **Matching:** the worker needs every name in `requirements`, and may offer more.
- **Limit:** without `maxConcurrentWorkerSessions`, a worker holds up to 10 sessions.
- **When the worker stops:** the next worker takes over its sessions, unless they have `allowReacquireAfterFailure: false`.
  `WorkerSession::close()` ends one for good.

In Laravel, set `worker.session_capabilities` and
`worker.max_concurrent_worker_sessions` in `config/durable-workflow.php`. In
Symfony, set `session_capabilities` and `max_concurrent_worker_sessions` under
`durable_workflow.worker`.

## Staged workflow patches

A staged patch lets you deploy new workflow code everywhere first, and turn it on for the queue later. Name the patches
that this worker's code knows, and ask for one in the workflow with `$context->patched('shipping-rate')`:

```php
$worker = Worker::create($client, 'orders', supportedPatchIds: ['shipping-rate']);
```

In Laravel, set `worker.supported_patch_ids` in `config/durable-workflow.php`. In Symfony, set `supported_patch_ids` under
`durable_workflow.worker`. Both take the same list.

The Server needs workflow turn enrollment for it. Until you activate the patch, `patched()` returns `false`. A run that has already
decided keeps its decision. Keep the old branch in the code while such runs are open.

If a workflow asks for a staged patch that its worker doesn't list, the task fails, and the message names the patch. The
run waits, and goes on with a worker that lists it. So list a patch in the same deployment that brings the code. The
[staged workflow patch guide](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/staged-workflow-patches.md)
has the steps.

## What the worker does by itself

`run()` registers the worker, takes tasks, keeps its leases alive and reports the results. You don't need code of your own for any of this:

- **The Server is away.** The worker tries again, after 0.25 seconds at first and at most every 4 seconds, also when it starts.
  After 60 seconds it logs `worker.outage_persisting`, and then every 5 minutes.
- **A result can't be sent.** The worker sends it again. The Server records it only once. If the outage lasts longer than the
  activity's lease, the worker logs `worker.outcome_unpublished`, and the Server hands the activity out again.
- **An activity runs during an outage.** It goes on. If the outage lasts longer than its lease of 5 minutes, the Server
  starts another attempt, and both can run side by side. With
  [`activityProcesses: true`](#run-each-activity-in-its-own-process), the worker stops the old one first. **Make every
  activity safe to run twice, or give it only one attempt.**
- **A result is too large.** The attempt fails with `ActivityResultTooLarge` and isn't tried again.

A worker that was asked to stop has [its own time limit](/operate/graceful-shutdown/#when-the-server-is-away-during-a-stop).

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

`cancel()` asks the workflow to stop. The workflow cleans up, and then the run closes as cancelled. The worker needs no setting for it:

```php
$handle->cancel('Customer cancelled', cleanupTimeoutSeconds: 120);

// By workflow ID, with the plain client:
$client->cancelWorkflow($workflowId, 'Customer cancelled');

// By workflow ID, with the Laravel facade or client:
DurableWorkflow::cancel($workflowId, 'Customer cancelled');
```

If the cleanup takes longer than its time limit, the Server closes the run. The limit is 10 minutes unless you set `cleanupTimeoutSeconds`, up to one hour.

**`terminate()` is different:** it closes the run at once, without its cleanup.

After `cancel()`, the workflow gets `WorkflowCancelled` wherever it waits, and can clean up. This is the same for a single
step, for `select()` and for `all()`:

```php
try {
    $first = $context->select([
        'approved' => $context->deferCondition(fn (): bool => $context->signals('approve') !== [], 'approved'),
        'too late' => $context->deferTimer('2 days'),
    ])->key;
} catch (WorkflowCancelled $cancelled) {
    $context->activity('release-order', [$orderId]);
    throw $cancelled;
}
```

End the workflow with `throw $cancelled`, as here, or let it return. Any other error means that the cleanup failed. The
run then closes with `cleanup_failed`, and `result()` throws a `WorkflowCancelled` that names the error.

The cleanup can use every step, also `all()`, `select()`, a child workflow or a wait for a signal. Only two things are different:

- **An update isn't handled any more.** Its caller gets an error when the run closes.
- **`continueAsNew()` ends the cleanup.** The run closes as cancelled, and no new run starts.

`$cancelled->context` tells the cleanup more: `reason` is what the caller gave, `deadline()` is when the run closes at the latest, and `remaining()` is how many seconds are left.

A step with the cancellation policy `wait_cancellation_completed` has to end first. Until then, the workflow waits, usually for at most a third of the cleanup time.

If the workflow waits for a child workflow, the child is cancelled too. [To keep it running](/build/workflows-activities/#start-a-child-and-keep-its-identity), give it the policy `abandon`.

An activity that is already running learns of the cancellation when it sends its next [heartbeat](/build/failures-retries/): `heartbeat()` then throws `ActivityCancelled`. An activity without heartbeats runs to its end.

This also works if the activity keeps your only worker busy: the Server tells the activity, and then the worker runs the cleanup. It doesn't work if something for the workflow has arrived while the activity runs, such as a signal, an update or the first step of a `select()` that ended. Only a free worker can find out where the workflow waits after it. Without one, the cleanup starts only when the activity ends. If the cleanup time is over first, the run closes without its cleanup.

**So run at least two worker processes per task queue.** With many long activities, keep one process free for workflow tasks.

### Run each activity in its own process

With this setting, the worker can stop an activity in the middle of a query or a `sleep()`, also when it sends no heartbeat. It's off by default:

| Worker | Setting |
| --- | --- |
| Plain PHP | `new Worker(..., activityProcesses: true)` |
| Laravel | `DURABLE_WORKFLOW_ACTIVITY_PROCESSES=true`, or `worker.activity_processes` in `config/durable-workflow.php` |
| Symfony | `durable_workflow.worker.activity_processes: true` |

It needs the `pcntl` and `posix` extensions, so it doesn't work on Windows. For your handlers it means:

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

When an activity ends, the worker sends its result and the next step of the workflow together. That saves one of two
writes. In a benchmark of 200 workflows with five steps on MySQL, it took 27–29% less time.
[Benchmark](https://github.com/durable-workflow/server/issues/1181#issuecomment-7236357754)

The history is the same either way. To turn it off, set `enableActivityContinuation: false`, in Laravel
`DURABLE_WORKFLOW_ACTIVITY_CONTINUATION=false`, in Symfony `activity_continuation: false` under `durable_workflow.worker`.

### Proxies and slow connections

- **A proxy between worker and Server:** give it a longer timeout than the worker's poll. If a poll ends too early, the
  worker logs `worker.poll_ended_early` with the setting to look at.
- **Large payloads over a slow connection:** with `activityProcesses: true`, a download may take 30 seconds. Allow more, up to 900:

```php
$client = new Client($serverUrl, transport: new Psr18Transport(payloadTransferTimeoutSeconds: 180));
```

### Queries

A query has a time limit, and PHP can't interrupt a handler that's running. Keep query handlers short, and don't change
anything in them. The worker drops an answer that comes too late.

### Start it from the command line

In plain PHP, call `run()` in a script. [Laravel](/frameworks/laravel/) and [Symfony](/frameworks/symfony/) have a
command for it.

```php
$worker->run();
```

`tick()` handles a single poll without registering the worker. Use it in tests, and `run()` everywhere else.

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

Under Supervisor, set `numprocs`, for example to 4. Under Kubernetes, raise `replicas`. Run at least two processes in any case, because [a cancellation can need a free one](#let-a-cancelled-workflow-clean-up).

If the long activities would fill every process, give them a task queue and workers of their own.

### Errors that end the process

Some errors end a PHP process, and no code can catch them: running out of memory, `exit()` or `die()` in a handler, a crash in an extension, or the system killing the process. The worker can't report the task it held. The Server notices when the task's lease or timeout ends. It then gives a workflow task to a worker again, and an activity too, unless its retry policy has no attempts left.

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

- **In an activity:** once per attempt, without a limit unless the retry policy has `max_attempts`. Set `start_to_close_timeout`. Without a timeout, the Server waits for the lease to end, up to 5 minutes, before it starts the next attempt.
- **In an activity, with [`activityProcesses: true`](#run-each-activity-in-its-own-process):** the worker keeps running. Only the activity's process ends.
- **In workflow code:** about every 30 seconds, until you deploy a fix or terminate the run. Workflow code has no retry limit. Other runs continue between the restarts.

The worker can't log which run it held. Compare the time of the exit with the last workflow or activity start in the Server's history, or log the workflow ID at the start of heavy handlers.

### How much memory a worker needs

A worker loads the whole history of a run to continue it, so the longest history decides how much memory the process needs. Measured for a run that received signals of a few bytes:

| Events in the run's history | Highest memory use |
| --- | --- |
| 1,000 | 27 MB |
| 2,500 | 49 MB |
| 5,000 | 86 MB |
| 6,400 | 103 MB |

Payloads count on top, with several times their own size: 2,500 events with 1,000 bytes each needed 64 MB instead of 49. Your application's own memory comes on top as well.

The worker also keeps the histories of up to 100 recent runs for 5 minutes, so that it doesn't have to load them again. That took about 6 KB per event: 50 MB for 20 open runs with 400 events each. The oldest histories go first as soon as the process uses half of `memory_limit`. To keep fewer from the start, lower `stickyCacheCapacity`. In the Laravel and Symfony configuration it's `worker.sticky_cache.capacity`.

What to set:

- **`memory_limit`:** PHP's default of 128 MB fits runs of up to about 2,500 events. Use 256 MB for longer runs, and 512 MB if they carry large payloads.
- **Shorter histories:** let a run continue as new long before 10,000 events. A run with more than 10,000 events can't take another step, and it can't complete or continue as new either. The Server recommends continuing as new at 5,000 events. [Continue as new when the Server recommends it](/build/workflows-activities/#continue-as-new-when-the-server-recommends-it) shows how.

If one task needs more than the limit, PHP ends the worker with `Allowed memory size of ... bytes exhausted`. The worker's last log line is `worker.out_of_memory`. It names the workflow ID, the run ID, the task and the limit. The Server gives the task to a worker again after its lease ends, and that worker ends too. Raise `memory_limit` to let the run continue.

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

An activity that is running at that moment finishes, and the worker sends its result. If the Server has no record of the activity anymore, the worker logs `worker.activity_unknown`, and the result isn't recorded. With `activityProcesses: true`, the worker stops such an activity early.

With `stopOnStaleRegistration: true`, the worker stops after it stood still, and your supervisor starts it again. If the Server doesn't know the worker at all, it registers again in any case.

### When two processes have the same worker ID

Each worker process needs a worker ID of its own. If you leave the ID out, the SDK makes one up for each process.

If you choose the ID yourself, for example with `--worker-id`, and a second process starts with the same one, that process takes over. The first one finishes the activity that it's running and stops with "Another process has registered the worker ID". If your supervisor starts it again, it takes the ID back, and the two take turns. So include something in the ID that only one process has, such as the name of the pod or `%(process_num)s` under Supervisor.

A rolling restart that starts the new process before it stops the old one does the same once: the old process may end with this error, and nothing is lost.

## See whether a worker works

On the command line, a worker prints one line when it's ready, with the Server, the namespace, the task queue and the registered types. After that it prints warnings, errors and one line for each task that failed, on standard error. It prints nothing for a task that worked. Pass your own `logger` to replace this output, or a `Psr\Log\NullLogger` to turn it off.

A process that runs isn't always a worker that gets tasks. `dw task-queue:describe orders` shows the workers of a queue and
how many tasks wait.
