---
layout: layout.njk
title: Graceful shutdown
description: Drain Durable Workflow PHP workers safely under signals, supervisors, containers, and rolling deployments.
lead: A graceful stop prevents new polls, lets the active synchronous task settle, and preserves task completion or failure reporting before the process exits.
previous:
  label: Authentication
  url: /operate/authentication/
next:
  label: Execution tracing
  url: /operate/tracing/
---
## Use the managed signal path

`Worker::run()` installs `SIGINT` and `SIGTERM` handlers when `pcntl` is available. The handler requests shutdown; it does not kill the active PHP call stack.

```php
$worker = new Worker($client, 'orders', buildId: getenv('APP_RELEASE') ?: null);
$worker->registerWorkflow('orders.process', $workflow);
$worker->registerActivity('orders.reserve', $activity);
$worker->run();
```

**A signal cuts `sleep()` short.** This is how PHP works: `sleep()` and `usleep()` return early, and the activity goes on as if the time were over. In an activity that has to wait, use `time_sleep_until()` in a loop:

```php
$until = microtime(true) + 30;
while (microtime(true) < $until) {
    @time_sleep_until($until);
}
```

Confirm `pcntl` is present in the production CLI image:

```bash
php -r 'exit(extension_loaded("pcntl") ? 0 : 1);'
```

**Use PHP 8.4.27 or 8.5.12 or later.** Earlier versions can lose a signal that arrives while an exception is thrown. The worker then goes on until
the supervisor kills it, or until a second signal arrives.

## Match the supervisor grace period

Set the platform's termination grace period longer than the maximum time one synchronous activity can run without reaching a safe boundary. On Kubernetes, combine `terminationGracePeriodSeconds` with a pre-stop drain only if the platform can address the worker instance reliably.

**With [`activityProcesses: true`](/build/workers/#run-each-activity-in-its-own-process)**, the worker can end its running activity:

- By default, a stopping worker waits until its activity ends, as without the setting. Workers before 3.65.2 ended it at once.
- `shutdownTimeoutSeconds` limits the wait. In Laravel it's `DURABLE_WORKFLOW_SHUTDOWN_TIMEOUT`, in Symfony `worker.shutdown_timeout_seconds`. Set it a few seconds below the supervisor's grace period.
- A second signal, at least one second after the first, ends the activity at once.

After such an end, the activity's retry policy applies. An activity with `max_attempts: 1` has failed.

**A local activity follows the same rule.** The stopping worker also finishes the other local activities of its workflow task.
If it has to end one before that, another worker gets the workflow task and runs the local activity again, whatever its retry policy says.
In a group, in a scope or with a `cancellation_policy`, the retry policy does apply, because the Server then knows of the attempt.

Long activities should heartbeat progress and split work into idempotent chunks. A PHP signal cannot safely interrupt an arbitrary library call and then claim its side effect did not happen.

## When the Server is away during a stop

A deployment often restarts the worker and the Server together. A stopping worker therefore
repeats the report of the work it has finished:

- It goes on until `shutdownTimeoutSeconds` is over, and for at least 5 seconds after the work finished. Without that setting it's 30 seconds.
- One request takes at most 10 seconds, so a Server that accepts connections but doesn't answer can't hold up the stop.
- A second signal ends the attempts.

If the Server doesn't come back in time, the result is lost. `run()` then throws
`ActivityResultNotSent`, which names the activity, the workflow and the attempt, and the process
ends with an error. If the result didn't arrive, the Server counts the attempt as failed, and the activity's retry policy
decides whether it runs again. A finished workflow task isn't lost: a worker gets it
again. Only a local activity in it runs a second time, so that ends with the error too.

Leave time for these attempts in the supervisor's grace period: at least 15 seconds more than
`shutdownTimeoutSeconds`, or, without that setting, 40 seconds more than your longest activity.
If the supervisor kills the process first, there's no error message.

## Integrate a framework command

Run the managed loop inside your Console command. The supplied
[Laravel](/frameworks/laravel/) and [Symfony](/frameworks/symfony/) worker commands
already use this lifecycle:

```php
$worker->run(pollTimeoutSeconds: 1);
```

The process supervisor delivers `SIGTERM`; the managed signal path requests
shutdown and `run()` deregisters in its cleanup. A framework callback may call
`requestShutdown()` when it executes during the managed loop. That method sets
the shutdown flag; deregistration occurs when `run()` exits, rather than at the
instant the callback runs.

`tick()` alone does not register a worker, initialize its heartbeat lifecycle or
deregister it. A framework-owned `while` loop around `tick()` therefore does not
provide the managed lifecycle, and `requestShutdown()` does not supply the
missing setup or cleanup. Keep a finite poll timeout with `run()` so an idle
worker can notice shutdown promptly.

## Deregistration retries

While a task is claimed, temporary connection failures and proxy HTTP failures
such as 502, 503 and 504 retry the original fenced workflow lease renewal or
completion request. A completion retry reuses the saved workflow commands or
activity result without invoking the handler again. A lost reply may follow a
committed outcome, so the Server reconciles the retry using the original task,
lease owner and attempt. A revoked or expired claim cannot acquire a new fence
through this retry.

These retries use exponential backoff capped at five seconds. Authentication
errors, malformed successful replies and explicit nonretryable Server refusals
remain errors. Client start, signal and update calls are not retried by this
worker policy.

The worker captures its registration token and uses it when deregistering. Temporary connection or
database contention can be retried within one ten-second budget covering requests
and backoff. A completed receipt is replayed without removing a replacement worker.
Any remaining cancellation deadline also limits this budget.

Retries require bounded transport I/O. The default Guzzle transport supports it
when `ext-curl` is installed. Custom unbounded transports make one fenced attempt
and emit `worker.shutdown_retry_unavailable`. Persistent failures emit `worker.shutdown_failed` and
remain failures. An earlier worker error retains precedence.

## Rolling deployment sequence

1. Start the new compatible worker pool.
2. Verify registration freshness and expected build ID on every task queue.
3. Send `SIGTERM` to the old pool.
4. Wait for active tasks and registrations to drain.
5. Force-stop only after the documented grace window.

If a poll says that the Server is draining or stopped the worker, `run()` ends. If the registration is gone, it [registers again](/build/workers/#when-the-registration-on-the-server-is-gone).

<div class="outcome"><strong>Shutdown check</strong><p>Send <code>SIGTERM</code> while the worker is idle and during a bounded test activity. In both cases it should stop within the supervisor window without leaving an unreported completed side effect.</p></div>
