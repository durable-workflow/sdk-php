---
layout: layout.njk
title: Failures & retries
description: Model activity failures, transport failures, workflow terminal states, cancellation, timeouts, and retry safety in the PHP SDK.
lead: Durable execution does not make every error retryable. Classify transport delivery, activity attempts, deterministic replay, and terminal workflow outcomes separately.
previous:
  label: Payload protection and key rotation
  url: /build/payload-protection/
next:
  label: Interceptors
  url: /build/interceptors/
---
## Know which layer failed

| Failure | Meaning | Usual response |
| --- | --- | --- |
| `TransportException` | The SDK could not complete an HTTP exchange. | Retry only when request identity makes replay safe. |
| `ServerException` | The runtime rejected or failed an operation. | Inspect status, reason, and details. |
| `ActivityFailed` | A recorded activity reached a failed terminal attempt. | Catch in workflow code only when compensation is deterministic. |
| `NonDeterministicWorkflow` | Code no longer matches committed history. | Restore compatible code; do not blindly retry. |
| `WorkflowEntryArgumentsMismatch` | Recorded start input cannot bind to the entry method, before its body runs. The workflow task is refused and the run remains recoverable. | Restore a compatible entry method, inspect the task and use run-scoped repair. |
| `WorkflowFailed` | The execution closed as failed. | Surface the recorded failure to the caller. |
| `WorkflowTimedOut` | A Server deadline closed the run. | Start a new workflow only if business policy permits. |
| `WorkflowStillRunning` | The client stopped waiting for the result. The run goes on. It extends `WorkflowTimedOut`. | Read the reason in its message, for example a missing worker. Call `result()` again to wait longer. |
| `WorkflowCancelled` | The run closed as Cancelled, after its cleanup or at the end of the cleanup time. | Look at the run's history to see how far the cleanup came. |
| `WorkflowTerminated` | Termination closed the run immediately. | Do not expect workflow-code cleanup after termination. |

## How often an activity is tried

**Without a retry policy, an activity is tried until it succeeds.** The Server waits 1 second before the second attempt, then
2, 4, 8 and so on, up to 100 seconds. So an outage of another service doesn't end your workflow. Three cases need more than that:

- **An error that trying again can't fix**, such as a declined card: [report it as non-retryable](#report-a-portable-activity-failure).
  Otherwise the workflow never gets to its `catch` block, and nothing is undone.
- **A step that must not run twice:** give it one attempt, `'retry_policy' => ['max_attempts' => 1]`.
- **A step that may give up:** set `max_attempts`, or an overall time limit with `schedule_to_close_timeout`.

What a policy doesn't name takes the default: with `max_attempts` alone, the waits stay the same. A local activity has one attempt
unless its policy says otherwise.

## Make activity retries safe

Set the policy in the options of the activity:

```php
$receipt = $context->activity(
    'payments.capture',
    [$orderId, $amount],
    [
        'start_to_close_timeout' => 30,
        'retry_policy' => [
            'max_attempts' => 5,
            'backoff_seconds' => [1, 2, 4, 8],
        ],
    ],
);
```

`max_attempts` includes the first attempt. This example permits four retries,
with the listed delays in seconds. When there are more retries than delays, the
last delay repeats: `max_attempts: 5` with `backoff_seconds: [1, 2]` waits 1, 2,
2 and 2 seconds. Local activities follow the same rule. Unsupported option or retry-policy field
names throw `InvalidArgumentException` before an activity command is submitted.

Use the order or activity identity as the payment provider's idempotency key. A retry policy cannot repair a non-idempotent downstream API.

### Report a portable activity failure

Throw `ActivityFailure` from an activity to give callers a stable failure
type. Choose the type as part of the activity's contract. A closed ledger
period can stop retries for every caller.

```php
use DurableWorkflow\Exception\ActivityFailure;

throw ActivityFailure::nonRetryable(
    'ledger.period_closed',
    'The ledger period is closed.',
    ['period' => $period],
);
```

Use `new ActivityFailure($type, $message, $details)` to let the caller's retry
policy decide. For example, a Rust workflow can list that exact type while
allowing three attempts for other failures.

```rust
let retry = ActivityRetryPolicy::new(3)
    .non_retryable_error_type("ledger.period_closed");
```

PHP workflow code can catch `ActivityFailed` and read `failureType` and
`nonRetryable`. Ordinary PHP exceptions continue to report their fully
qualified class name if their cause chain has no classified application
failure. When application code wraps an `ActivityFailure`, the innermost
classified cause supplies the reported type, message, and details. Retries
stop if any classified cause sets `nonRetryable`. Pass the original exception
as `previous:` to preserve it in PHP.

Local and remote activities match
`non_retryable_error_types` exactly. Update existing local policies that use a
short class name to use the fully qualified class name.

Remote activities can attach any optional Avro Value as details. The worker omits details
if they cannot be encoded or the namespace requires payload protection.
Volatile local activities can also attach details. The worker selects one inline Avro envelope before workflow code catches
the failure and keeps it unchanged on replay. Inspect it through
`$failure->failure['exception']['details']`, as for remote failures. An
unencodable value or an envelope above 64 KiB is omitted. Version 1 also bounds the Avro structure at 16,384 Values
and nesting depth 64, with the root at depth zero. Prepared local activities
keep their existing report format.

### Say why an activity failed

An `ActivityFailure` can carry the reasons behind it. Pass a `FailureCause` as `previous`, the closest one first:

```php
use DurableWorkflow\Exception\ActivityFailure;
use DurableWorkflow\Exception\FailureCause;

throw new ActivityFailure('ledger.limit_exceeded', 'The ledger limit was exceeded.',
    previous: new FailureCause('ledger.storage_busy', 'Storage busy.',
        new FailureCause('ledger.connection_reset', 'Connection reset.')));
```

The workflow reads them with `causes()`, also when the activity is written in another language:

```php
use DurableWorkflow\Exception\ActivityFailed;

try {
    $context->activity('ledger.post', [$entry]);
} catch (ActivityFailed $failure) {
    foreach ($failure->causes() as $cause) {
        $reasons[] = $cause->failureType.': '.$cause->message;
    }
}
```

- **Turn it on:** start the Server with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`. Before that, upgrade every worker that runs workflows. Without the setting, the failure arrives without its causes.
- The causes don't change the failure's type or whether the activity is tried again.
- Up to eight causes are sent, with 128 bytes for a type and 2,048 for a message. The list ends before a cause that doesn't fit.
- With payload protection, no causes are sent.
- To take such a run out of the Server, use `exportPortableWorkflowHistory()`.

### Arguments that don't match

A missing required argument or a value that does not match the activity
handler's parameter type is reported as the non-retryable
`ActivityArgumentsMismatch` failure type. The message identifies the parameter
and its expected and received types. Exceptions raised inside the activity
body, including a `TypeError`, keep the usual retry behavior.

## Handle activity timeouts

Catch `ActivityTimedOut` in workflow code to act on the deadline that expired.
Its `timeoutKind` is an `ActivityTimeoutKind` enum for schedule-to-start,
start-to-close, schedule-to-close and heartbeat timeouts. A history that lacks
a recognized kind gives `null`. It is also catchable as `ActivityFailed`.

```php
use DurableWorkflow\Exception\ActivityTimedOut;
use DurableWorkflow\Exception\ActivityTimeoutKind;

try {
    $receipt = $context->activity('payments.capture', [$orderId]);
} catch (ActivityTimedOut $failure) {
    if ($failure->timeoutKind === ActivityTimeoutKind::ScheduleToStart) {
        return 'payment-worker-unavailable';
    }

    throw $failure;
}
```

## Durable cleanup

Workflow `finally` blocks can await cleanup activities, timers, and metadata
writes after success or a handled failure. Replay reconstructs those commands
from history. Discarding a suspended replay Fiber does not schedule cleanup or
complete the workflow; PHP may still unwind local `finally` code, so put external
effects in activities rather than directly in the workflow body.

[`cancel()`](/build/workers/#let-a-cancelled-workflow-clean-up) lets a workflow
clean up within a time limit. The limit stays the same for its children and
activities, when somebody cancels again, and when another worker takes over.

`terminate()` closes the run at once, without its cleanup. A run that is closed
can't start a compensation in `finally` any more.

## Reserve cleanup time before a timeout

A run with an execution or run timeout can reserve the last part of it for
cleanup. Pass `timeoutCleanupSeconds` when you start it:

```php
use DurableWorkflow\Exception\TimeoutCleanupNotSupported;

try {
    $client->startWorkflow('orders.process', $orderId, 'orders',
        executionTimeoutSeconds: 3600,
        timeoutCleanupSeconds: 120,
    );
} catch (TimeoutCleanupNotSupported $refused) {
    // No worker on $refused->taskQueue can deliver timeout cleanup. Nothing was started.
}
```

The allowance must be 1 to 86,400 seconds and shorter than each timeout you
set, and the run needs at least one timeout. The SDK checks this before sending
the request. A namespace maximum can still shorten a timeout, and the Server
then checks the allowance against the timeout it applies. `signalWithStart()`
and `prepareSignalWithStart()` take the same argument for the run they start.
The field is sent only when you set it.

The Server admits the start only while a worker that can do the cleanup is
running on the task queue. Every PHP worker with a workflow can. Otherwise nothing is started and
`TimeoutCleanupNotSupported`, a `ServerException` with status 422 and reason
`timeout_cleanup_not_supported`, names the queue.

When the work deadline (the timeout minus the allowance) passes, the workflow
receives `WorkflowTimeoutCleanupRequested`. It extends `WorkflowCancelled`,
so existing compensation handlers run, and its context's `isTimeout()` is
`true`. Put the cleanup in a cancellation shield:

```php
use DurableWorkflow\Exception\WorkflowTimeoutCleanupRequested;

try {
    return $context->activity('orders.fulfil', [$orderId]);
} catch (WorkflowTimeoutCleanupRequested $timeout) {
    $context->cancellationShield(fn () => $context->activity('orders.release', [$orderId]));
    throw $timeout;
}
```

The run always closes timed out. The `WorkflowTimedOut` event records how the
cleanup ended:

- `completed`: the workflow returned or let the interruption escape;
- `failed`: it threw another exception;
- `expired`: it ran past the hard timeout;
- `preempted`: it was terminated or cancelled outright.

A child takes its own allowance as the `timeout_cleanup_seconds` option, in
seconds or any duration form the timeout options accept. It must also be
shorter than the child's own timeouts. The parent's allowance never carries
over:

```php
$context->childWorkflow('orders.ship', [$orderId], [
    'execution_timeout_seconds' => '30 minutes',
    'timeout_cleanup_seconds' => '2 minutes',
]);
```

If no capable worker serves the child's queue, the Server refuses the parent's
workflow task completion with `timeout_cleanup_not_supported` and records
nothing from it.

## Heartbeat long attempts

```php
foreach ($batches as $index => $batch) {
    importBatch($batch);
    $context->heartbeat(['completed_batches' => $index + 1]);
}
```

Heartbeat details make slow work observable and provide a cancellation checkpoint. Catch `ActivityCancelled` only to release local resources, then rethrow it so the runtime records cancellation correctly.

With [`activityProcesses: true`](/build/workers/#run-each-activity-in-its-own-process),
the worker also stops an activity that sends no heartbeat. A call to another
system may have gone through by then, so make it safe to repeat.

## Preserve terminal distinctions at the client

```php
try {
    $result = $handle->result(timeoutSeconds: 60);
} catch (WorkflowStillRunning $waiting) {
    checkAgainLater($handle->workflowId);
} catch (WorkflowTimedOut $failure) {
    reportDeadline($failure);
} catch (WorkflowFailed $failure) {
    reportBusinessFailure($failure);
}
```

`WorkflowStillRunning` comes from the client, whose own waiting time is over: the workflow hasn't failed. `WorkflowTimedOut` comes from the Server, which closed the run. Catch `WorkflowStillRunning` first, because it extends `WorkflowTimedOut`.

## Treat nondeterminism as a deployment incident

Do not paper over `NonDeterministicWorkflow` with process retries. Compare the deployed build with the history's worker routing, restore the old command sequence, and roll forward with a replay-compatible change. Keep a replay corpus for long-lived workflow histories in [testing](/build/testing/).

<div class="outcome"><strong>Retry question</strong><p>Before adding a retry, identify the durable request ID, the side effect's idempotency boundary, and what evidence proves the prior attempt did not already succeed.</p></div>

## Bound failure diagnostics

Failure reporting keeps diagnostic content within finite defaults:

| Content | Default budget |
| --- | --- |
| UTF-8 message, including its marker | 62 KiB |
| Stack trace, including diagnostic markers | 128 KiB |
| Serialized details and diagnostics together | 64 KiB |
| Complete encoded failure request, including JSON escaping and identity | 1 MiB |

The message budget reserves 2 KiB below the original 64 KiB ceiling for
published runtime summaries. It does not repair the separate runtime summary
byte-bound defect tracked in shared issue 225.

Oversized content produces a visible `[truncated failure report; ...]` message
marker and bounded diagnostics with original sizes and omitted fields. The SDK
retains a complete valid Avro details envelope or explicitly omits it. It never
slices Avro or base64 bytes. Small reports keep their message and details.

The original failure type, retry decision, authored retry delays and claimed
attempt identity remain unchanged. Diagnostic limits are separate from business
payload and worker request timeout budgets. Activities in their own process also bound
failure diagnostics before sending them to their owning worker.

For a transport with a smaller request budget, narrow the client limit:

```php
$client = $client->withFailureReportLimit(128 * 1024);
```

An injected transport can expose a lower known body budget through
`RequestSizeLimitTransport`. The lower limit applies after markers and JSON
escaping are included. If required identity or fixed request content cannot fit,
`FailureReportRefused` reports `failure_report_refused` locally. Treat this as a
reporting refusal requiring configuration or identity repair, rather than a new
application failure or permission to publish under a different attempt.

Successful local records keep their normal business-payload budget. When a
completion includes both failure diagnostics and a large business result, the
existing runtime upload protocol preserves the complete Avro payload while
keeping the final failure request bounded. If fixed content cannot fit and the
namespace cannot store that payload, reporting refuses explicitly. No partial
business payload is published.

Local callback failures normalize before workflow code branches on them. The
first execution, persisted local record and fresh replay use the same bounded
message, type and retry decision.

Activity failures use existing diagnostic fields. Workflow-task failures use
the existing stack string for structured truncation information. The published
Server qualification records task failures and grants a legitimate retry turn,
but that runtime does not append a workflow-task failure event to workflow
history or persist its stack diagnostics. That visibility work remains tracked
in [shared issue 225](https://github.com/durable-workflow/.github/issues/225).
