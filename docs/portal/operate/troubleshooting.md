---
layout: layout.njk
title: Troubleshooting
description: Diagnose Durable Workflow PHP connection, authentication, worker, queue, replay, timeout, and version problems by observable symptom.
lead: Start at the failing boundary and keep the runtime response. A worker process, registered worker, admitted task, durable history event, and terminal result are separate checkpoints.
previous:
  label: Metrics
  url: /operate/metrics/
next:
  label: PHP SDK home
  url: /
---
## Where the messages are

A plain PHP worker prints warnings and errors on standard error, if you don't pass it a `logger` or a `diagnosticListener`. In Laravel and Symfony, `durable-workflow:work` and `durable-workflow:worker` print them too, and they are in the application's log. Every worker prints one line when it's ready, and nothing for a task that worked.

## Triage by symptom

| Symptom | Check first | Likely correction |
| --- | --- | --- |
| Connection path returns 404 | Runtime URL passed to `Client` | Use the Server base URL, including any reverse-proxy prefix. |
| 401 or 403 on start | Control-plane token and namespace | Use the client-role credential for that namespace. |
| Worker cannot register or poll | Worker token, queue, protocol discovery | Use the worker-role credential and a supported runtime. |
| Workflow remains pending | Worker visibility and registered workflow type | Start a compatible worker on the exact task queue. |
| Activity remains scheduled | Registered activity type and capacity | Deploy the handler or split an overloaded queue. |
| `request_timeout` with status zero | Ordinary control HTTP deadline | Inspect the original operation outcome; a lost response does not authorize repeating a mutation. Configure the [HTTP request deadline](/getting-started/client-setup/#set-time-limits-for-requests) for the application. |
| `WorkflowStillRunning` | The reason in its message | Start a worker, or correct the name of the task queue, workflow or activity. |
| `The workflow ID … is already in use` | Whether a run with this ID exists | Choose a new ID, or pass `duplicatePolicy: 'use-existing'` to join an open run. |
| `NonDeterministicWorkflow` | Deployed build and committed command sequence | Restore replay-compatible code or route old histories correctly. |
| `worker.out_of_memory` in the log, and the worker ended | The workflow ID, run ID and `memory_limit` in the same entry | Raise PHP's `memory_limit`. See [memory](/build/workers/#how-much-memory-a-worker-needs). |
| `worker.handler_failed` or `worker.task_abandoned` in the log | The workflow ID, run ID and error in the same entry | Only that task failed, and the worker keeps running. See [what happens next](/build/workers/#one-failing-task-doesnt-stop-the-worker). |
| `worker.claim_aborted` with `lease_expired` in the log | Whether it repeats for the same run | The workflow task took longer than its lease, so the Server hands it out again. If it repeats, the run stands still. Raise `DW_WORKFLOW_TASK_TIMEOUT` on the Server, or let the run [continue as new](/build/workflows-activities/#continue-as-new-when-the-server-recommends-it) earlier. |
| Worker process ends without `worker.stopped` | Memory limit, `exit()` in a handler, system log | PHP can't catch it. Run the worker [under a supervisor](/build/workers/#errors-that-end-the-process). |
| Worker exits after a poll | `poll_status` and `reason` in the log | The Server is draining or stopped the worker. Start it again when the Server is ready. |

## Verify each boundary

```php
$health = $client->health();
$cluster = $client->clusterInfo(includeDiagnostics: true);
$workers = $client->listWorkers(taskQueue: 'orders');
$queue = $client->describeTaskQueue('orders');
$execution = $client->describeWorkflow('order-1001');
```

Keep response status, reason, runtime version, worker protocol, namespace, task queue, workflow ID, run ID, and worker build ID together in an incident record. Remove tokens and sensitive payloads before sharing it.

## A start call succeeded, but no work runs

Confirm the client's `taskQueue` exactly matches the worker's queue. Then confirm the worker registered the exact workflow type string. PHP class autoload success does not prove the protocol type name matches.

If the workflow scheduled an activity, repeat the same check for the activity type. A workflow worker can be healthy while the activity capacity it needs is absent.

## Inspect a durable service call

Use an operator credential in the namespace you are investigating. The
service catalog read methods return bounded pages and the original durable
call, including its deadline, attempts and terminal cause.

```php
$page = $client->listServiceCatalogCalls([
    'scope' => 'caller',
    'status_bucket' => 'failed',
    'per_page' => 50,
]);
foreach ($page['data'] as $row) {
    $call = $client->describeServiceCatalogCall($row['id']);
}
```

Browse registered endpoints, services and operations with
`listServiceCatalogEndpoints()`, `listServiceCatalogServices()` and
`listServiceCatalogOperations()`. Their corresponding
`describeServiceCatalogEndpoint()`, `describeServiceCatalogService()` and
`describeServiceCatalogOperation()` methods use catalog IDs. Lists accept
`page` and `per_page`. Filter services by `endpoint_id`, operations by
`endpoint_id` or `service_id`, and calls by those IDs or `operation_id`.

Foreign linked runs remain opaque references. Foreign input, output and failure
payload references are null, with `payloads_in_observer_namespace: false`.
Authorized payload references remain opaque runtime objects. A visible call
does not authorize browsing another namespace. See the
[Server read contract](https://github.com/durable-workflow/server/blob/main/docs/contracts/service-catalog-reads.md)
for scopes, filters, pagination and detail bounds.

For an authorized owner, call detail also includes `output_available` and the
decoded `output`. This keeps `false`, `0`, an empty string and `null` distinct
from a missing result. The original opaque reference remains available.
Downloads use the configured runtime and operator credential, verify size and
digest, and honor the client's `maxExternalPayloadBytes` limit. Foreign or
unverified output references are not fetched. Decoded values retain the SDK's
typed Avro binary and map adapters.

## A result wait timed out

`WorkflowHandle::result()` polls for a bounded caller duration. When it times out, the durable execution may still be running. Call `describe()` and inspect its status before starting anything again. Reuse the original workflow ID or an application idempotency key; do not create duplicates just because the client lost patience.

If the Server is away during the wait, for example while it restarts, the client logs one warning and asks again until your timeout is over. Set `timeoutSeconds` longer than a restart takes. If the Server is still away at the end, `result()` throws a `ServerException` that says for how long. The run may still be going on then, too.

## Replay became nondeterministic

Compare the history's scheduled command type and sequence with the deployed workflow handler. Common causes are reordering context calls, renaming an activity type, inserting a timer before an old command, or returning before an operation that existing histories expect.

Restore the compatible implementation for open histories. Validate a fix with a retained replay fixture before redeploying.

## Escalate with useful evidence

Include the smallest reproduction, sanitized runtime discovery, the SDK version reported by `composer show durable-workflow/sdk`, Server version, workflow/run IDs, queue/build identity, and the typed exception or Server reason. Do not include bearer tokens, infrastructure secrets, raw customer payloads, or full unredacted history.

<div class="note"><strong>Reference boundary</strong><p>Use the <a href="/api/">generated API Reference</a> for exact constructor and method signatures after the guide identifies the correct concept and failure layer.</p></div>
