---
layout: layout.njk
title: Client setup
description: Connect a PHP application to a Durable Workflow Server, start workflows and read their results.
lead: The client connects your application to the Server. It starts workflows, talks to them and reads their results.
previous:
  label: Your first workflow
  url: /getting-started/first-workflow/
next:
  label: Workflows & activities
  url: /build/workflows-activities/
---
## Install and connect

```bash
{{ release.composerCommand }}
```

Pass the address of the Server, without `/api`. If a proxy adds a path, include it.

```php
use DurableWorkflow\Client;

$controlClient = new Client(
    getenv('DURABLE_WORKFLOW_SERVER_URL') ?: 'http://localhost:8080',
    namespace: getenv('DURABLE_WORKFLOW_NAMESPACE') ?: 'default',
    controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN') ?: null,
);

$workerClient = new Client(
    getenv('DURABLE_WORKFLOW_SERVER_URL') ?: 'http://localhost:8080',
    namespace: getenv('DURABLE_WORKFLOW_NAMESPACE') ?: 'default',
    workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN') ?: null,
);
```

If one token may do both, pass it as `token:`. In production, give clients and workers tokens of their own.

## Use another namespace

`withNamespace()` returns a new client for another namespace. The original one doesn't change:

```php
$billing = $controlClient->withNamespace('billing');
```

## Start a workflow and get its result

```php
$handle = $controlClient->startWorkflow(
    workflowType: 'orders.process',
    workflowId: 'order-1001',
    taskQueue: 'orders',
    input: [['order_id' => '1001']],
);

$result = $handle->result(timeoutSeconds: 30);
```

You choose the workflow ID, for example the order number. The Server gives every run an ID of its own. When a workflow
continues as new, `describe()`, `signal()` and the other methods of the handle go to the new run. The methods that end in
`SelectedRun` stay with the run that you started, and throw an error when it isn't the current one anymore.

## What the client can do

| To | Use |
| --- | --- |
| start, or signal and start in one call | `startWorkflow()`, `signalWithStart()` |
| talk to a running workflow | `signal()`, `query()` and `update()` of the handle, see [Signals, queries & updates](/build/messages/) |
| stop it, with time to clean up | `cancel()` of the handle, see [Let a cancelled workflow clean up](/build/workers/#let-a-cancelled-workflow-clean-up) |
| stop it at once | `terminate()` of the handle |
| look at it | `describe()` of the handle, `listWorkflows()`, `workflowHistory()` |
| start workflows by the clock | `createSchedule()`, `listSchedules()`, `pauseSchedule()`, `resumeSchedule()`, `triggerSchedule()`, `backfillSchedule()`, `deleteSchedule()` |
| see who works | `listWorkers()`, `listTaskQueues()`, `listNamespaces()` |

The [API reference](/api/) has every parameter.

## Read complete lists and histories

`listWorkflows()` and `workflowHistory()` each return one bounded page. The
following iterator methods read every page lazily:

```php
foreach ($controlClient->iterateWorkflows(status: 'running', pageSize: 100) as $execution) {
    echo $execution->workflowId, "\n";
}
foreach ($controlClient->iterateWorkflowHistory($workflowId, $runId, pageSize: 100) as $event) {
    echo $event['sequence'], ': ', $event['event_type'], "\n";
}
```

Both load the next page only when the loop reaches it. A history ends with the last event that exists: the loop doesn't wait
for new ones. Put your error handling around the whole loop, because a later page can fail.

## Set time limits for requests

Every request ends after 60 seconds at the latest. Set your own limits in seconds:

```php
$client = new Client(
    'https://runtime.example',
    token: $token,
    requestTimeoutSeconds: 5.0,        // requests of a client
    workerRequestTimeoutSeconds: 15.0, // requests of a worker, except its polls
);
```

After that, you get a `ServerException` with the `reason` `request_timeout`. **The Server may still have done what you
asked for.** Before you start a workflow again or repeat a signal, look at the workflow with its ID.

The limits don't change how long a workflow may run, or how long `result()` waits.

## Use your own HTTP client

The SDK uses Guzzle. For your own certificates or proxy rules, pass a PSR-18 client. It then keeps its own time limits, so
leave out the two options above:

```php
$http = new \GuzzleHttp\Client([
    'verify' => '/etc/company/runtime-ca.pem',
    'timeout' => 5.0,
]);
$client = new Client(
    'https://runtime.internal',
    token: $token,
    transport: new \DurableWorkflow\Transport\Psr18Transport($http),
);
```

Without an own client, `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` apply. For tokens that change, see
[Authentication](/operate/authentication/).

## Large inputs and results

If the namespace has storage for large payloads, the SDK stores them there and loads them again by itself. Your application needs no
access to that storage. `Client` loads up to 64 MiB for one response. Change that with `maxExternalPayloadBytes:`. If a
payload is missing or damaged, you get an `ExternalPayloadException`.

An own `Transport` handles large payloads if it also implements `PayloadTransport` for loading and `PayloadUploadTransport` for
storing. `Psr18Transport` does both.

## Which Server you need

This SDK was tested with Server {{ release.serverVersion }}. A worker checks the version when it starts, and ends with a message if the
Server is too old. `$client->clusterInfo()->version` tells you the version.
