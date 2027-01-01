---
layout: layout.njk
title: Payload protection and key rotation
description: Encrypt workflow payloads with application-owned keys in the PHP SDK and rotate the write key while a workflow is waiting.
lead: A PHP client and worker can opt in to authenticated encryption of supported Avro payloads in one namespace.
previous:
  label: Message Streams
  url: /build/message-streams/
next:
  label: Failures & retries
  url: /build/failures-retries/
---
Pass a `PayloadProtection` key ring to the SDK client. Workers use the key
ring of the client they receive. Use separate clients for protected workloads
and workloads using ordinary Avro. Keep the key ring in the application, scoped
to its namespace.

You need PHP with `ext-sodium`. Follow [Client setup](/getting-started/client-setup/)
to install the SDK and start Server. Use the PHP CLI with `pcntl` to shut down
the example worker gracefully.

## Start with one key

Set `WORKFLOW_TOKEN` to a local development credential. In a deployment, use a
worker credential in workers and a caller credential for workflow commands
and result reads. Generate the first key once and distribute the same value to
both terminals. In production, use a secret store to distribute keys.

```bash
export SERVER_URL=http://localhost:8080
export WORKFLOW_NAMESPACE=default
export WORKFLOW_PROTECTION_KEY_V1="$(php -r 'echo base64_encode(random_bytes(32));')"
export WORKFLOW_PROTECTION_ACTIVE_KEY=v1
```

Save this file as `protected-order.php` in the Composer project.

```php
<?php

declare(strict_types=1);

use DurableWorkflow\Client;
use DurableWorkflow\PayloadProtection;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\WorkflowContext;

require __DIR__.'/vendor/autoload.php';

const ORDER_WORKFLOW = 'example.protected-order';
const ORDER_QUEUE = 'php-protected-order';

$keys = [];
foreach (['v1' => 'WORKFLOW_PROTECTION_KEY_V1', 'v2' => 'WORKFLOW_PROTECTION_KEY_V2'] as $id => $name) {
    $encoded = getenv($name);
    if ($encoded === false) {
        continue;
    }
    $key = base64_decode($encoded, true);
    if ($key === false || strlen($key) !== 32) {
        throw new InvalidArgumentException('Invalid workflow protection key.');
    }
    $keys[$id] = $key;
}

$client = new Client(
    getenv('SERVER_URL'),
    token: getenv('WORKFLOW_TOKEN'),
    namespace: getenv('WORKFLOW_NAMESPACE') ?: 'default',
    payloadProtection: new PayloadProtection($keys, getenv('WORKFLOW_PROTECTION_ACTIVE_KEY')),
);

$workflowId = $argv[2] ?? 'php-payload-rotation';
switch ($argv[1] ?? '') {
    case 'worker':
        $worker = new Worker($client, ORDER_QUEUE);
        $worker->registerWorkflow(
            ORDER_WORKFLOW,
            static function (WorkflowContext $context, string $order): array {
                $context->waitCondition(
                    fn (): bool => $context->signals('approve') !== [],
                    key: 'approved',
                );
                [$quantity] = $context->signals('approve')[0];

                return ['order' => $order, 'quantity' => $quantity];
            },
        );
        $worker->declareSignal(ORDER_WORKFLOW, 'approve', static fn (int $quantity): mixed => null);
        $worker->run(pollTimeoutSeconds: 1);
        break;

    case 'start':
        $client->startWorkflow(ORDER_WORKFLOW, $workflowId, ORDER_QUEUE, ['private order λ']);
        for ($attempt = 0; $attempt < 60; $attempt++) {
            if ($client->describeWorkflow($workflowId)->status === 'waiting') {
                echo "$workflowId is waiting\n";
                exit(0);
            }
            usleep(500_000);
        }
        throw new RuntimeException('The workflow did not reach its signal wait.');

    case 'finish':
        $client->signalWorkflow($workflowId, 'approve', [7], requestId: 'approve-once');
        echo json_encode($client->workflowResult($workflowId), JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE), "\n";
        break;

    default:
        throw new InvalidArgumentException('Use worker, start, or finish.');
}
```

In the worker terminal run `php protected-order.php worker`. In the caller
terminal, start the workflow. Use a new ID for each repetition and pass the same
ID to the start and finish commands.

```bash
php protected-order.php start php-payload-rotation
```

## Rotate the key and resume

When the caller prints that the workflow is waiting, stop the worker with
Ctrl+C. Keep `WORKFLOW_PROTECTION_KEY_V1`, generate the second key once, and
make both keys available to both terminals. Set `v2` active before restarting.

```bash
export WORKFLOW_PROTECTION_KEY_V2="$(php -r 'echo base64_encode(random_bytes(32));')"
export WORKFLOW_PROTECTION_ACTIVE_KEY=v2
```

```bash
# Worker terminal, with both keys and v2 active
php protected-order.php worker

# Caller terminal, with both keys and v2 active
php protected-order.php finish php-payload-rotation
```

The replacement worker opens the original workflow input with `v1` and writes
its result with `v2`. The caller prints `{"order":"private order λ","quantity":7}`.
In production, distribute both keys to every caller and worker before changing
the active writer. Retained payloads keep their original ciphertext and key
IDs. Retain old keys until dependent histories, external objects, and backup
copies needed for restore have expired or been removed. Missing keys produce
`payload_key_unavailable`.

## What receives protection

Protection covers durable workflow and ordinary activity inputs and results,
recorded side-effect results, and application signal, update, and worker-backed
query payloads. Child workflows and continue-as-new inherit protection.
An external payload storage driver receives ciphertext. Operator tools can
display a protected value and its public key ID.

The encryption guarantees that nobody without a key can read or change a value, or use it in another namespace or as
another kind of value, such as a query result as an update result. It doesn't tie a value to one workflow: whoever can
write to the Server's database could put an encrypted result from one workflow in the place of another's.

### Steps that end the workflow

Protection doesn't cover these steps. While it's on, a workflow that reaches one of them fails there, with an error that
names the step:

- `localActivity()`: use `activity()`, whose input and result are encrypted.
- `signalExternalWorkflow()`: signal the other workflow from an activity, through a client with the key ring.
- `serviceOperation()` (Nexus).
- `messageStream()`: a run that read a stream before you turned protection on goes on with that stream.
- `appendWorkflowStream()`, `closeWorkflowStream()` and `errorWorkflowStream()`.

A client with a key ring refuses Nexus calls and streams too. If the data may be readable, use a client without one in an
activity.

Your workflow code can't catch this error, so a saga doesn't compensate the steps before it. Look for these
calls before you turn protection on. A step that a running workflow has already recorded replays as before.

### What stays in the worker

The worker leaves these values out and logs that once for each kind:

- The reason in `$scope->cancel($reason)`, because workflow code writes it and it can name a customer.
  `$cancelled->context->reason` is `null`. The log says `worker.scope_reason_left_out`.
- The details in `heartbeat($details)`. An activity that is tried again gets no checkpoint, so it starts from the beginning.
  The log says `worker.heartbeat_details_left_out`.
- The details of an `ActivityFailure`. Its type and whether it can be tried again are sent. The log says
  `worker.failure_details_left_out`.

### What stays readable

Identifiers, type and command names, queues, namespaces, searchable fields,
and memo remain visible. If your code throws an exception, the Server gets its type,
whether it can be tried again, and a fixed sentence. Its message, the previous exceptions
and the trace stay in the worker, and its log has the error. What the SDK reports itself has no values, so it stays
readable: for example, which step of a run differs from its history, with the names of
activities and signals. The reason in `$client->cancelWorkflow($id, $reason)` isn't encrypted either:
operators read it in Waterline and `dw`. Keep sensitive data out of those fields and logs. Managed
ingress and server-side projections have separate contracts and lie outside
this scope. After an ambiguous signal or update response, retry a retained
prepared command with its original request ID and envelope.
