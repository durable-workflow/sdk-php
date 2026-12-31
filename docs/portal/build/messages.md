---
layout: layout.njk
title: Signals, queries & updates
description: Communicate with running Durable Workflow PHP executions using durable signals, replayed queries, and tracked updates.
lead: Choose a message by its consistency contract—fire-and-record signals, read-only queries, or tracked updates that return an applied result.
previous:
  label: Workers
  url: /build/workers/
next:
  label: Message Streams
  url: /build/message-streams/
---
## Choose the message contract

| Message | Durable effect | Caller waits for | Handler context |
| --- | --- | --- | --- |
| Signal | Appended to workflow history | Admission | Workflow replay consumes `signals()` |
| Query | No history mutation | Read result | Query handler reads committed history |
| Update | Accepted and applied as tracked history | Accepted or completed | Update handler reads committed history |

## Declare and consume a signal

Declaration advertises the signal name and argument shape. The signature callback is reflected for registration metadata and is never invoked. The Server refuses arguments that don't fit it. It can't read encrypted ones, so there the worker checks them. A signal that doesn't fit is then withdrawn, the worker logs `worker.signal_rejected`, and the run goes on as if the signal hadn't come. Without a signature, the signal takes any arguments. What the signature leaves open, such as the fields of an `array`, the `$kind` of the first read decides: a signal that doesn't fit it is withdrawn too. If a step was recorded after the signal, the signal stays, and the run waits for corrected code.

If a workflow reads or waits for a signal that its worker doesn't declare, its workflow task fails with `undeclared_signal`. The Server accepts such a signal only for a run that started before a worker was there, so the run could wait forever. The run goes on once a worker declares it.

```php
$worker->declareSignal(
    'orders.process',
    'approve',
    static fn (string $reviewer): mixed => null,
);
```

Workflow replay reads the committed signal arguments:

```php
foreach ($context->signals('approve') as [$reviewer]) {
    $approvedBy = $reviewer;
}
```

Send it through a workflow handle:

```php
$client->workflowHandle('order-1001')->signal('approve', ['Ada']);
```

Signals are appropriate when the caller only needs acknowledgement that the runtime accepted the event.

To start a workflow and signal it atomically, `$client->signalWithStart($type,
$workflowId, $taskQueue, $signalName, $signalArguments, $input)` starts the
workflow or reuses its open run and records the signal in one Server
transaction, so the run cannot close between a separate start and signal. A
refusal throws `SignalWithStartFailed` with the Server's reason.

## Signal another workflow from workflow code

Workflow code signals another workflow in the same namespace with a durable
command. Do not call the client from workflow code:

```php
$result = $context->signalExternalWorkflow('order-1001', 'approve', ['Ada']);
if (!$result->delivered()) {
    $context->activity('orders.escalate', [$result->outcome->value, $result->reason]);
}
```

The runtime records the signal in the sender's history, delivers it in the same
transaction, records the outcome beside it and gives the sender a new turn.
Replay and a replacement worker return the recorded result and never send the
signal again. Without a run ID the signal goes to the target's current run;
pass `runId:` to signal only that run.

A target that is missing, closed or refuses the signal is a returned outcome,
not an exception:

| `outcome` | `reason` |
| --- | --- |
| `delivered` | `null` |
| `target_not_found` | `instance_not_found`, `run_not_found` |
| `target_closed` | `run_not_active`, `historical_run` |
| `rejected` | `unknown_signal`, `invalid_signal_arguments`, `structural_limit_exceeded`, `runtime_reserved_signal`, `self_target`, `request_id_conflict` |

`ExternalSignalResult` also carries `targetWorkflowId`, `targetRunId` (the run
that received it), `targetCommandId`, `targetSignalId`, `message` and
`retained`. A started child's handle has the same call for the child's current
run: `$child->signal('approve', ['Ada'])`.

A signal name the Server would refuse throws `InvalidSignalName` (reason
`invalid_signal_name`) in workflow code before any command is sent: an empty
or blank name, a control character (a byte below `0x20`, or `0x7f`), more than
191 characters or more than 255 bytes.

Changing the target, run, signal name or arguments of a recorded signal fails
replay with `NonDeterministicWorkflow` reason `external_signal_mismatch`. The
call cannot run inside `all()`, `parallel()` or `select()` groups and is not a
cancellation-scope member.

Use [inbound Message Streams](/build/message-streams/) instead when one workflow
instance needs repeated ordered input with stable message identities and a
replay-safe consumption cursor.

## Register a read-only query

```php
$worker->registerQuery(
    'orders.process',
    'status',
    static function (QueryContext $context): array {
        return [
            'workflow_id' => $context->workflowId,
            'activities_completed' => count($context->events('ActivityCompleted')),
        ];
    },
);

$status = $handle->query('status');
```

A query observes committed history. It must not perform an activity or mutate workflow state.

### Return bytes from a query

A query can return bytes as `AvroBinaryValue::fromBytes($bytes)`, also inside an array. `$handle->query()` gives it back unchanged. JSON can't hold such bytes, so if you read the HTTP answer yourself, take the value from `result_envelope`. The plain `result` field is left out.

## Apply a tracked update

```php
$worker->registerUpdate(
    'orders.process',
    'change-address',
    static fn (QueryContext $context, array $address): array => [
        'accepted' => true,
        'address' => $address,
    ],
);

$result = $handle->update(
    'change-address',
    [['city' => 'London']],
    waitFor: 'completed',
    requestId: 'order-1001-address-v2',
);
```

Reuse a stable request ID when a caller may retry the same update after losing its response. Use `waitFor: 'accepted'` when another process will observe completion later.

A request ID names one command. Retrying a signal or update with the same request ID and the same input returns the original receipt, and reusing it with a different name, arguments or run target throws `SignalFailed` or `UpdateFailed` whose `isRequestIdConflict()` is true. `conflict()` names what differs and `retainedCommandId()` the original command. Nothing is written, and the SDK doesn't resend it. Use a new request ID for new input.

If a `waitFor: 'completed'` wait ends before the update finishes, `update()` throws `UpdateStillPending` instead of returning a value. Call `update()` again with `$pending->requestId` to keep waiting. The Server returns the same update and doesn't apply it twice.

Use `Client::updateOutcome($workflowId, $pending->updateId)` to read the same update without another admission. This typed read defaults to `waitFor: 'completed'`: it throws `UpdateStillPending` while work is pending, then returns the result, including a completed `null`. If the Server is away for a moment, it asks again until `waitTimeoutSeconds` is over, or for 5 minutes without that setting.

A pending read preserves the stable update ID. The producer may omit the original request key on this GET path; `$pending->requestId` is then an empty string for an unknown key. Continue with `updateOutcome()` and that update ID. Never submit another update using an empty, inferred or internal hashed key.

### Refuse an update before it's accepted

Without a check, an update that breaks a rule is accepted first and then fails. The caller can't tell a bad request from a failed operation. Put `#[UpdateValidator]` on a method next to the update's handler:

```php
use DurableWorkflow\Attribute\Update;
use DurableWorkflow\Attribute\UpdateValidator;
use DurableWorkflow\Worker\QueryContext;

final class OrderWorkflow
{
    #[Update('approve')]
    public function approve(QueryContext $context, int $amount): int
    {
        return $amount;
    }

    #[UpdateValidator('approve')]
    public function validateApprove(QueryContext $context, int $amount): void
    {
        if ($amount <= 0) {
            throw new \DomainException('The amount must be positive.');
        }
    }
}
```

If the method returns, the Server accepts the update. If it throws or returns `false`, the update is refused, and its handler never runs. The caller gets `UpdateFailed`:

```php
use DurableWorkflow\Exception\UpdateFailed;

try {
    $handle->update('approve', [-5]);
} catch (UpdateFailed $refused) {
    if ($refused->rejectedByValidator()) {
        echo $refused->getMessage(), "\n";
    }
}
```

- `$refused->failureType` is the class of the exception, for example `DomainException`. An error in the handler gives it, too.
- `$refused->validationErrors()` returns errors by field, if the exception has an `errors()` method, as Laravel's `ValidationException` does.
- `$refused->validationFailed()` is true if the Server got no decision in time. Nothing was accepted, so try again with the same request ID.
- The check reads the history that is committed when it runs. Two checks at the same time can both pass, so the handler or the workflow still has to deal with two updates that exclude each other.
- The check can't start an activity or change the workflow. It isn't repeated when the workflow is replayed.
- Without attributes, call `$worker->registerUpdateValidator($workflowType, $updateName, $check)` after `registerUpdate()`.

### Update input the handler can't accept

The worker decodes a new update's arguments and checks them against the handler's declared parameter types before it calls the handler. If the envelope doesn't decode, or a value doesn't match its parameter, the worker fails that update. It doesn't fail the workflow task. The worker reports exception type `update_argument_decode_failed` and a fixed message that never contains the submitted value, with or without payload protection. Without payload protection, Native records that exception type on the update's `UpdateCompleted` history event, and the caller's update outcome carries the fixed message. With payload protection, Native Server 3.35.0 records and returns the refused update as the generic protected update failure, `ProtectedUpdateFailed` with the message "Protected update execution failed.", without the `update_argument_decode_failed` exception type, until Native preserves that code ([Server #1508](https://github.com/durable-workflow/server/issues/1508)). Either way, the handler doesn't run, the run continues, and later updates and workflow tasks proceed normally.

Without payload protection, Native Server refuses arguments that don't match the run's handler contract when the update is submitted, with `invalid_update_arguments`, so no worker claims them. Native can't inspect protected arguments, so with payload protection the worker's refusal is the check. It also covers an accepted update that reaches a handler that can no longer accept it, for example after a deploy changed the handler's parameter types.

An exception thrown by the handler after its arguments bind is still the handler's own failure. It reports the exception's class and message, or a fixed message under payload protection.

### Committed signals and updates the worker can't decode

Workflow code reads committed signal and update arguments from history through `signals()` and `updates()`. Replay never runs update handlers, so removing, retyping or changing a handler later doesn't affect runs that already recorded its updates.

Pass a kind as the second argument to declare what workflow code expects: an `ActivityResultKind` for the first argument, or an array of field names to kinds for a first argument that is a record.

```php
use DurableWorkflow\Worker\ActivityResultKind;

$approvals = $context->signals('approve', ActivityResultKind::Map);
$records = $context->updates('record', ['Value' => ActivityResultKind::Long]);
```

If this worker can't decode or open a recorded signal or update payload, for example because it was written under a payload key or codec this worker doesn't have, if an external payload's bytes no longer match the SHA-256 recorded in history, or if the value doesn't match the declared kind, the workflow task fails with `failure.reason` `payload_type_mismatch` and that event's history sequence as an integer. `failure.codec_error` carries a fixed code: `payload_decode_failed`, `external_payload_sha256_mismatch` or `value_kind_mismatch`. The failure is fenced to the claimed task, and the run stays open for a compatible worker or the restored object. If the external object of a recorded value is missing, the task fails only when the workflow reads the value. The Server then tries it again with a growing delay, and the run goes on once the object is restored. Workflow code can't catch this failure, and its message is fixed text that never includes the payload, the workflow type or the message name.

## Follow run transitions deliberately

Ordinary handle methods target the current run. `signalSelectedRun()`, `querySelectedRun()`, and `updateSelectedRun()` preserve the selected run guard. Choose selected-run methods for administrative tools whose answer must refer to one immutable run.

<div class="note"><strong>Message names are public contracts</strong><p>Version a message shape additively. Keep old workers able to decode histories that were already admitted.</p></div>
