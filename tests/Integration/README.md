# Live tests

`scripts/ci/live-tests.sh IMAGE` starts a Server and runs the tests in this directory against it.

CI runs them in `live-tests.yml`: for each pull request that changes something they can check, after each merge, and
every night. A skipped test fails the run. When a night's run fails, `live-tests-report.yml` opens an issue, and closes it
once a night passes. To check the report itself, start it by hand with the `run_id` of a run that failed.

# Cancellation

| Test | What it checks |
| --- | --- |
| `CooperativeCancellationTest` | A run or a scope is cancelled while it waits for a timer, a local or a remote activity, a group or a child. The callback's process stops, the cleanup runs once and before the original deadline, and a new worker goes on with it when the first one is killed. |
| `OpenUpdateBesideADeliveryTest` | While a scope's cancellation waits for a child or an activity, an update that cancels another scope stays open without a failed task, and another update is answered at once. |
| `StartedChildCancellationTest` | The parent is cancelled after it started a child without waiting for it, in a scope and outside. |
| `CleanupOutcomeTest` | What a run says about its cleanup, after a cancellation and after its time limit (durable-workflow/.github#985). |
| `LateScopeDeliveryLiveTest` | How much of its cleanup time a cancelled scope has left, after a delivery in time and after one that was interrupted for longer than that. A Server before 3.79.0 refuses the late one. Also an activity with `wait_cancellation_completed` that confirms its stop late or never. |
| `LocalActivityBeforeAFailureTest` | A local activity runs once, however often its workflow task fails after it, and corrected code goes on. |
| `ActivityCodecErrorTest` | An activity whose result or heartbeat details can't be encoded runs once, and the workflow gets the error. If the activity catches the error of `heartbeat()`, it goes on. A codec error of its own code is tried again. |
| `LargeValueTest` | Values that are too large for the Server. Results and heartbeats: each activity runs once, the run ends, and a replay gets the same results. Steps: the task fails with a clear message, and what has run isn't run again. Answers: the update or the query fails, and the workflow goes on. |
| `UpdateFailureTest` | The message of an error in an update's handler reaches the caller. |
| `SignalThatDoesNotFitTest` | The Server withdraws a signal with wrong arguments, and the run takes the next one. A signal that fits its declaration, or whose key is missing, stays. |
| `LocalActivityInCleanupTest` | A local activity in the cleanup of a cancelled scope, also for longer than the cleanup time. It runs again if the worker is killed, and is refused if the enclosing scope is still open. |
| `NativeCancellationScopeTest` | A workflow or an update cancels a scope, with each cancellation policy of a child. The parent goes on. |
| `NativeCancellationScopeWaitTest` | A scope is cancelled while it waits for a condition or a selected step (sdk-php#729). |
| `NestedScopeCancellationTest` | A scope is cancelled after a scope inside it had its own cancellation: by an update, by the workflow and with the whole run (sdk-php#912). Also while the inner scope waits for an activity to stop. |
| `CancelledScopeAwaitTest` | Each kind of step is awaited in a cancelled scope and outside of it (sdk-php#940). |
| `NativeScopedAbandonTest` | A scope is cancelled while an activity with the policy `abandon` runs (sdk-php#741). |
| `NativeSelectionPairTest` | A selection between a child, a group, a condition and a timer (sdk-php#741). |

Set `DURABLE_WORKFLOW_SCOPE_WAIT_EXPORTS`, `DURABLE_WORKFLOW_SELECTION_PAIR_EXPORTS` or
`DURABLE_WORKFLOW_SCOPED_ABANDON_EXPORTS` to a directory to keep each run's history export, and for the last two also the
workflow worker's claims. The replay fixtures `native-cancellation-scope-wait-*`, `native-selection-pair-*` and
`native-cancellation-scope-abandon-activity-*` were cut from them.

# A worker that stops

`WorkerStopTest` sends SIGTERM to a worker in the middle of a local activity, a query, an update, its validator or a side
effect. The worker finishes it. If `shutdownTimeoutSeconds` is over or the worker is killed, another worker goes on.

# Ordinary calls

`OrdinaryCallsTest` waits for an update that has no worker yet, sends a signal twice with one request ID, reads runs and
history in pages of two, and compares an activity's IDs across a retry. It also checks the worker's metrics.

## Installed control-request deadline acceptance

`tests/ControlRequestTimeoutTest.php` runs real local HTTP/TLS peers and proxies,
including stalled headers/body, slowly arriving responses, delayed CONNECT plus
stalled TLS, typed mutation errors, certificate/hostname refusal, injected private
CA, rotating credentials, URL encoding, worker/payload budget separation and
complete/incomplete response framing. It exercises cURL and the owned PHP socket
adapter. Fixtures use random loopback ports and retire their own processes/files.

Run it normally for source qualification. To make its HTTP clients load a fresh
normal Composer consumer instead, run from the source checkout with:

```bash
SDK_CONTROL_ACCEPTANCE_AUTOLOAD=/path/to/consumer/vendor/autoload.php \
  vendor/bin/phpunit tests/ControlRequestTimeoutTest.php
```

The parent test environment needs OpenSSL for its TLS fixtures and proc_open for
isolated peers. The HTTP-only child control disables TLS functions; that test-only
fixture requirement does not add an SDK runtime platform requirement. Also resolve
the consumer with Composer platform PHP8.1, ext-curl=false and ext-openssl=false to
verify installation compatibility. Keep source component evidence separate from
normally installed published-package acceptance.

# Activity workflow continuation v2

`ActivityContinuationV2Test.php` drives a managed Worker
against a real native Server
(server#1181, sdk-php#500). It covers an accepted chain of continuations with
no continuation history reads, exact retries after lost responses and gateway
errors, wire refusals, and declines caused by a signal, update admission, cache
mismatch, or carried poll state. The carried poll cases use real empty and
leased replies from the Server. The validation case needs PHP's cURL extension
to keep the control request open while the fixture holds a validation lease.
A cooperative cancellation request declines the continuation for the leased
activity and closes the workflow as cancelled after recording the activity once.
The standalone and parallel-member cases submit v2 from an actual lease.
They verify that the Server records the activity once, replays the decline,
and starts no proposed timer. The parallel sibling then finishes the run.
A stale attempt and a conflicting completion cause no ordinary replacement.
The suite also checks fallback after a refused, over-budget, or unavailable tail.

The response-loss cases introduce the fault after the live Server has committed
the completion. The refusal and decline cases check the Server's actual reply
and the Worker requests that follow it.

The cases are opt-in, and they skip unless the Server's cluster info advertises
the `v2` member of `activity_workflow_continuation`. A Server release without
v2 therefore never fails them. Use a disposable Server and its token. Do not
point the test at a shared runtime.

```sh
export DURABLE_WORKFLOW_CONTINUATION_V2_QUALIFICATION=1
export DURABLE_WORKFLOW_RUNTIME_URL=http://localhost:8080
export DURABLE_WORKFLOW_AUTH_TOKEN=test-token
vendor/bin/phpunit tests/Integration/ActivityContinuationV2Test.php
```

For installed-package qualification, install the published SDK with Composer
and run this test file with that installation's autoloader. Select a published
native Server image that advertises v2 and record its digest. The same command
can exercise a disposable Server backed by SQLite, MySQL, or PostgreSQL.

The live tests run all of the cases below in their part "low limits". To run them
by hand, use `LIVE_TESTS_LOW_LIMITS=1 scripts/ci/live-tests.sh`.

Set `DW_V2_LIMIT_PAYLOAD_SIZE_BYTES=524288` on the disposable Server and
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_RESULT_BUDGET=1` for PHPUnit to cover
the structural result-budget refusal. The oversized request uses a valid Avro
envelope and the retried ordinary completion uses the original result.

Set `DW_V2_LIMIT_HISTORY_TRANSACTION_SIZE=12` on the disposable Server and
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_NESTED_BUDGET=1` for PHPUnit to cover
the nested completion event limit. The fixture submits thirteen supported
timer commands on the first continuation, compares the history across the
refusal, and checks the ordinary fallback uses the original activity result
and poll.

For the expired-run decline, start the disposable Server with
`DW_RUST_MAINTENANCE_LOOP=0` and set
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_RUN_DEADLINE=1` for PHPUnit. The
case leases the activity before the run deadline and sends the continuation
after the deadline. Disabling the repair loop isolates the completion from
automatic timeout settlement.

For the native history-gap refusal, share the disposable Server's SQLite file as
described below and set `DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_SQL_FAULTS=1`.
The trigger is bound to the exact test run, fires inside the proposed transaction,
and is dropped before Worker fallback. The test checks the Server's typed response
and the complete history before and after the refusal.

For the external result decline, mount a directory at the same path in the Server
and the test, and set `DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT` to it and
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_EXTERNAL_PAYLOAD=1` for PHPUnit. The test
enables local external payload storage there.
The fixture uploads the original encoded activity result and substitutes the
returned reference on the first continuation. The Worker resumes the run from
the Server's carried poll and reads the same result through the payload endpoint.

To exercise an unavailable v2 receipt tail on SQLite, share the disposable
database directory with PHPUnit and set
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_SQLITE` to the absolute writable path
of its database file. That case temporarily removes one event from its own run
after the Server commits, forces the Worker to retry the identical request, and
restores the event before the Worker receives the real retry response. The
original carried lease is replayed without renewal and completes normally.
The invalid-receipt case uses the same fixture to change the committed receipt
version briefly. It restores the original receipt before the Worker handles the
Server's typed error and verifies that the ordinary fallback uses the original
result and carried workflow poll.

See server#1181 for the throughput benchmark.

# Recoverable history payload faults

`ActivityResultDecodeRecoveryTest` and `ExternalPayloadDecodeRecoveryTest` run
the activity-result and external-payload cases of the
[payload decode recovery corpus](../fixtures/payload-decode-recovery/README.md)
against a disposable Native Server. Each checks the fenced workflow-task fault,
its `failure.sequence` and `failure.codec_error`, an open run and completion of
the same run after the repair.

Set `DURABLE_WORKFLOW_RUNTIME_URL`, `DURABLE_WORKFLOW_CLIENT_TOKEN` and
`DURABLE_WORKFLOW_WORKER_TOKEN`. The client token also creates the test
namespace. Set `DURABLE_WORKFLOW_ACTIVITY_FAILURE_QUALIFICATION=1` for the
activity result. For the external payload, set
`DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_QUALIFICATION=1` and
`DURABLE_WORKFLOW_EXTERNAL_PAYLOAD_ROOT` to a directory mounted at the same path
in the Server and the test. The test enables local external storage there,
replaces the stored activity result with same-size bytes for two fenced
attempts, checks that Native refuses failures from obsolete leases with HTTP
409, restores the object and checks that the activity ran once. Both tests need
`pcntl` and `posix`.

The external payload test also checks that the Server's retry goes from one to
two failed attempts in a row, that the first one waits for at least 1,000 ms, and
that no worker gets the task earlier.

`UndecodableHistoryTest` runs a signal, an update, an activity and a child workflow
with a value that the worker can't decode. The run's description says why it stands
still, and the run goes on once a new worker process that can decode the value takes
over.

# Child workflows

`ChildWorkflowTest` runs three child workflows in one `all()`, lets one of them fail with each `failurePolicy`, and checks
the identity of a child that the parent starts first and awaits later.

# A signal to another workflow

`ExternalSignalTest` signals one workflow from another and compares the arguments that arrive.

# Worker-session requirement capabilities

`NativeWorkerSessionCapabilityTest.php` runs forked PHP workers against a
disposable Native Server, 3.70.1 or later (sdk-php#755):

```sh
export DURABLE_WORKFLOW_SESSION_CAPABILITIES_URL=http://127.0.0.1:8080
export DURABLE_WORKFLOW_AUTH_TOKEN=test-token
vendor/bin/phpunit tests/Integration/NativeWorkerSessionCapabilityTest.php
```

A session activity that requires `gpu:nvidia-l4` and `fs:documents` stays
unclaimed while only a worker without capabilities and a worker with one of
them poll, then runs on a worker that lists both and one more. A worker missing
a requirement is refused the session with `session_requirements_not_met`, a
worker at `maxConcurrentWorkerSessions` with `worker_session_limit_exceeded`,
and `listWorkers()` reports the registered capabilities and limit.

# Timeout cleanup and the history budget

`NativeTimeoutCleanupHistoryBudgetTest.php` runs forked PHP workers against a
disposable Native Server, 3.70.1 or later (sdk-php#754). Start the Server with
low continue-as-new thresholds so the budget loop reaches them in seconds:

```sh
docker run -d --name dw-native -p 127.0.0.1:8080:8080 \
  -e DB_CONNECTION=sqlite -e DW_AUTH_DRIVER=token -e DW_AUTH_TOKEN=test-token \
  -e DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=40 -e DW_V2_HISTORY_EVENT_WARNING_THRESHOLD=20 \
  durableworkflow/server:3.70.1
export DURABLE_WORKFLOW_TIMEOUT_CLEANUP_URL=http://127.0.0.1:8080
export DURABLE_WORKFLOW_AUTH_TOKEN=test-token
vendor/bin/phpunit tests/Integration/NativeTimeoutCleanupHistoryBudgetTest.php
```

The test covers these cases:

- A start with `timeoutCleanupSeconds` is refused with `TimeoutCleanupNotSupported`,
  both with no worker on the queue and with only a worker without cooperative
  cancellation.
- A run that waits an hour is interrupted at its work deadline. It releases what it
  holds in a shielded activity and closes timed out, with cleanup outcome
  `completed`.
- A child started with `'timeout_cleanup_seconds' => '20 seconds'` records an
  allowance of 20 and cleans up the same way. Its parent did not opt in.
- A loop reads `historyBudget()` each second and continues as new at the first
  recommendation. Replaying the closed run with a task far past every threshold
  continues at the same iteration.

Set `DURABLE_WORKFLOW_TIMEOUT_CLEANUP_EXPORTS` to a directory to keep each run's
history export and the workflow worker's claims. The `native-history-budget-*`
and `native-child-timeout-cleanup-durations` replay fixtures were cut from them.

# Payload protection

`UnprotectedStepTest.php` and `ProtectedResultTest.php` run a worker and a client with a key ring against the Server in
`DURABLE_WORKFLOW_SCOPES_URL`. They check that a step that protection doesn't cover ends the run at once, that the reason
for cancelling a scope and a side effect before a scope don't leave the worker as plain text, and that the results of
queries, updates and workflows are read from their encrypted envelopes.
