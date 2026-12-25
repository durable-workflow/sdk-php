# Live tests

`scripts/ci/live-tests.sh IMAGE` starts a Server and runs the tests in this directory against it.

## Cooperative cancellation source qualification

The CI workflow accepts `cooperative_qualification=true`. The `Connected
cooperative cancellation` job starts the published Native image
`ghcr.io/durable-workflow/server@sha256:fed9099a…` (3.58.0) alone on loopback with
SQLite, checks its reported version, protocol 1.20, `cooperative_cancellation`
and `activity_cancellation_acknowledgement`, and runs `CooperativeCancellationTest`
plus the persisted memo restart case with
`DURABLE_WORKFLOW_CHILD_POLICY_QUALIFICATION=1`. The mixed-language case may
skip when no Python and Rust candidates are given. The prepared-local cases
(run and scope composition, prepared stop receipts, prepared cleanup after a
SIGKILL, prepared groups and the mixed cascade) skip when the Server's cluster
info does not advertise `prepared_local_activities` (or
`prepared_local_activity_groups` for the group case). The job allows those
skips only when the cluster info it captured at startup lacks that capability.
Native does not serve prepared local activities yet (durable-workflow/server#1824).
Any other skip, and any failure, fails the job. It retains the JUnit
results and raw scenario histories for 90 days and removes the container. The
ordinary worker default is protocol 1.20.

This job used to build a historical Laravel Server commit from source.
Every such commit pins Workflow 2.15.x, which Composer refuses for security
advisories, so the job moved to published Native (#710). On Native 3.58.0 most
cooperative cleanup scenarios fail: Native refuses local activity commands in
cooperative cleanup (`cancellation_cleanup_command_not_available`,
durable-workflow/server#1821).

The same dispatch also runs `Connected Native scope cancellation` (#705). It starts the
published Server alone on loopback with SQLite and runs `NativeCancellationScopeTest` through
the same pinned PHP runner with `DURABLE_WORKFLOW_SCOPES_URL`. The workflow authors the real
`request_scope_cancellation` command for each child policy (`try_cancel`,
`wait_cancellation_completed`, `abandon`), and the scope's timer, activity and
child stop before delivery while the parent continues. All four cases must run: a skip
fails the job. The JUnit results and the scenario log are retained. The earlier testing-only `native-scope-request.php`
stand-in, which admitted a request through the Laravel overlay before Server
had a per-scope request command, is gone, along with the boundary cases that
depended on it.

`NativeCancellationScopeWaitTest` (sdk-php#729) runs against
`ghcr.io/durable-workflow/server@sha256:c2d9183b…` (3.63.2, whose
`cancellation_scopes` lists `condition_wait` and `selection_handle`) with
`DURABLE_WORKFLOW_SCOPE_WAITS_URL`. The live tests run it on the current Server.
On 3.63.2 a scoped untimed wait and a timed wait are cancelled by an update, the timed wait's timeout timer with it,
and a later signal reaches the next wait. A wait satisfied before the
cancellation keeps its result. A signal received while the cancelling update's
task is open stays off the cancelled wait. A scope delivers at a selection
handle, and a wait fenced at another boundary raises the cancellation when its
handle is awaited. A case skips without its URL. Set
`DURABLE_WORKFLOW_SCOPE_WAIT_EXPORTS` to a directory to keep each run's history
export; the `native-cancellation-scope-wait-*` replay fixtures were cut from
those exports.

`NativeSelectionPairTest` and `NativeScopedAbandonTest` (sdk-php#741) run
against `ghcr.io/durable-workflow/server@sha256:84fb7f55…` (3.67.0, whose
`selection_member_pairs` lists child/timer, group/timer and timer/condition,
and whose `cancellation_scopes` lists `abandon` among the activity policies)
with `DURABLE_WORKFLOW_SELECTION_PAIRS_URL` and
`DURABLE_WORKFLOW_SCOPED_ABANDON_URL`. The live tests run them on the current
Server, and a case skips without its URL. The scoped abandon cases release the
activity through a file named after the task queue, and for `before` the
workflow worker holds its `deliver` request (`prepare` for `before-try-cancel`)
until the activity's outcome is in history, so each outcome lands where the
case says. Set `DURABLE_WORKFLOW_SELECTION_PAIR_EXPORTS` or
`DURABLE_WORKFLOW_SCOPED_ABANDON_EXPORTS` to a directory to keep each run's
history export and the workflow worker's claims. The `native-selection-pair-*`
and `native-cancellation-scope-abandon-activity-*` replay fixtures were cut
from them, each replaying the history and the task fields of one recorded
claim. The five pairs that replay on earlier releases too are in
`tests/fixtures/selection-pairs`, outside the corpus that must prove a replay
change; `SelectionPairReplayTest` replays them.

The run/scope composition cases use the normal run cancellation API with the
explicit scalar scope Worker opt-in. They interrupt either a timer or a running
prepared local callback, requiring physical callback exit and its original scoped
stop receipt before delivery. They execute inherited scoped cleanup and
root cleanup within one original 30-second deadline, without application
heartbeats. The interruption case kills the owning Worker during scoped cleanup,
checks physical callback exit, and requires a replacement to replay the same
scope delivery and resume cleanup. Duplicate cancellation preserves its original
identity and deadline. These are connected source checks for the selected scalar
composition, with the scope Worker default still disabled.

The connected cases cover waiting timers, cold worker replacement, duplicate
request identity/deadline, a discarded successful delivery reply, shielded local
cleanup, local user heartbeats and cancellation during a blocked callback.
The payload case enables local storage in a unique namespace on a task-owned
shared volume. A cooperative worker hydrates and completes a value above the
ordinary 2 MiB request limit, and the proof checks the runtime's stored result
reference, byte count, digest and decoded value. Teardown removes the volume.
The local cases use a 60-second callback, request cancellation while it is active
and require canonical cleanup in less than ten seconds. They verify that both
callback and relay processes stop and that no late return marker appears.

The prepared group cases require explicit
`prepared_local_activity_groups` discovery. They admit two local members before
either callback starts, cancel both blocked callbacks without application
heartbeats and run a two-member shielded cleanup group. The cold case sends
SIGKILL to the owning worker during cleanup and verifies every callback and
relay stops. A replacement must retain the original canonical delivery, recover
both unresolved attempts and finish as Cancelled before the original 30-second
deadline. Raw histories include the request, attempts, joined stops and recovery
events. This source qualification does not replace the published mixed-language
cancellation cascade gate.

The optional `python_commit` and `rust_commit` inputs must both be exact public
Source SHAs. They build an actual Python child
worker and Rust activity consumer alongside the PHP worker. The mixed case
starts the child and a prepared PHP local activity together, waits for both
callbacks to enter, then requests cancellation with a 30-second budget. It
checks root lineage, genuine child cooperation, callback stops without app
heartbeats, stop receipts and stale Rust publication. It sends SIGKILL to the
PHP worker during shielded cleanup and starts a fresh worker, which must retain
the committed group boundary and finish both runs as Cancelled before the
original deadline. Duplicate cancellation cannot change that identity or budget.
The case also checks Server's shared cascade during cleanup and after recovery,
from both selected runs. The view must retain the original budget, both stop
receipts, the same delivery boundary, and the original-to-replacement cleanup
grant with its recorded unknown callback state.
It also records `remaining()` inside both the original and replacement PHP
workflow Fibers. Delivery must yield the identical value after replacement.
After prepared cleanup completes, the value must match that committed outcome's
timestamp and the original deadline, with positive remaining time. The retained
observations separate deterministic workflow time from runtime authority time.

The Rust consumer's published dependency is replaced by the exact Source
checkout in this qualification. Provenance retains each selected source commit, the actual
consumer lockfile, Python package versions, histories and worker observations.
Source results support the model's development. The final published-artifact
cascade and the Waterline inspection view remain separate required gates.

Explicit cooperative workers require Unix CLI, `pcntl`, `posix` and a transport
that supports bounded requests, downloads and uploads. The default transport
requires Guzzle with cURL for this opt-in mode. A worker control request shares
one five-second monotonic budget across discovery, payload uploads, the API
reply and downloads. Polls allow their requested wait plus five seconds, then
give task hydration one five-second budget shared by all references. Complete
transfers use finite temporary sinks, so a trickling body cannot restart a
per-read timeout or grow without a byte bound. The owning
worker alone renews the real task lease, observes its original request and
deadline, records user heartbeats and permits result encoding. Activity callbacks
run in a child process. Open handler-owned database or network connections in
that process. Changes to captured memory do not update the owning worker.
Parent connections and inherited shutdown hooks must not be used for callback
cleanup. Normal workers keep their existing execution model.

Stopping a callback does not roll back an external effect. Activities remain
subject to at-least-once execution and must make retries safe. Remote activity
lifetime is observed through the candidate1.20 activity status endpoint, with
no automatic user progress or activity lease renewal. The existing five-minute
lease requires authored heartbeats for longer attempts. Failed observations
abandon the attempt without writing an application failure. Connected remote
cases use separate workflow and activity workers, so workflow capacity remains
available to record canonical cancellation while a callback blocks. They cover
user/no-user heartbeats, cold workflow replacement, SIGTERM/SIGKILL and late
publication fencing. Active remote-attempt reclaim and exact published-tuple
qualification remain required before release.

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

`ActivityContinuationV2Test.php` drives a managed Worker with
`enableActivityContinuation` against a real native Server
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
with a value that the worker can't decode. The run's diagnostics name the value, and
the run goes on once a new worker process that can decode it takes over.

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
and `listWorkers()` reports the registered capabilities and limit. The
dispatch-only `Connected Native 3.70.1 parity` CI job runs the same cases.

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
The dispatch-only `Connected Native 3.70.1 parity` CI job runs the same cases.

# Payload protection

`UnprotectedStepTest.php` and `ProtectedResultTest.php` run a worker and a client with a key ring against the Server in
`DURABLE_WORKFLOW_SCOPES_URL`. They check that a step that protection doesn't cover ends the run at once, that the reason
for cancelling a scope and a side effect before a scope don't leave the worker as plain text, and that the results of
queries, updates and workflows are read from their encrypted envelopes.
