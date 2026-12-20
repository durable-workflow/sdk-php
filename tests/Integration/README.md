# Claimed-task proxy recovery

`scripts/qualify-claimed-task-recovery.php` checks a normally installed SDK
through real HAProxy routing to a killed Server node. It covers workflow lease
renewal, workflow completion and activity completion separately. Each case
requires one proxy 503, recovery in the original managed worker process,
completion of later work, typed results and exactly one canonical completion per
run. The socket-level PHPUnit matrix separately covers 502/503/504 and dropped
connections both before and after completion commit.

Use an isolated Compose project. Select exact published image digests and a
directory containing an ordinary Composer installation of the SDK. Do not use
a path repository or source override for published-package acceptance.

```sh
export DW_PUBLISHED_SERVER_IMAGE=ghcr.io/durable-workflow/server@sha256:<published-digest>
export DW_HAPROXY_IMAGE=haproxy@sha256:<published-digest>
export DW_SDK_CONSUMER_PATH=/absolute/path/to/composer-consumer
export COMPOSE_PROJECT_NAME=php-claimed-task-qualification
export COMPOSE_FILE=docker-compose.claimed-task-recovery.yml
docker compose up -d server target proxy
docker compose kill -s SIGKILL target
docker compose run --rm --no-deps qualify
docker compose down -v --remove-orphans
```

Both nodes must pass readiness before the target is killed. HAProxy deliberately
retains that node for the selected route until the first retry diagnostic, then
switches the route to the healthy node. The SDK uses its default HTTP transport.
The proxy admin socket stays inside the disposable network. No host ports are
published. Record the runner commit, exact SDK reference and image digests, PHP,
Avro and Guzzle versions, timestamps, outcome and original failures on the owning
issue or PR. Remove the task containers, volumes and consumer after recording
the result. Do not reuse this topology for production or point it at a shared
runtime.

# Typed service target namespace

`scripts/qualify-service-namespace.php` runs a PHP caller and target in two fresh
namespaces against a disposable published token-auth Server. It installs a
catalog operation through the admin API, calls it with typed `targetNamespace`
options and checks int64/Unicode/null results, original caller authority, target
binding, one admission, one terminal service delivery and one workflow completion.
It uses the fixture credentials from `docker-compose.claimed-task-recovery.yml`.

After starting that isolated topology as described in the claimed-task recovery
section, run this script in a PHP CLI environment connected to its network:

```sh
php scripts/qualify-service-namespace.php /consumer/vendor/autoload.php http://server:8080
```

Use an ordinary Composer-installed SDK for published-package acceptance. Record
its exact version/reference, the runner commit, published Server digest and
scenario result on the SDK issue. The script stops its two worker processes and
removes their temporary files. The namespaces and catalog are disposable data in
the isolated runtime, removed with its task volumes. Do not run it on a shared
runtime or use production credentials.

# Runtime External Payload Restart

`runtime-external-payloads.php` is a manual integration test against an isolated
published Server and MySQL. It is not a benchmark or a production operation.
Install this checkout's Composer dependencies first.

Configure the disposable Server with `DW_AUTH_TOKEN=external-payload-fixture`,
`DW_RUNTIME_CREDENTIALS_ENABLED=true`, poll dispatch, a one-second worker poll
timeout, and a writable `/payloads` directory owned by its PHP user. Run
`server-bootstrap` and wait for `/api/ready` before starting this test. Preserve
MySQL data and `/payloads` when restarting. Do not point it at a shared runtime.

In a PHP environment with network access to that Server:

```sh
export RUNTIME_URL=http://localhost:8080
export RUNTIME_PROOF_DIRECTORY="$(mktemp -d)"
php tests/Integration/runtime-external-payloads.php prepare
```

`prepare` creates the test namespace and enables local external storage above
64 bytes. The authored value exceeds 2 MiB, so the encoded input, activity
arguments/result, workflow result and query result cannot pass through the
ordinary 2 MiB JSON request path. The SDK must upload them to the runtime.
In another terminal, with the same environment, start the worker:

```sh
php tests/Integration/runtime-external-payloads.php worker
```

Then create one completed workflow and one durably waiting workflow:

```sh
php tests/Integration/runtime-external-payloads.php start
php -d memory_limit=512M tests/Integration/runtime-external-payloads.php maximum
```

After it confirms the completed result and waiting history, stop the worker,
Server, and MySQL. Start MySQL and Server again, wait for readiness, and start a
new worker process with **unchanged source**. Keep the original `runs.json` in
`RUNTIME_PROOF_DIRECTORY`, then run:

```sh
php tests/Integration/runtime-external-payloads.php verify
php -d memory_limit=512M tests/Integration/runtime-external-payloads.php verify-maximum
php tests/Integration/runtime-external-payloads.php boundaries
```

`verify` checks the old completed result, queries committed activity history on
the waiting run, verifies that a large uploaded signal still obeys Server's
structural payload limit, then sends an above-inline-threshold digest signal
and checks the resumed result byte for byte. Transport offload must not bypass
operation-specific admission limits. `boundaries` verifies downloads with separate operator/worker credentials,
rejects those credentials in another namespace, and rejects even an
administrator's attempt to use the reference in the wrong namespace. It creates
only disposable fixture credentials, not provider credentials.

The worker uses only its fixture worker credential; the client uses only its
fixture operator credential. Run the worker with `php -d memory_limit=512M`
for the maximum-size case. This is SDK process memory, not a change to Server's
HTTP memory or request limits. `maximum` and `verify-maximum` require a published
Server with a working 64 MiB external-payload transport.

Record the exact Server image digest, SDK revision or installed package, PHP,
Avro, Guzzle and MySQL versions, outcome and any failed attempts on the owning
PR. Remove the disposable runtime, its volumes, and the proof directory when
finished. `RUNTIME_SDK_AUTOLOAD` can select a clean installed consumer's Composer
autoloader for post-release validation.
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

The same dispatch also runs `Connected Native scope cancellation`, which
qualifies workflow-requested scope cancellation (#705) on the immutable
published Native images rather than a source overlay. It starts
`ghcr.io/durable-workflow/server@sha256:fed9099a…` (3.58.0, which advertises
`cancellation_scopes` v1) and `ghcr.io/durable-workflow/server@sha256:50e353f1…`
(3.57.0), each alone on loopback with SQLite, checks each one's reported
version and scope capability, and runs `NativeCancellationScopeTest` through
the same pinned PHP runner with `DURABLE_WORKFLOW_SCOPES_URL` and
`DURABLE_WORKFLOW_PRE_SCOPES_URL`. On 3.58.0 the workflow authors the real
`request_scope_cancellation` command for each child policy (`try_cancel`,
`wait_cancellation_completed`, `abandon`), and the scope's timer, activity and
child stop before delivery while the parent continues. On 3.57.0 the Worker
refuses the scope before anything is recorded. All four cases must run: a skip
fails the job. The JUnit results and the scenario log are retained, and both
containers are removed. The earlier testing-only `native-scope-request.php`
stand-in, which admitted a request through the Laravel overlay before Server
had a per-scope request command, is gone, along with the boundary cases that
depended on it.

`NativeCancellationScopeWaitTest` (sdk-php#729) runs against
`ghcr.io/durable-workflow/server@sha256:c2d9183b…` (3.63.2, whose
`cancellation_scopes` lists `condition_wait` and `selection_handle`) with
`DURABLE_WORKFLOW_SCOPE_WAITS_URL`, and against a Server that runs scopes
without waits (3.61.0 or 3.62.0) with `DURABLE_WORKFLOW_PRE_SCOPE_WAITS_URL`.
The connected job does not run it yet. On 3.63.2 a scoped untimed wait and a
timed wait are cancelled by an update, the timed wait's timeout timer with it,
and a later signal reaches the next wait. A wait satisfied before the
cancellation keeps its result. A signal received while the cancelling update's
task is open stays off the cancelled wait. A scope delivers at a selection
handle, and a wait fenced at another boundary raises the cancellation when its
handle is awaited. On the Server without waits, the Worker refuses the scoped
wait before it is recorded. A case skips without its URL. Set
`DURABLE_WORKFLOW_SCOPE_WAIT_EXPORTS` to a directory to keep each run's history
export; the `native-cancellation-scope-wait-*` replay fixtures were cut from
those exports.

`NativeSelectionPairTest` and `NativeScopedAbandonTest` (sdk-php#741) run
against `ghcr.io/durable-workflow/server@sha256:84fb7f55…` (3.67.0, whose
`selection_member_pairs` lists child/timer, group/timer and timer/condition,
and whose `cancellation_scopes` lists `abandon` among the activity policies)
with `DURABLE_WORKFLOW_SELECTION_PAIRS_URL` and
`DURABLE_WORKFLOW_SCOPED_ABANDON_URL`. The two receipt-ordered condition cases
need a 3.67.0 Server started with `DW_ORDERED_CONDITION_WAIT_AUTHORING=1`, named
by `DURABLE_WORKFLOW_ORDERED_SELECTION_PAIRS_URL`. The refusal cases need a
Server without the pairs and without scoped `abandon` (3.65.0), named by
`DURABLE_WORKFLOW_PRE_SELECTION_PAIRS_URL` and
`DURABLE_WORKFLOW_PRE_SCOPED_ABANDON_URL`. The connected job does not run them
yet, and a case skips without its URL. The scoped abandon cases release the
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

For the native history-gap and nested deadline refusals, point PHPUnit at a
disposable Server and set `DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_SQL_FAULTS=1`.
Use the SQLite fixture file described below, or supply
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_DSN`,
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_DB_USER`, and
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_DB_PASSWORD` to PHPUnit with the
matching MySQL or PostgreSQL PDO driver. The fixture user needs permission
to create and drop triggers on its disposable database and trigger functions
on PostgreSQL. Each trigger is bound to the exact test run, fires inside the
proposed transaction, and is dropped before Worker fallback. The tests check
the Server's typed response and the complete history before and after refusal.

For the external result decline, enable local external payload storage in the
disposable Server's test namespace and set
`DURABLE_WORKFLOW_CONTINUATION_V2_FIXTURE_EXTERNAL_PAYLOAD=1` for PHPUnit.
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


## The default continuation option across Server and SDK versions

`tests/smoke/activity-continuation-default.php` drives a managed Worker over
real HTTP and reports which completion path it took: requests that asked for a
tail, continuation history reads, version 1 and version 2 continuation
requests, and ordinary activity completions. It uses only APIs that released
SDKs share, so the same file drives the source checkout and a published SDK
installed with Composer (server#1435).

Point it at a disposable native Server. Run it once against a release that
advertises the `v2` member and once against one that advertises only version
1. Set `CONTINUATION_OPTION` to `omitted`, `true` or `false`:

```sh
export DURABLE_WORKFLOW_SERVER_URL=http://127.0.0.1:8080
export DURABLE_WORKFLOW_AUTH_TOKEN=test-token
CONTINUATION_OPTION=omitted php tests/smoke/activity-continuation-default.php \
  vendor/autoload.php start /tmp/default.json
php tests/smoke/activity-continuation-default.php vendor/autoload.php replay /tmp/default.json
```

`start` runs five-step workflows to completion. With `STOP_AFTER_ACTIVITIES`
set, the Worker shuts down after that many activities and leaves the runs in
flight. A later `work` phase with the same state file, task queue and another
SDK or Server version finishes them. `replay` replays every prefix of each run
that ends in an activity result with the loading SDK's `Replayer` and checks the
command the Server recorded next and the run's result.

# Condition-wait resolution clock

`ConditionWaitResolutionClockTest.php` runs managed PHP workers against a
disposable Native Server that carries the v1 resolution clock
(server#1424, .github#525). Start it with `DW_ORDERED_CONDITION_WAIT_AUTHORING=1`
so the ordered-update case runs, then:

```sh
export DURABLE_WORKFLOW_CONDITION_CLOCK_QUALIFICATION=1
export DURABLE_WORKFLOW_RUNTIME_URL=http://127.0.0.1:8080
export DURABLE_WORKFLOW_AUTH_TOKEN=test-token
vendor/bin/phpunit tests/Integration/ConditionWaitResolutionClockTest.php
```

The cases cover the registered capability and authored policy, a signal
confirmation read on the first execution by a replacement worker, a cold
replacement and an offline replay of the exported history reading the same
instant, the Server refusing `complete_workflow` without the confirmation, an
unconfirmed `fail_workflow` from a throwing predicate, and an ordered update
resolution. Each case uses its own task queue and reaps its forked workers.
# PHP and Rust typed activity failures

Run the two fixtures in `polyglot-activity-failure` against the same disposable
Native Server and queue. Set `DURABLE_WORKFLOW_RUNTIME_URL`,
`DURABLE_WORKFLOW_TASK_QUEUE` and `DURABLE_WORKFLOW_WORKER_TOKEN` for both
processes. Set `DURABLE_WORKFLOW_CLIENT_TOKEN` for the PHP driver.

Build and start the Rust worker with
`cargo run --locked --manifest-path tests/Integration/polyglot-activity-failure/Cargo.toml`.
With that worker polling, run
`php tests/Integration/polyglot-activity-failure/run.php /path/to/vendor/autoload.php`
using an exact installed PHP SDK with `ActivityFailure` and PHP's `pcntl` and
`posix` extensions. The driver starts a PHP worker, calls each language from
the other and reads the durable failure from each workflow's history. Each
caller must see `ledger.period_closed`, a non-retryable terminal failure, and
one attempt.

# Empty collections with Rust

Run the PHP and Rust workers against the same disposable Native Server 3.35.0
and task queue. Set `DURABLE_WORKFLOW_RUNTIME_URL`,
`DURABLE_WORKFLOW_TASK_QUEUE` and `DURABLE_WORKFLOW_WORKER_TOKEN` for both
processes. Set `DURABLE_WORKFLOW_CLIENT_TOKEN` for the PHP driver.

From the SDK checkout, start the Rust SDK 5.5.0 fixture with
`cargo run --locked --manifest-path tests/Integration/polyglot-empty-collections/Cargo.toml`.
Run `php tests/Integration/polyglot-empty-collections/run.php /path/to/vendor/autoload.php`
with the PHP SDK 3.44.0 installed and the `pcntl` and `posix` extensions
enabled. The driver starts the PHP worker and checks both caller directions
using the [shared golden frame](https://github.com/durable-workflow/.github/pull/551).

The Rust activity binds an ordinary PHP empty list to a Rust map and returns
the golden frame. The PHP activity binds the Rust empty map to a native PHP
array and returns that array directly. Rust reads this result as a map. Both
paths check null, the original numeric-looking map keys, and nested
collection shapes.

# Shared Laravel task queue with Rust

Use the same disposable Native Server for the PHP and Rust Laravel workers.
Set `SDK_VERSION` to the exact published PHP package and `PHP_APP` to a new
directory. From this SDK checkout, prepare the PHP consumer:

```sh
composer create-project laravel/laravel:^12.0 "$PHP_APP" --no-interaction --prefer-dist
composer --working-dir="$PHP_APP" require "durable-workflow/sdk:$SDK_VERSION" --no-interaction --prefer-dist
php "$PHP_APP/artisan" vendor:publish --tag=durable-workflow-config
php tests/Integration/polyglot-shared-default/configure-php-app.php "$PHP_APP"
```

Set `DURABLE_WORKFLOW_RUNTIME_URL` for every process. Leave
`DURABLE_WORKFLOW_TASK_QUEUE` unset and set `DURABLE_WORKFLOW_WORKER_TOKEN` to run
`php "$PHP_APP/artisan" durable-workflow:worker --poll-timeout=1`. The worker
should announce queue `default`, workflow `shared-default.php-workflow`, and
activity `shared-default.php-activity`.

With both Laravel workers polling, set `DURABLE_WORKFLOW_CLIENT_TOKEN` and run
`php tests/Integration/polyglot-shared-default/start-php.php "$PHP_APP"`.
The PHP workflow calls `shared-default.rust-activity` and should receive
`rust`. Start `shared-default.rust-workflow` through the Rust Laravel
integration. It calls `shared-default.php-activity` and should receive
`php`. Neither activity call supplies a queue.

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

For the Native backoff receipt, run the test on the same host as the disposable
Server and also set `DURABLE_WORKFLOW_NATIVE_RETRY_QUALIFICATION=1`. This requires
Native 3.35.1 or a release that includes server#1501. The test verifies that the
retry disclosed by describe advances from one to two consecutive faults and that
its first `available_at` is at least 1,000 ms after the initial failure request
started. The next claimed task must match that retry and arrive no earlier than
the disclosed availability. The JSON receipt records both faults and their retry
diagnostics.

# Declared staged patches without Server support

`scripts/qualify-staged-patch-fallback.php` checks which branch a declared
staged patch takes on a disposable Native Server (#671). Each subcommand runs in
its own PHP process and loads the SDK from the autoload path it is given, so an
older installation can record a run and a newer one can resume it:

```sh
php scripts/qualify-staged-patch-fallback.php worker  <autoload> <url> <token> <queue> '["rollout"]'
php scripts/qualify-staged-patch-fallback.php start   <autoload> <url> <token> <queue> <workflow-id> <sleep-seconds>
php scripts/qualify-staged-patch-fallback.php inspect <autoload> <url> <token> <workflow-id> --wait
```

Pass `null` instead of the ID list for an undeclared worker. The workflow calls
`patched('rollout')`, sleeps and calls it again; `inspect` prints the version
markers and the result. Run it against Native 3.53.0 with
`DW_WORKFLOW_TURN_ENROLLMENT` on and off, and against a Native release before
3.37.0, which offers no staged patches. On every Server a fresh run on a worker
that declares the ID records no marker and returns `false` until the patch is
staged and activated. To check replay, start a run with a long sleep on the
older SDK, stop that worker once `TimerScheduled` is recorded and finish the run
with the newer one: it must keep the recorded decision. Remove the containers
and their network afterwards.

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
