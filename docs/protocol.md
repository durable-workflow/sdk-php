# Standalone protocol

The SDK sends control-plane version `2` to workflow, schedule, namespace,
search-attribute, and service-operation routes. Cluster discovery uses
`/api/cluster/info`. Worker requests use protocol `1.20` under `/api/worker`.
Every request also carries `X-Namespace`; control and worker bearer tokens can
be configured independently. `Client::withNamespace()` creates another client
selection without mutating the original or replacing its transport, codec, or
authentication.

For a Server that supports only worker protocol `1.19`, set
`workerProtocolVersion: '1.19'` when constructing the client. Cooperative workers
require protocol `1.20`, an explicit worker opt-in and compatible runtime
capabilities. Changing the protocol version does not enable optional worker
features.

## Payloads

New payloads use the platform's fixed recursive Avro Value schema:

```text
base64(C3 01 || CRC-64-AVRO fingerprint || Avro Value datum)
```

`AvroPayloadCodec` delegates schema parsing, binary encoding, and datum reading
to the official `apache/avro` Composer package. Its fixed-schema writer keeps
map keys as ordered string/value pairs until the binary encoder receives them,
avoiding PHP's numeric-key coercion. The bundled writer-schema fingerprint
selects the immutable schema; unknown fingerprints and incompatible branches
fail with `unsupported_payload_schema` instead of falling back to JSON. Each
named union branch preserves null, boolean, signed 64-bit integer, finite
double, bytes, UTF-8 string, list, or string-keyed map identity.

PHP strings select the UTF-8 string branch. Use
`AvroBinaryValue::fromBytes($bytes)` to select the bytes branch. PHP arrays use
`array_is_list()` to distinguish lists from maps; every map key must be a
string, and keys are never stringified. Use `AvroMapValue::fromPairs()` for an
empty map or keys such as `"0"` that PHP arrays cannot retain as strings.
Decoding returns the adapter whenever a native array would lose map identity,
and re-encoding it preserves the original map. The adapter supports read-only
offset access, `count()` and `foreach`. Iteration retains the original string
keys. `toArray()` produces a shallow PHP array, so a key such as `"42"`
becomes integer `42` under PHP's usual rules.

The worker supplies that array projection for a handler parameter declared
`array` or `?array`. Keep the adapter or use `AvroMapValue::fromPairs()`
when sending an empty or numeric-keyed map. Convert objects, resources, dates,
UUIDs, decimals, enums, and arbitrary-precision integers to explicit supported
values before starting work.

### Decode limits

Every binary Avro payload the SDK decodes is bounded, so a small hostile frame
can't expand into millions of allocations or exhaust the stack. The defaults
are the same in every Durable Workflow SDK:

| Limit | Default | Refusal |
| --- | --- | --- |
| Decoded values per payload | 1,048,576 (`AvroPayloadCodec::DEFAULT_MAX_VALUES`) | `avro_value_limit_exceeded` |
| Array and map nesting | 1,024 levels (`AvroPayloadCodec::MAX_DEPTH`) | `invalid_payload_framing` |
| Array or map block count | no more than the bytes left in the frame | `avro_block_count_exceeds_input` |

Each value counts once toward the value limit (the top-level value, every
array item and every map value), and so does each map key. The count belongs
to one decode call. A block count larger than the remaining input is refused
before anything is allocated, because every item takes at least one byte.
Refusals are `CodecException`s whose message starts with the code. A protected
payload whose opened plaintext is over a limit reports
`payload_plaintext_invalid`, like any other invalid plaintext.

Set the limits on the codec the client uses. Its workers, their replays,
external payloads and protected payloads opened through that client all apply
them. Give an offline `Replayer` the same codec:

```php
use DurableWorkflow\Client;
use DurableWorkflow\Codec\AvroPayloadCodec;
use DurableWorkflow\Worker\Replayer;

$codec = new AvroPayloadCodec(maxValues: 4_194_304, maxDepth: 64);
$client = new Client($baseUri, token: $token, codec: $codec);
$replayer = new Replayer($codec);
```

`maxValues` must be at least 1. `maxDepth` can only lower the nesting limit,
from 1,024 to as low as 1: 64 matches the Server's Avro JSON bound. Lowering
either limit also refuses payloads already recorded in workflow histories, so
check what your workflows have stored first.

Service-operation arguments use the same codec as workflow payloads. The SDK
sends the encoded argument blob with its `payload_codec` name to the public
`/api/service-endpoints/{endpoint}/services/{service}/operations/{operation}/execute`
surface. Start forces asynchronous/accepted semantics and returns a
handle for describe and cancel; execute waits for completion unless its
immutable `ServiceOperationOptions` specifies another wait policy.

## Run targeting

A workflow ID identifies a stable instance whose current run may change after
continue-as-new. Ordinary handle operations resolve the current run. A handle
returned from `startWorkflow()` also retains the selected run ID; methods such
as `querySelectedRun()`, `cancelSelectedRun()`, and `resultOfSelectedRun()` put
that ID in the URL so the server rejects stale targeting.

## Visibility and schedule paging

`Client::listWorkflows()` maps `workflow_type`, `status`, `query`, `page_size`,
and `next_page_token` to the public visibility route and returns a typed page.
`Client::listSchedules()` returns a typed page containing mapped schedules, the
server's exact `next_page_token`, and the complete raw response envelope. Its
supported filters map `status`, `workflowType`, `query`, `pageSize`, and
`nextPageToken` to `status`, `workflow_type`, `query`, `page_size`, and
`next_page_token`, respectively. Status and workflow type are exact matches;
the visibility query is passed unchanged to the server's schedule visibility
parser. Multiple filters are combined by the server with AND semantics. The
SDK maps the returned page as-is and does not apply client-side filtering.

Continuation tokens are opaque. Pass a non-null token back unchanged with the
same namespace, status, workflow type, and visibility query. A null token ends
the traversal. Malformed, filter-mismatched, cross-namespace, and stale tokens
are not converted into empty pages: `ServerException` retains the HTTP status,
machine-readable reason, and the complete response in `details`, including
field errors and last-safe-cursor evidence supplied by the server.
`Client::scheduleHistory()` exposes the route's `limit` and `after_sequence`
cursor without converting server refusals into empty results.

## Replay

PHP workflow handlers use straight-line calls on `WorkflowContext`. On each
workflow task the worker starts a new Fiber, re-runs the handler from the
beginning, and suspends the Fiber whenever a replayable command is reached. The
replayer matches command shapes and details against positive durable sequence
numbers, then resumes the call with recorded activity, child-workflow, timer,
condition-wait, selection, or side-effect history. A durable code-version choice
emits the language-neutral
`record_version_marker` command and resumes from `VersionMarkerRecorded` with
the recorded decision, including after a worker restart or maximum-version
increase. Activity, child-workflow, timer, and side-effect results resume from
their matching history in the same way. Recorded failures are thrown from the same call site.
A changed command order fails the task with a typed
`NonDeterministicWorkflow` error instead of executing different work.

Every replay owns a distinct `WorkflowContext` and Fiber. The context rejects
operations from any other Fiber, so nested, sequential, or otherwise
interleaved workflow executions cannot consume one another's execution state.
Generator-returning workflow handlers are not part of the 2.0 service-mode
contract.

Attribute-discovered workflow entry points, queries, and updates receive a newly
constructed handler for every invocation. Class registration uses a fresh
constructor or transient container resolution. Custom construction uses an
explicit `WorkflowFactory`; it creates local mutable state while retaining
configured injected services. Existing workflow objects and singleton workflow
bindings require a factory migration rather than shallow cloning. Invalid
factories are rejected before polling, or produce a recoverable replay error if
they become invalid later. Activity handlers use their resolved service instance
across tasks. Low-level callable registrations keep the lifetime and captured
state of the callable supplied by the application.

The runtime fetches all paginated history before replay. Activity handlers can
heartbeat and observe cancellation. Query handlers receive immutable committed
history; update handlers receive the accepted update and return a
`complete_update` command. SIGINT/SIGTERM request graceful loop shutdown when
the `pcntl` extension is available.

Managed worker registration advertises a command contract for every registered
workflow type. Its `queries` and `updates` lists come directly from that
worker's handler registries, including empty lists when a workflow has no such
handlers. The server can therefore snapshot the declared names when a run
starts and route later query or update requests without depending on PHP
framework metadata.

## Worker poll envelopes

`Client::pollWorkflowTaskResponse()`, `Client::pollActivityTaskResponse()`, and
`Client::pollQueryTaskResponse()` return the complete worker-protocol response
without discarding fields when no task is leased. This preserves `poll_status`,
`reason`, `protocol_version`, `server_capabilities`, and endpoint-specific or
future protocol metadata. The task-only `pollWorkflowTask()`,
`pollActivityTask()`, and `pollQueryTask()` methods delegate to the full response
methods and return only an array task or `null`.

## Durable selection

`WorkflowContext::select()` emits every activity, child-workflow, timer,
condition-wait, or nested ordinary group member with stable selection identity.
The server records one eligible winner before the worker resumes. The returned
`SelectionResult` includes its key, index, operation kind, durable identity,
typed outcome, and one `DurableOperationHandle` per member. Non-winning handles
continue and can be awaited or explicitly cancelled; winner replay never depends
on the order in which later terminal events are delivered.

Handle `cancel()` is a void request and never reports a terminal outcome. Only
committed `SelectionOperationCancelled` history proves cancellation won the
race; when completion commits first, no cancellation marker is written,
replay still advances past the void cancel call, and `await()` returns that
committed result.

`DurableWorkflow\Worker\PollResponse::isTerminal()` classifies stop decisions
from typed fields, not human-readable error text. Stale registrations
(`stale_worker_registration` or `worker_heartbeat_stale`) and server stop/drain
outcomes (`draining`, `stopped`, `worker_draining`, or `worker_stopped`) are
terminal. `Worker::tick()` stops all subsequent polling on those outcomes.
Managed `Worker::run()` stops on stop/drain outcomes. On a stale registration,
whether a poll reports it or a task operation answers HTTP `409`
`stale_worker_registration`, `run()` drops every claim held by the fenced
incarnation without completing, failing or heartbeating it, registers again
as a new incarnation and resumes polling. Lease expiry redelivers the dropped
work. Consecutive recoveries back off with jitter (immediate, then 1 s,
doubling to 60 s), and the backoff resets after a healthy heartbeat interval.
Pass `stopOnStaleRegistration: true` to stop instead. HTTP `409` or `404`
`worker_not_registered`, the answer of a Server without a record of the worker,
is recovered the same way, whatever that option says. A stale answer to a query
poll alone decides nothing, because Servers up to 3.75 also send it in that
case: the next workflow poll, activity poll or heartbeat decides. `empty`, `timeout`, `workflow_task_pending`, and
other non-terminal no-task outcomes remain idle. A terminal HTTP `409` poll body
is returned as the same response envelope; unrelated conflicts remain
`ServerException` failures.

`Worker::run()` adopts a valid `heartbeat_interval_seconds` from the worker
registration response and from later heartbeat acknowledgements. An invalid or
missing registration cadence preserves the configured fallback, while an
invalid later acknowledgement leaves the current valid cadence unchanged.
Because the managed PHP worker is synchronous, it bounds each individual long
poll below the active heartbeat interval when possible, refreshes proactively
when the next poll would reach the cadence, and rechecks after every workflow,
activity, and query response. Poll timeouts and ordinary empty responses retain
their normal non-terminal semantics while idle workers remain fresh.

Managed workers also retry a poll when its transport failure carries a complete
worker-protocol envelope that explicitly marks the refusal as retryable. The
SQLite `backend_lock_pressure` response is recognized by its HTTP 503 status,
typed `poll_status` and `reason`, empty task, and valid retry delay. Retries stay
on the same poll kind and worker registration, use capped backoff, refresh the
worker heartbeat while waiting, and check for shutdown in short sleep slices.
The optional `transientPollRetryObserver` constructor callback receives the
task kind, consecutive attempt, chosen delay in seconds, and `ServerException`
for operational telemetry. Authentication errors, malformed successful replies,
and structured refusals outside the supported retry contracts still throw.

For an upstream response without a JSON object/array, the transport preserves
the HTTP status without including the response body in diagnostics. Managed
polling and worker heartbeats retry HTTP 502/503/504 and 520/521/522/523/524/530
with capped backoff and responsive shutdown. Polls retain their original
`poll_request_id` because a proxy error does not prove that no task was claimed.
These failures do not authorize retrying registration or task completion: an
uncertain acknowledgement is surfaced without repeating the handler or sending
a replacement failure acknowledgement. Other HTTP statuses remain terminal.

Temporary database connection loss is reported as HTTP 503
`backend_unavailable` with `outcome=unknown`. The managed worker validates the
operation and request identity, then retries registration, heartbeat, or polling
with capped backoff. A poll reuses its original `poll_request_id`: the database
may have committed a claim before the connection disappeared, so `task=null`
does not establish that no lease exists. This does not make arbitrary database
errors or unrelated structured HTTP 500/503 responses retryable.

With negotiated `task_delivery`, worker polls use `/offers`. An offer alone
grants no execution authority. Positive acceptance includes the original
registration token and selected offer packet; its request body remains fixed
through uncertain replies. Managed workers retain this state across client
clones and honor the normal retry backoff. If using the low-level
`poll*TaskResponse()` methods, catch `TaskDeliveryUncertain` and retry with its
`details['poll_request_id']` on the same Client. An ordinary empty response to
an acceptance does not prove that no claim committed, and neither does a
retryable `503 task_offer_read_key_unavailable` from a replica that cannot read
the packet. Definitive refusal requires
HTTP `409` and exactly `task`, `poll_status`, and `reason`, with literal
`task: null`. The only accepted status/reason pairs are
`task_offer_expired` / `task_offer_expired`,
`task_offer_unclaimable` / `task_offer_unclaimable`,
`task_offer_lease_ended` / `task_offer_lease_ended`,
`task_offer_conflict` / `task_offer_conflict` and
`stale_worker_registration` / `worker_registration_lost_authority`.
The first four release only the selected packet and return an empty poll
response; the next logical poll uses a new identity. Authority loss ends only
its original registration incarnation. Other pending requests and replacement
registrations remain separate. The Server must establish these outcomes from
receipt-first reconciliation and authoritative claim/registration state.

Uncertainty is bounded. The SDK anchors the packet's `expires_at_ms` to its
monotonic clock, capped by the negotiated `acceptance_timeout_seconds`. If no
definitive answer arrives 30 seconds after that deadline, the next uncertain
reply releases the packet without running it. The poll returns `task: null`,
`poll_status: empty`, and `reason: task_offer_unconfirmed`. A claim that did
commit expires and is redelivered.

Before any packet is selected, a `404` or `405` from the offer route selects
legacy polling for the rest of that registration; the same logical poll
continues on the legacy route. A later registration negotiates again. The
managed worker retries `503 task_offer_issuance_unavailable` with backoff.
A completion-carried poll keeps its legacy poll identity, because the Server
binds the carried lease to it. Recovering that lease uses the legacy route even
in offer mode.

The default transport checks the complete original UTF-8 JSON response for
duplicate decoded member names before associative decoding. This also applies
inside a progress envelope. Invalid bytes, trailing data, extra fields, mixed
pairs, conflicting exception fields and successful terminal hints retain the
selected packet without running a handler. Discovery before selection keeps its
existing poll classification. A custom transport must provide original-byte
validation through `Transport\TaskDeliveryRefusal::fromJson()` and attach that
evidence to `TransportException`; a decoded-only refusal remains uncertain.

Before replaying or completing a workflow task, the managed worker requires a
successful lease-renewal response whose task ID, attempt, and lease owner match
the current claim. A typed `renewed=false`, `retryable=true` response is retried
with the same fencing values and interruptible capped backoff. Workflow code is
not invoked until renewal succeeds. A closed run is discarded under its typed
terminal contract, while lease loss, non-retryable refusal, and malformed or
mismatched renewal responses remain visible failures and cannot lead to task
completion.

## Custom transports and authentication

Inject `Transport` to adapt the SDK to another PSR-18 stack or a test harness.
`Psr18Transport` is the default and accepts any PSR-18 client plus PSR-17
request and stream factories. Inject `Authentication` to add signed gateway
headers or API keys. `TokenAuthentication` is the bearer-token default and can
select distinct credentials for each protocol plane.
