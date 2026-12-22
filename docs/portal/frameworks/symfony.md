---
layout: layout.njk
title: Symfony
description: Use the first-party Durable Workflow Symfony Bundle, attributed autowired handlers, Console worker, and testing helper with self-hosted Server.
lead: "The SDK's Bundle keeps the Symfony experience native: environment-backed configuration, attribute autoconfiguration, autowired clients and handlers, one Console worker, PSR logging, and framework test support."
previous:
  label: Laravel
  url: /frameworks/laravel/
next:
  label: Deployment
  url: /operate/deployment/
---
## 1. Install and enable the Bundle

```bash
{{ release.composerCommand }}
```

Register the Bundle in `config/bundles.php`:

```php
return [
    // ...
    DurableWorkflow\Bridge\Symfony\DurableWorkflowBundle::class => ['all' => true],
];
```

The package supports the Symfony versions declared by this SDK release. No third-party Bundle or raw callback command is required.

## 2. Configure the runtime and roles

Symfony uses the shared `default` queue when `durable_workflow.task_queue` is
omitted. Set it to `php-workers` to keep the previous default for existing
deployments. The Console command shows the chosen queue and handler types as
it starts.

```yaml
# config/packages/durable_workflow.yaml
durable_workflow:
  endpoint: '%env(DURABLE_WORKFLOW_SERVER_URL)%'
  namespace: '%env(DURABLE_WORKFLOW_NAMESPACE)%'
  task_queue: '%env(DURABLE_WORKFLOW_TASK_QUEUE)%'
  credentials:
    control_token: '%env(default::DURABLE_WORKFLOW_CLIENT_TOKEN)%'
    worker_token: '%env(default::DURABLE_WORKFLOW_WORKER_TOKEN)%'
```

Use a bare self-hosted Server origin. For a Server with one token, set only `credentials.token: '%env(DURABLE_WORKFLOW_AUTH_TOKEN)%'` instead of the two. These are the canonical names every first-party SDK reads; the Bundle uses whatever values this configuration passes it.

Set optional `durable_workflow.request_timeout_seconds: 5.0` for the application
control client. Omitting it uses the SDK's 60-second total HTTP request deadline.
Set optional `durable_workflow.worker_request_timeout_seconds` for the Console
worker's registration, heartbeat, task completion/failure and deregistration
requests; omitting it uses a separate 60-second deadline. Worker polling and
payload-transfer clocks remain separate. See [client
setup](/getting-started/client-setup/#bound-ordinary-http-requests) for timeout
errors, injected-client policy and ambiguous mutation outcomes.

The Console worker's process-local history cache defaults to 100 histories and
300 seconds. Optional `worker.sticky_cache.capacity` and
`worker.sticky_cache.ttl_seconds` settings require positive integers; TTL cannot
exceed 3600 seconds. Cache hits still replay the workflow. Expiry, eviction and
worker replacement fall back to authoritative history and full replay.

`worker.cooperative_cancellation: true` lets a cancelled workflow run its
cleanup. The default is `false`. Run at least two worker processes with it. Each
activity then runs in a child process with its own Doctrine connections. Read
[Let a cancelled workflow clean up](/build/workers/#let-a-cancelled-workflow-clean-up)
before you turn it on.

`worker.shutdown_timeout_seconds` works together with it: the number of seconds that a
stopping worker waits for its running activity. Leave it unset to wait until the activity
ends. Read [Graceful shutdown](/operate/graceful-shutdown/).

`worker.activity_continuation` selects
[activity continuations](/build/workers/#activity-continuations). Leave it unset
to use version 2 when the Server negotiates it, or set it to `false` to keep the
ordinary activity completion.

`worker.session_capabilities` lists what the worker offers
[worker sessions](/build/workers/#run-a-series-of-activities-on-one-worker),
such as `[gpu:nvidia-l4]`, and `worker.max_concurrent_worker_sessions` caps how
many it holds at once. Left out, the worker offers no session capabilities and
sends Native's default of 10.

## 3. Let attributes autoconfigure handlers

Symfony's normal autoconfigured `src/` import recognizes the SDK attributes. This is the primary path; do not also list the same services under `durable_workflow.handlers`.

```php
namespace App\Workflow;

use DurableWorkflow\Attribute\Signal;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\WorkflowContext;

final class FulfillOrderWorkflow
{
    public function __construct(private InventoryGateway $inventory) {}

    #[Workflow('orders.fulfill')]
    public function run(WorkflowContext $context, string $orderId): mixed
    {
        $released = $context->waitCondition(
            static fn (): bool => $context->signals('orders.release') !== [],
            key: 'inventory-release',
            timeout: 300,
        );
        if (!$released) {
            return ['status' => 'timed_out'];
        }

        return $context->activity('orders.reserve', [$orderId], [
            'start_to_close_timeout' => 30, // seconds for one attempt
            'retry_policy' => ['max_attempts' => 3],
        ]);
    }

    #[Signal('orders.release')]
    public function release(): void
    {
        // The Fiber re-evaluates the predicate from committed signal history.
    }
}
```

Add an autowired activity service with `#[Activity('orders.reserve')]`. The Bundle tags both services during container compilation, and the worker resolves their ordinary constructor dependencies. Use the explicit `handlers` list only for classes outside Symfony's autoconfigured imports.

Attributed workflow services are non-shared. Every workflow replay, query and
update constructs a fresh handler while injected collaborators keep their
configured lifetimes. Keep workflow constructors free of external side effects.
When constructing `WorkerFactory` manually, supply a `WorkflowFactory` for a
workflow with custom dependencies instead of passing a prebuilt workflow object.

Autowired workflow services use the same ordered barrier for concurrent work:

```php
[$reservation, $pricing] = $context->parallel([
    static fn () => $context->activity('orders.reserve', [$orderId]),
    static fn () => $context->childWorkflow('orders.price', [$orderId]),
]);

return compact('reservation', 'pricing');
```

Both leaves are scheduled before the Fiber suspends. Symfony's container continues to resolve handler dependencies, while PSR logs and `WorkerDiagnosticEvent` report failures and the durable group/path identity through the normal Bundle integration.

### Upgrade an autowired workflow safely

Version decisions remain ordinary `WorkflowContext` calls inside the autowired service:

```php
$version = $context->getVersion('symfony-inventory-reservation', -1, 1);

return $version === -1
    ? $context->activity('orders.reserve-legacy', [$orderId])
    : $context->activity('orders.reserve', [$orderId]);
```

Deploy the bridge branch first, then raise the maximum in a later worker build. Each run keeps its recorded decision across process replacement and cold replay. `patched()` provides the same `-1` legacy / `1` patched rollout as a boolean, and `deprecatePatch()` keeps that marker in place after removing the conditional. Compatible numeric and patch helpers share the frozen decision for the same change ID. Every call must support that version, and `patched()` returns whether it equals `1`. Keep the change ID stable.

## 4. Inspect, then run the Console worker

```bash
php bin/console debug:container DurableWorkflow\\WorkflowClientInterface
php bin/console debug:container --tag=durable_workflow.handler

php bin/console durable-workflow:worker
```

<div class="outcome"><strong>Framework checkpoint</strong><p>The container lists attributed handler services, and the command reports the configured task queue before it polls. The command requires <code>ext-pcntl</code> so signals always enter the managed shutdown path.</p></div>

## Supervise the built-in command

```ini
[program:durable-workflow-orders]
command=php /srv/app/bin/console durable-workflow:worker
directory=/srv/app
autostart=true
autorestart=true
stopasgroup=true
killasgroup=true
stopsignal=TERM
stopwaitsecs=45
```

**Separate tokens in production.** Give the web application only `DURABLE_WORKFLOW_CLIENT_TOKEN` and the worker process only `DURABLE_WORKFLOW_WORKER_TOKEN`, each in the environment of its own process. Each token can then do only what its process needs. Read [Authentication](/operate/authentication/#separate-client-and-worker-credentials).

With `autorestart=true`, the worker can also [stop by itself](/build/workers/#let-a-worker-stop-by-itself) after a number of tasks (`--max-tasks`), after a time (`--max-time`) or at a memory limit (`--memory`).

Use Messenger for ingress that calls `WorkflowClientInterface`; do not put the worker's polling loop inside a Messenger message. PSR logs and `WorkerDiagnosticEvent` expose lifecycle, retry, handler failure, and shutdown diagnostics.

## Test through the Symfony helper

In a `KernelTestCase`, use `InteractsWithDurableWorkflow::fakeDurableWorkflow()` to replace the autowired interface with `WorkflowClientFake`, arrange results, and assert workflow interactions without a network runtime.

The Symfony fake continues to cover application starts and handles. For the workflow handler itself, resolve the worker through the test container and use `WorkerTestHarness::runWorkflow()` to assert that every parallel leaf is emitted in one command sequence. Replay recorded mixed-order or partial group history to exercise ordered results and restart behavior without starting a Server.

<div class="note"><strong>Role boundary</strong><p>Application code receives the public control client. The worker factory owns a private worker client, so a scoped credential is not accidentally reused across roles.</p></div>
