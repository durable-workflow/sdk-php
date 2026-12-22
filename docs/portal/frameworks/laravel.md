---
layout: layout.njk
title: Laravel adoption
description: Run Laravel applications in service mode with the PHP SDK's Laravel bridge and a self-hosted Server, and move Workflow v1 or embedded applications to it.
lead: Keep the Laravel application experience. A self-hosted Server owns durable state, and the Laravel bridge keeps the container, configuration, Artisan, logging, events, and testing.
previous:
  label: Testing
  url: /build/testing/
next:
  label: Symfony
  url: /frameworks/symfony/
---
## Service mode with a self-hosted Server

`durable-workflow/sdk` connects a Laravel application to a namespace on a
self-hosted Server. The Server owns durable history, timers, retries, and task
delivery. The Laravel bridge keeps container resolution, configuration,
Artisan, logging, events, and testing, and `php artisan durable-workflow:work`
runs your workflow and activity classes in your own processes. Start with
[a first workflow in a new Laravel app](#run-a-first-workflow-in-a-new-laravel-app).

<div class="note"><strong>Coming from embedded Laravel</strong><p>The embedded library, <code>durable-workflow/workflow</code> (Workflow v1 and the embedded 2.x line), runs the engine inside the application database and Laravel queues. It is frozen: it gets security fixes but no new features. Move it to service mode with <a href="#move-an-embedded-application-to-service-mode">the transition paths below</a>, the documentation site's <a href="https://durable-workflow.com/docs/laravel-adoption/">Move a Laravel app to service mode</a> guide, and the Server-side <a href="https://durable-workflow.com/docs/polyglot/embedded-to-server/">Embedded to Server migration</a> runbook.</p></div>

The service-mode bridge supports Laravel 12.77.0 and 13.46.0, and later
releases of each major (`^12.77.0|^13.46.0`). The Laravel bridge requires PHP
8.2 or newer, with PHP 8.3 or newer for Laravel 13. These Laravel floors include
the November security fixes:

- [Task output injection](https://github.com/advisories/GHSA-63hm-g96r-2m2q)
- [Signed URL query limits](https://github.com/laravel/framework/security/advisories/GHSA-v5ch-g375-82r6)
- [Signed URL route parameters](https://github.com/laravel/framework/security/advisories/GHSA-6rv8-qj5v-p8ch)

The bare HTTP SDK continues to support PHP 8.1.

SDK 3.10 removes Laravel 10 and 11 from service-mode framework support. Those
majors are past their upstream end of life and have published advisories with
no fixed release. Existing SDK 3.9.x applications keep their existing support
contract while they upgrade PHP and Laravel. Upgrade the platform before
adopting SDK 3.10. The SDK does not change an application's Laravel resolution
through a global Composer conflict.

Auto-discovery checks the installed framework version and running PHP before
registering bridge configuration, clients or workers. Unsupported, pre-floor
and unknown versions refuse with an upgrade diagnostic instead of activating
the bridge on an unqualified platform.

The supported cells are Laravel 12 on PHP 8.2, 8.3 and 8.4, and Laravel 13 on
PHP 8.3 and 8.4.

### Application call sites stay class-shaped

The bridge does not turn application services into protocol bootstrap code.
The minimal start remains a class plus ordinary input:

```php
$workflows->start(GreetingWorkflow::class, ['Ada']);
```

The service form injects `LaravelWorkflowClientInterface` as `$workflows`. It
derives `laravel.greeting` from the workflow service's attribute and the queue
from `config/durable-workflow.php`; application code supplies those strings only
when it intentionally overrides the Laravel defaults.

## Run a first workflow in a new Laravel app

You need PHP 8.2 or newer with the `pcntl` extension and Laravel's own extensions, and Composer. On Windows, use WSL 2.

Create a Laravel app and install the SDK:

```bash
composer create-project laravel/laravel durable-greeting
cd durable-greeting
{{ release.composerCommand }}
```

Install `dw`, the Durable Workflow command line tool, and start a development Server with it. Leave it running:

```bash
export PATH="$HOME/.local/bin:$PATH"
curl -fsSL https://durable-workflow.com/install.sh | sh
dw server:start-dev
```

Save the workflow as `app/Workflows/GreetingWorkflow.php`. It decides what happens, step by step:

```php
<?php

namespace App\Workflows;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\WorkflowContext;

final class GreetingWorkflow
{
    #[Workflow('laravel.greeting')]
    public function run(WorkflowContext $context, string $name): string
    {
        return $context->activity('laravel.greet', [$name], [
            'start_to_close_timeout' => 10, // seconds for one attempt
            'retry_policy' => ['max_attempts' => 3],
        ]);
    }
}
```

Save the activity as `app/Activities/GreetingActivity.php`. An activity does the real work, such as sending a mail or calling another service:

```php
<?php

namespace App\Activities;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Worker\ActivityContext;

final class GreetingActivity
{
    #[Activity('laravel.greet')]
    public function greet(ActivityContext $context, string $name): string
    {
        return "Hello, {$name}!";
    }
}
```

Give every activity both options: `start_to_close_timeout` says how long one attempt may take, and `retry_policy` how often it's tried. Without them, an activity whose worker is killed fails after 5 minutes and isn't tried again.

Add this command to the end of `routes/console.php`. It starts the workflow and waits for the result:

```php
Artisan::command('app:greet {name}', function (): void {
    $workflows = app(\DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface::class);
    $handle = $workflows->start(\App\Workflows\GreetingWorkflow::class, [$this->argument('name')]);
    $this->line($handle->result(15));
});
```

Start the worker in a second terminal, in the app's directory. It finds the classes in `app/Workflows` and `app/Activities` by itself:

```bash
php artisan durable-workflow:work
```

It prints `Registered and polling` when it's ready, and after that only problems, not every task. Start the workflow in a third terminal:

```bash
php artisan app:greet Ada
```

It prints `Hello, Ada!`. An app with `APP_ENV=local` connects to this development Server without a token.

- **Restart the worker after you change a workflow or an activity.** It keeps the old code until then.
- **You need this worker next to `queue:work`.** Workflows and activities don't use Laravel's queues, and `queue:work` doesn't run them.
- **To see your runs in a browser,** start the Server [with Docker](/getting-started/first-workflow/#2-start-the-server) instead of `dw server:start-dev`. Waterline is then at `http://localhost:8080/waterline/`, with the token `dev-token`.

### When you need a second worker process

A worker process does one task at a time. While it runs a long activity, no other workflow, signal or update on its task queue goes on. Start a second one as soon as an activity takes longer than others may wait: run `php artisan durable-workflow:work` in another terminal too. In production, let Supervisor run several, for example with `numprocs=4`. See [Supervise the process](/build/workers/#supervise-the-process).

## Move an embedded application to service mode

An application on `durable-workflow/workflow`, either Workflow v1 or the
embedded 2.x line, moves to service mode in place. It installs
`durable-workflow/sdk` beside the embedded package, so both runtimes can serve
their own runs during the transition. The two packages are not interchangeable
storage adapters: they have different authoritative histories, worker
lifecycles, queue boundaries, backups, and rollback procedures.

On embedded 2.x, first update to Workflow 2.51.1 or later, the first release
that publishes the same Laravel and PHP support contract as the service-mode
bridge. On Workflow v1, first bring the application to a Laravel and PHP version
the bridge supports. The current 1.1 releases run on Laravel 12 and 13.

| Starting point | State owner after the change | Open-run choices | History rule |
| --- | --- | --- | --- |
| Laravel Workflow v1 | Server namespace | Drain v1, or keep v1 running while new starts go to service mode | v1 history stays with v1. The Server cannot import it |
| Embedded 2.x | Server namespace | Drain embedded runs, operate both runtimes with explicit ingress routing, or import eligible runs into the Server | History stays with the embedded runtime unless the Server import accepts the run |

Existing start calls change from the embedded `WorkflowStub` to the injected
client:

| Starting point | Container-resolved application call |
| --- | --- |
| Workflow v1 or embedded 2.x | `WorkflowStub::make(GreetingWorkflow::class)->start('Ada')` |
| Service mode | `$workflows->start(GreetingWorkflow::class, ['Ada'])` |

The public [Laravel adoption contract](/laravel-adoption-contract.json) is the
machine-readable authority for these transitions, the supported Laravel/PHP
cells, continuity surfaces, and qualification targets. It names service mode as
the destination and the embedded library as a migration source. Its
`schema_version` is 2, described by its
[JSON Schema](/laravel-adoption-contract.schema.json). Stable v1 keeps
its own published support policy, and the service-mode floors do not move or
reinterpret v1 history.

## Plan continuity before changing packages

Record this cutover sheet for every workflow family:

| Surface | Decision to record |
| --- | --- |
| Workflow type | Map the old class/type to one explicit v2 type. Keep that type stable after service workers register it. |
| Workflow ID | Route each ID to exactly one authoritative runtime. Keep a separate business correlation ID when an old run and replacement run must coexist. |
| Task queue | Change the starter and worker together. A matching queue name in two runtimes does not connect those runtimes. |
| Payload | Translate old serialized inputs to the v2 contract and validate the Avro-compatible shape before the first new start. |
| Memo and search metadata | Recreate required fields on new service-mode starts; application database columns do not become namespace search attributes. |
| Signals and updates | Pause ingress, let accepted messages settle, switch the ID-to-runtime route, then resume. Do not broadcast a message to both owners. |
| Rollback | Roll back new starts per runtime. Never point an older runtime at history created by a newer or different owner. |

Take a database backup and capture the list of open workflow IDs before every
transition. Keep the old worker deployment available until its open-run policy
has completed.

## Path A: Workflow v1 to service mode

This path changes state ownership directly. The SDK can be installed while v1
remains present and draining.

1. Install the service-mode channel and publish configuration:

   ```bash
   {{ release.composerCommand }}
   php artisan vendor:publish --tag=durable-workflow-config
   ```

2. Put attributed service-mode classes in `app/Workflows` and
   `app/Activities`, then qualify them with the Laravel fake shown below.

3. Provision a Server namespace. Set its runtime URI, namespace, task queue and
   token, then cache configuration and the discovered handlers. The token doesn't
   go into the cache:

   ```bash
   export DURABLE_WORKFLOW_SERVER_URL='https://runtime.example'
   export DURABLE_WORKFLOW_NAMESPACE='orders'
   export DURABLE_WORKFLOW_TASK_QUEUE='orders-service'
   export DURABLE_WORKFLOW_AUTH_TOKEN='the-token-of-your-server'

   php artisan optimize
   ```

4. Confirm the worker's PHP has `ext-pcntl`. The Artisan worker refuses to
   start without it, so `SIGINT` and `SIGTERM` always drain the worker cleanly.
   Composer only suggests the extension, and the official `php:*-cli` and
   `composer` images do not include it. Run this with the same PHP binary or
   image that runs the worker:

   ```bash
   php -r 'exit(function_exists("pcntl_async_signals") && function_exists("pcntl_signal") ? 0 : 1);' \
     && echo 'pcntl ready'
   ```

   In a `php:*-cli` based image, add it with `docker-php-ext-install pcntl`. If
   the extension is loaded but the check fails, remove the `pcntl_*` functions
   from `disable_functions` for the worker's PHP configuration.

5. Start the worker:

   ```bash
   php artisan durable-workflow:work
   ```

   Start one workflow as a test, in a second terminal with the same settings:

   ```bash
   php artisan app:start-greeting greeting-canary Ada
   ```

   For production, use [separate tokens](#separate-tokens-in-production).

6. Drain v1 or maintain an explicit ID-to-runtime routing table. Switch starts,
   signals, queries, and updates together; then inspect the service-mode result.

Existing v1 history remains in the Laravel database. Reusing a type name or
workflow ID in the service namespace does not copy that history. For rollback,
stop new service starts, keep service workers available for runs they already
own, and route only new IDs back to v1. A service run cannot resume from a v1
history row.

## Path B: Embedded 2.x to service mode

The worker code can become Laravel service classes, but the history does not
move with the class name.

1. Inventory open embedded v2 runs and export important histories for audit or
   rollback evidence:

   ```bash
   php artisan workflow:v2:history-export <workflow-id> \
     --pretty --output=storage/app/workflow-history/<workflow-id>.json
   ```

2. Install and configure the SDK bridge using Path A. Preserve public workflow
   type names where their payload contracts remain compatible, and choose a
   service task queue that the starter and Artisan worker share.

3. Drain open embedded runs, or keep embedded and service runtimes active with
   an explicit owner for every workflow ID. Pause message ingress while that
   owner changes.

4. Start new service runs with translated payloads plus the required memo and
   search attributes. Inspect their result through the injected client.

To move an open run instead, import it into the Server. The history export
alone changes nothing on the Server, and neither does `composer remove` or
`composer require`. The Server-side
[Embedded to Server migration](https://durable-workflow.com/docs/polyglot/embedded-to-server/#phase-e-import-eligible-embedded-v2-runs)
runbook covers which embedded 2.x runs are eligible, the dry run, and the
import. After a committed import, the Server owns that run.

Rollback is also per runtime: stop new service starts and send new IDs back to
the embedded runtime, while service workers finish or explicitly terminate the
runs that the service namespace already owns.

<span id="service-mode"></span>

## Run the service-mode app locally

Start the local runtime with `dw server:start-dev`. A Laravel app in the
`local` environment can use the default loopback URL and `default` namespace
without setting a Durable Workflow credential. The bridge uses the local
runtime's `dev-token` only for `localhost`, `127.0.0.1`, or `::1`, and logs
once when it selects that credential. An explicitly configured credential
takes precedence.

If the `dev` script in `composer.json` runs `@php artisan dev`, register the
worker in `routes/console.php` and run `composer run dev`.

```php
\Illuminate\Foundation\DevCommands::artisan('durable-workflow:work', 'durable-workflow');
```

On apps whose `dev` script launches `concurrently`, add
`php artisan durable-workflow:work` to the commands passed to `concurrently`.
Restart the worker after changing workflow or activity code so it loads the
new handlers.

Set `DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS` to an integer from 0 through 60
to change the default five-second poll, or pass `--poll-timeout` for one
invocation. Set `DURABLE_WORKFLOW_WORKER_ID` for a stable worker identity, or
override it with `--worker-id`. `--max-tasks`, `--max-time` and `--memory` let
the worker [stop by itself](/build/workers/#let-a-worker-stop-by-itself), like
the options of `queue:work`. The `durable-workflow:worker` alias is
deprecated and remains available in this major version.

For a separate runtime, set `DURABLE_WORKFLOW_SERVER_URL` and use
`DURABLE_WORKFLOW_CLIENT_TOKEN` for the application and
`DURABLE_WORKFLOW_WORKER_TOKEN` for the worker, or set a shared
`DURABLE_WORKFLOW_AUTH_TOKEN` for a self-hosted runtime that uses one credential.

### Environment variables

The Laravel integration reads the same environment names as every other
first-party Durable Workflow SDK. Each setting reads its canonical name first,
then its aliases in order. An empty value counts as unset. A value written
directly in `config/durable-workflow.php` wins over the environment.

| Setting | Canonical name | Accepted aliases, in order | Laravel default |
| --- | --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Client token | `DURABLE_WORKFLOW_CLIENT_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE` | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE` | none | `default` |

The shared `DURABLE_WORKFLOW_AUTH_TOKEN` serves both roles, and a role-specific
token overrides it for that role. Credentials are read from the process
environment when each role's client is built, never from cached configuration.
The aliases stay supported. A configuration published by an earlier release
keeps reading the names it was published with; republish it, or copy the
`runtime_url` and `namespace` entries from the package configuration, to read
the canonical names.

## Build the service-mode form as Laravel services

Without a configured queue, the Laravel service integration uses the shared
`default` queue. Keep `php-workers` when upgrading workers that use the old
default by setting `DURABLE_WORKFLOW_TASK_QUEUE=php-workers` or retaining that
queue in published configuration. The worker's startup line shows the queue
and the workflow and activity types it registered.

The configuration published by `vendor:publish --tag=durable-workflow-config`
discovers attributed classes in `app/Workflows` and `app/Activities`. Put one
PSR-4 class in each matching file. Deploy with `php artisan optimize` or
`php artisan durable-workflow:cache` to build the handler list before a
production worker starts. Rebuild that cache whenever handlers move or change.
`php artisan optimize:clear` and `php artisan durable-workflow:clear` remove it.

In production, a start by protocol type or by an explicitly listed PHP class
can run before the cache is built. Starting by a class found through discovery
still requires the cache. During local development, run
`php artisan durable-workflow:clear` and restart any long-running PHP processes
if an existing cache hides a newly added handler.

Laravel's container creates both kinds of classes, so constructor injection works
as usual. This example goes on with the app from
[the first workflow](#run-a-first-workflow-in-a-new-laravel-app). Its workflow waits for an
approval, for up to five minutes. Save it as
`app/Workflows/ApprovedGreetingWorkflow.php`:

```php
<?php

namespace App\Workflows;

use DurableWorkflow\Attribute\Signal;
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\WorkflowContext;

final class ApprovedGreetingWorkflow
{
    #[Workflow('laravel.approved-greeting')]
    public function run(WorkflowContext $context, string $name): string
    {
        $approved = $context->waitCondition(
            static fn (): bool => $context->signals('approve-greeting') !== [],
            key: 'greeting-approved',
            timeout: '5 minutes',
        );
        if (! $approved) {
            return 'Nobody approved the greeting in time.';
        }

        return $context->activity('laravel.greet-formally', [$name], [
            'start_to_close_timeout' => 10,
            'retry_policy' => ['max_attempts' => 3],
        ]);
    }

    #[Signal('approve-greeting')]
    public function approveGreeting(): void
    {
        // This only declares the signal. run() reads the signals that arrived.
    }
}
```

Save the activity as `app/Activities/FormalGreetingActivity.php`. Laravel injects its
configuration:

```php
<?php

namespace App\Activities;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Worker\ActivityContext;
use Illuminate\Contracts\Config\Repository;

final class FormalGreetingActivity
{
    public function __construct(private Repository $config) {}

    #[Activity('laravel.greet-formally')]
    public function greet(ActivityContext $context, string $name): string
    {
        return "Dear {$name}, welcome to {$this->config->get('app.name')}.";
    }
}
```

Add two commands to the end of `routes/console.php`. The first one starts the workflow and
doesn't wait for it. The second one sends the signal and prints the result:

```php
Artisan::command('app:request-greeting {id} {name}', function (): void {
    app(\DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface::class)->start(
        \App\Workflows\ApprovedGreetingWorkflow::class,
        [$this->argument('name')],
        workflowId: $this->argument('id'),
    );
    $this->line('Waiting for approval.');
});

Artisan::command('app:approve-greeting {id}', function (): void {
    $handle = app(\DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface::class)
        ->handle(\App\Workflows\ApprovedGreetingWorkflow::class, $this->argument('id'));
    $handle->signal('approve-greeting');
    $this->line($handle->result(15));
});
```

Restart the worker, then run both commands:

```bash
php artisan app:request-greeting greeting-1 Ada
php artisan app:approve-greeting greeting-1
```

The second command prints `Dear Ada, welcome to Laravel.` Each workflow ID works once, so
use `greeting-2` for the next try.

### Choose an explicit list of classes

Existing applications with no `discover` setting keep serving their explicit
`handlers` list. Use the list alongside discovery for additional classes, or
set `discover` to an empty array for exact-list registration.

```php
'discover' => [],
'handlers' => [
    App\Workflows\GreetingWorkflow::class,
    App\Activities\GreetingActivity::class,
],
```

Use `warn_unregistered_handlers_in` to check extra application directories.
The worker prints each attributed class found there that is absent from both
the explicit list and the discovery directories. If two registered classes
serve the same workflow or activity type, startup names both classes.

The worker needs at least one discovered or explicitly listed handler. It
resolves every registered class through the Laravel container before polling.
Each workflow replay,
query and update resolves a fresh workflow instance. Use transient workflow
bindings, such as `bind()`, rather than `singleton()` or `instance()`.
Injected collaborators may retain their configured shared lifetime. Workflow
constructors must be free of external side effects. Dependencies read by a
workflow must be deterministic and stable across replay; put database, network,
clock, and other side-effecting dependencies in activities.

The separately supervised Artisan worker keeps a bounded process-local history
cache. Configure `worker.sticky_cache.capacity` and `worker.sticky_cache.ttl_seconds`
in `config/durable-workflow.php` using integers. Defaults are 100 histories and
300 seconds; capacity must be positive and TTL must be between 1 and 3600 seconds.
These values survive `php artisan config:cache`. Expiry, eviction and worker
replacement fetch authoritative history and replay it; a cache hit also replays
the workflow. This cache does not retain live workflow execution or results.

`worker.cooperative_cancellation` lets a cancelled workflow run its cleanup. The
published configuration reads `DURABLE_WORKFLOW_COOPERATIVE_CANCELLATION`; the
default is `false`. Run at least two worker processes with it. Each activity then
runs in a child process with its own database and Redis connections. Read
[Let a cancelled workflow clean up](/build/workers/#let-a-cancelled-workflow-clean-up)
before you turn it on.

`worker.shutdown_timeout_seconds` works together with it: the number of seconds that a
stopping worker waits for its running activity. The published configuration reads
`DURABLE_WORKFLOW_SHUTDOWN_TIMEOUT`. Leave it unset to wait until the activity ends. Read
[Graceful shutdown](/operate/graceful-shutdown/).

`worker.activity_continuation` selects
[activity continuations](/build/workers/#activity-continuations). The published
configuration reads `DURABLE_WORKFLOW_ACTIVITY_CONTINUATION`. Leave it unset to
use version 2 when the Server negotiates it, or set it to `false` to keep the
ordinary activity completion.

`worker.session_capabilities` lists what the worker offers
[worker sessions](/build/workers/#run-a-series-of-activities-on-one-worker),
such as `['gpu:nvidia-l4']`, and `worker.max_concurrent_worker_sessions` caps
how many it holds at once. The defaults, `[]` and `null`, offer no session
capabilities and send Native's default of 10.

Container resolution is unchanged for a concurrent journey. A workflow service can fan out without giving up constructor injection or straight-line Fiber code:

```php
#[Workflow('laravel.customer-summary')]
public function summary(WorkflowContext $context, string $customerId): array
{
    [$customer, $recommendations] = $context->all([
        static fn () => $context->activity('laravel.customer', [$customerId]),
        static fn () => $context->childWorkflow('laravel.recommendations', [$customerId]),
    ]);

    return compact('customer', 'recommendations');
}
```

The same is true for compensated journeys. Inject application configuration
into the attributed workflow and activity services, then create the saga from
the workflow context. Compensation handlers remain ordinary attributed
activities and may be routed to another language worker by activity type:

```php
use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\Saga;
use DurableWorkflow\Worker\WorkflowContext;

final class CompensatedTripWorkflow
{
    public function __construct(private TripPolicy $policy) {}

    #[Workflow('laravel.compensated-trip')]
    public function run(WorkflowContext $context, string $tripId): array
    {
        return $context->saga()->run(function (Saga $saga) use ($context, $tripId): array {
            $flight = $context->activity($this->policy->reserveFlightType, [$tripId]);
            $saga->addCompensation('python.cancel-flight', [$flight]);

            $hotel = $context->activity($this->policy->reserveHotelType, [$tripId]);
            $saga->addCompensation('python.cancel-hotel', [$hotel]);

            $context->activity($this->policy->chargeType, [$tripId]);

            return compact('flight', 'hotel');
        });
    }
}
```

The Artisan worker reports a terminal compensation failure through the normal
`worker.handler_failed` PSR log and `WorkerDiagnosticEvent`. Its
`saga_failure` context names the failed forward step, failed compensation,
registration order, messages, and exception types.

Laravel's fake keeps the class-shaped start and assertion for this journey:

```php
$fake = DurableWorkflow::fake()->setWorkflowResult('trip-test', [
    'status' => 'compensated',
]);

$result = DurableWorkflow::start(
    CompensatedTripWorkflow::class,
    ['trip-1'],
    workflowId: 'trip-test',
)->result();

$fake->assertWorkflowStarted(
    CompensatedTripWorkflow::class,
    ['trip-1'],
    workflowId: 'trip-test',
);
```

Use [`DurableWorkflow\Testing\WorkerTestHarness`](/build/testing/) with the container-built worker when a test needs to
drive committed forward-failure and compensation history. Use the client fake
for application-level starts, handles, and result assertions.

Laravel still resolves the workflow, activity, and child-handler services from the application container. The Artisan worker emits the usual PSR log records and `WorkerDiagnosticEvent` events while group/path metadata remains visible in Server diagnostics.

### Upgrade a Laravel workflow without losing open runs

Container resolution does not change the version-marker contract. Keep constructor injection as-is and put the decision inside the straight-line workflow method:

```php
$format = $context->getVersion('laravel-greeting-format', -1, 1);

return $format === -1
    ? $context->activity('laravel.greet-legacy', [$name])
    : $context->activity('laravel.greet', [$name]);
```

Deploy that bridge before changing the branch. A replacement worker may raise the maximum for new runs, while open runs reuse their recorded value during cold replay. Use `$context->patched('require-greeting-approval')` for a boolean rollout and later `$context->deprecatePatch('require-greeting-approval')` when the conditional branch is removed. Laravel logging and `WorkerDiagnosticEvent` report a typed nondeterminism failure with the change ID if a deployment drops a recorded value from its supported range.

## Inject the Laravel client and inspect the result

`LaravelWorkflowClientInterface` derives the protocol workflow type from the
configured service class's `#[Workflow]` method and uses the configured task
queue. Controllers, commands, listeners, and queued jobs stay class-shaped:

```php
<?php
// app/Actions/StartGreeting.php

namespace App\Actions;

use App\Workflows\GreetingWorkflow;
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowClientInterface;

final class StartGreeting
{
    public function __construct(private LaravelWorkflowClientInterface $workflows) {}

    public function __invoke(string $workflowId, string $name): string
    {
        return $this->workflows->start(
            GreetingWorkflow::class,
            [$name],
            workflowId: $workflowId,
        )->result();
    }
}
```

Omit `workflowId` to generate a new ID, then read it from the returned handle,
for example to put it in a signed link:

```php
$handle = $this->workflows->start(GreetingWorkflow::class, [$name]);

return ['workflow_id' => $handle->workflowId, 'run_id' => $handle->selectedRunId];
```

`workflowId` and `selectedRunId` are read-only properties of the SDK's handles
and of the Laravel fake's handle. `WorkflowHandleInterface` documents them with
`@property-read`, which IDEs read. PHPStan does not read that tag on an
interface, so where static analysis needs it, narrow the handle to the SDK
handle types:

```php
/** @var \DurableWorkflow\WorkflowHandle|\DurableWorkflow\Testing\TestWorkflowHandle $handle */
$handle = $this->workflows->start(GreetingWorkflow::class, [$name]);
```

Pass `DurableWorkflow\Bridge\Laravel\WorkflowStartOptions` when an
application needs a queue override, timeouts, duplicate policy, memo, search
attributes, priority, fairness, or build ID. The SDK leaves run and execution
timeouts unset by default, so the runtime applies any namespace limits.
Set `runTimeoutSeconds: 600` and `executionTimeoutSeconds: 3600` to preserve the
previous implicit deadlines. Set `timeoutCleanupSeconds` with one of them to
reserve cleanup time at the deadline, as described in
[Reserve cleanup time before a timeout](/build/failures-retries/#reserve-cleanup-time-before-a-timeout). `handle(GreetingWorkflow::class,
$workflowId)` returns the existing workflow handle after validating the same
configured attributed class. The Laravel client interfaces and the
framework-neutral `WorkflowClientInterface` defer application credentials
until the first client operation, so Laravel can discover services during
worker-only Artisan bootstrap. Direct `Client` injection validates the
application credential as soon as Laravel resolves it.

Expose that injected action through a command in `routes/console.php`:

```php
Artisan::command('app:start-greeting {id} {name}', function (): void {
    $this->line(app(\App\Actions\StartGreeting::class)(
        $this->argument('id'),
        $this->argument('name'),
    ));
});
```

### Start and signal a workflow served by another language

Pass the workflow type registered by the other worker to Laravel's
`start()`. Laravel uses its configured queue and generates a workflow ID
when you omit it. The Rust worker in this example polls that queue and
registers `billing.close_invoice`. The Laravel application can start this
workflow with an empty `durable-workflow.handlers` list.

```php
use DurableWorkflow\Bridge\Laravel\LaravelWorkflowOperationsInterface;
use Illuminate\Http\JsonResponse;

final class InvoiceCloseController
{
    public function __construct(private LaravelWorkflowOperationsInterface $workflows) {}

    public function start(string $invoiceId): JsonResponse
    {
        $handle = $this->workflows->start('billing.close_invoice', [$invoiceId]);

        return response()->json(['workflow_id' => $handle->workflowId], 202);
    }

    public function approve(string $workflowId): JsonResponse
    {
        $this->workflows->signal($workflowId, 'approved');

        return response()->json(['workflow_id' => $workflowId], 202);
    }
}
```

The injected client and the `DurableWorkflow` facade also provide
`query($workflowId, $name, $arguments)`, `update($workflowId, $name, $arguments)`,
and two ways to cancel a run:

- `requestCancellation($workflowId, $reason, $cleanupTimeoutSeconds)` lets the
  workflow [clean up first](/build/workers/#let-a-cancelled-workflow-clean-up), if
  its workers have cooperative cancellation turned on.
- `cancel($workflowId, $reason)` closes the run at once, without its cleanup.

In a test with the fake, `assertCancellationRequested($workflowId, withCleanup: true)`
checks that your code used the first one.

Use `workflow($workflowId)` to get a handle
for result or history operations. Pass the optional run ID to obtain a handle
whose explicit selected-run methods address that run.

### Send a signed approval link

Mint a link for one workflow run with the `DurableWorkflow` facade or the
injected Laravel workflow operations interface. Use the run ID from the start
receipt or a selected-run handle.

```php
use DurableWorkflow\Bridge\Laravel\Facades\DurableWorkflow;

$approvalUrl = DurableWorkflow::signalUrl(
    workflowId: $workflowId,
    runId: $runId,
    signal: 'approved',
    arguments: [$invoiceId],
    expires: new \DateInterval('PT24H'),
);
```

Opening the link shows a confirmation page. A `GET` or `HEAD` request leaves
the workflow untouched. Submitting the form sends the signal to the signed
run. Repeating the `POST` uses the same command request ID. The Server records
one signal for that key and intent. `signalUrlsSupported()` checks for that
Server capability. The endpoint returns HTTP 501 when it is unavailable.

Laravel signs the run, arguments, expiry, and request ID with `APP_KEY`.
Anyone holding the link can send the signal before expiry and read its
arguments. Keep the arguments free of secrets and at or below 2 KiB of JSON.
Set `durable-workflow.signal_urls.enabled` to `false` to disable the route, then
rebuild the Laravel route cache if you use it. Publish the confirmation view
with `php artisan vendor:publish --tag=durable-workflow-views`.

Worker diagnostics use Laravel's PSR logger and dispatch
`WorkerDiagnosticEvent` through Laravel events. Configuration contains no
credentials; the provider resolves the self-hosted shared token or scoped
client token on the first operation through either application interface, and
resolves the worker token only when it constructs the worker factory.
After registration, Artisan prints a registered-and-polling line naming the
runtime host, namespace, task queue, registered workflow and activity types, and
credential role. Compare that line with the starter's explicit workflow type and
task queue before treating a pending run as a runtime problem.

## Test through the Laravel fake

```php
use DurableWorkflow\Bridge\Laravel\Facades\DurableWorkflow;

$workflows = DurableWorkflow::fake()
    ->setWorkflowResult('greeting-1001', 'hello from Laravel, Ada');

$result = app(StartGreeting::class)('greeting-1001', 'Ada');

$this->assertSame('hello from Laravel, Ada', $result);
$workflows->assertWorkflowStarted(
    GreetingWorkflow::class,
    ['Ada'],
    workflowId: 'greeting-1001',
);
$workflows->assertResultRequested('greeting-1001');
```

The fake replaces both the class-shaped Laravel interface and its low-level
transport, then records and asserts the same service-class call made by the
application. It works with PHPUnit, Pest, or a plain Laravel test and needs
neither a running Server nor source inspection.

Use the same fake assertions for a concurrent application start; concurrency is an implementation detail of the registered handler, so the class-shaped start contract does not change. For handler-level coverage, build the registered Laravel worker in the test container and inspect `WorkerTestHarness::runWorkflow()`: every declared leaf must appear in the same command sequence with one group/path identity. Replay mixed-order or partial history through the same method to assert declaration-order results without starting a Server.

## HTTP hosting and durable workers

Use the [FPM and optional Octane example](https://github.com/durable-workflow/sdk-php/tree/main/examples/laravel-http)
for a complete Laravel HTTP application with a normal Composer lock, explicit
resource limits, request-context controls and a separately supervised Artisan
worker. The recipe records its runtime/tool images and qualification outcomes.

HTTP workers submit and inspect workflows. Run `durable-workflow:work` in its
own process with `ext-pcntl` loaded; Server owns durable state, timers
and task leases. The HTTP processes do not need `ext-pcntl`. The CLI worker's
history cache retains history and still replays workflow instructions.

### Separate tokens in production

Give the web application only `DURABLE_WORKFLOW_CLIENT_TOKEN` and the worker process only
`DURABLE_WORKFLOW_WORKER_TOKEN`, each in the environment of its own process, for example in the
unit file or the container's secrets. Each token can then do only what its process needs. Read
[Authentication](/operate/authentication/#separate-client-and-worker-credentials).

## Qualification boundary

Clean compatibility jobs install this SDK in every supported Laravel/PHP cell
and run the same container, credential, config-cache, diagnostics,
workflow/activity, and fake smoke. Separate clean applications begin with the
maintained stable v1 and embedded v2 Workflow package channels, retain an open
embedded-owned run, add the SDK, and prove a new service-mode start with the same
injected application dependency. Service-mode release qualification
uses published SDK artifacts against the current standalone Server in a Laravel application.

## Application HTTP request deadline

The service-mode application client uses the SDK's 60-second total HTTP request
deadline. Set `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS=5` or
`request_timeout_seconds` in `config/durable-workflow.php` to choose a positive
number of seconds. Existing published config files can add that key explicitly.
Worker registration, heartbeats, task completion/failure and deregistration use
a separate 60-second deadline. Set it with `DURABLE_WORKFLOW_WORKER_REQUEST_TIMEOUT_SECONDS`
or `worker_request_timeout_seconds`. Worker polling and payload-transfer clocks
remain separate. See [client setup](/getting-started/client-setup/#bound-ordinary-http-requests)
for timeout errors, custom transport policy and ambiguous mutation outcomes.
