---
layout: layout.njk
title: Laravel
description: Run Durable Workflow in a Laravel application, from the first workflow to production, and move embedded applications to it.
lead: Write workflows and activities as classes of your Laravel application. One Artisan command runs them, and a Durable Workflow Server remembers how far each one has come.
previous:
  label: Testing
  url: /build/testing/
next:
  label: Symfony
  url: /frameworks/symfony/
---
**Coming from `durable-workflow/workflow`**, the library that runs inside Laravel's queues? It still gets security fixes, but no new features.
[Move your application](#move-an-embedded-application-to-service-mode).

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

Give every activity a `start_to_close_timeout`: it says how long one attempt may take. Without it, the Server notices only after 5 minutes that a worker was killed. `retry_policy` says how often the activity is tried. [Without a limit](/build/failures-retries/#how-often-an-activity-is-tried), it's tried until it succeeds.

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

## Which versions you need

- **Laravel 12.77 or later** with PHP 8.2, 8.3 or 8.4, or **Laravel 13.46 or later** with PHP 8.3 or 8.4. Earlier releases have known security holes. With them, the package
  doesn't start and tells you what to upgrade.
- **`ext-pcntl`** for the worker. The web application doesn't need it.

## Develop and configure

With `APP_ENV=local`, the application finds a Server on `localhost:8080` and uses its `dev-token`. For another Server, set the variables below.

To start the worker together with the other processes of `composer run dev`, add it in `routes/console.php`:

```php
\Illuminate\Foundation\DevCommands::artisan('durable-workflow:work', 'durable-workflow');
```

If the `dev` script in your `composer.json` calls `concurrently`, add `php artisan durable-workflow:work` there instead.

The worker's command accepts `--poll-timeout`, `--worker-id`, and `--max-tasks`, `--max-time` and `--memory`, which let it [stop by itself](/build/workers/#let-a-worker-stop-by-itself).

### Environment variables

A value in `config/durable-workflow.php` wins over the environment. An empty variable counts as not set.

| Setting | Canonical name | Accepted aliases, in order | Laravel default |
| --- | --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Client token | `DURABLE_WORKFLOW_CLIENT_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE` | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE` | none | `default` |

`DURABLE_WORKFLOW_AUTH_TOKEN` is for both, and the token for one role wins over it. Tokens never go into the cached configuration.

## Write workflows as Laravel services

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

### Choose the classes yourself

The worker finds the classes in `app/Workflows` and `app/Activities`. To name them yourself, change `config/durable-workflow.php`:

```php
'discover' => [],
'handlers' => [
    App\Workflows\GreetingWorkflow::class,
    App\Activities\GreetingActivity::class,
],
```

You can also use both. With `warn_unregistered_handlers_in`, the worker looks into more directories and names the classes there that it doesn't serve.

Laravel builds the classes, so their constructors can ask for services. **Bind workflows with `bind()`, not `singleton()`:** a workflow needs a new object each time. What a workflow asks for must not
[change its path](/build/workflows-activities/#keep-workflow-code-deterministic). Databases, HTTP and the clock belong in activities.

### Settings of the worker

They are in `config/durable-workflow.php` under `worker`:

| Setting | Variable | Meaning |
| --- | --- | --- |
| `activity_processes` | `DURABLE_WORKFLOW_ACTIVITY_PROCESSES` | [each activity in its own process](/build/workers/#run-each-activity-in-its-own-process), off by default |
| `shutdown_timeout_seconds` | `DURABLE_WORKFLOW_SHUTDOWN_TIMEOUT` | how long a [stopping worker](/operate/graceful-shutdown/) waits for its activity. Without it, until the activity ends |
| `activity_continuation` | `DURABLE_WORKFLOW_ACTIVITY_CONTINUATION` | [two writes in one](/build/workers/#activity-continuations), on by default |
| `sticky_cache.capacity`, `sticky_cache.ttl_seconds` | | how many [histories](/build/workers/#how-much-memory-a-worker-needs) stay in memory, and for how long: 100 and 300 seconds |
| `session_capabilities`, `max_concurrent_worker_sessions` | | [worker sessions](/build/workers/#run-a-series-of-activities-on-one-worker) |
| `supported_patch_ids` | | the [staged workflow patches](/build/workers/#staged-workflow-patches) that the worker's code knows, for example `['shipping-rate']` |

### Side by side, and undone if something fails

[Steps side by side](/build/workflows-activities/#do-several-things-at-once) and [sagas](/build/workflows-activities/#compensate-completed-work-with-a-saga) work as in every PHP workflow:

```php
final class TripWorkflow
{
    public function __construct(private TripPolicy $policy) {}

    #[Workflow('laravel.trip')]
    public function run(WorkflowContext $context, string $tripId): array
    {
        return $context->saga()->run(function (Saga $saga) use ($context, $tripId): array {
            $flight = $context->activity('trip.reserve-flight', [$tripId]);
            $saga->addCompensation('trip.cancel-flight', [$flight]);

            $hotel = $context->activity('trip.reserve-hotel', [$tripId]);
            $saga->addCompensation('trip.cancel-hotel', [$hotel]);

            $context->activity($this->policy->chargeType, [$tripId]);

            return compact('flight', 'hotel');
        });
    }
}
```

If a compensation fails, the worker logs `worker.handler_failed` with both failures. Laravel also gets it as a `WorkerDiagnosticEvent`.

To change a workflow while runs are open, use [version markers](/build/workflows-activities/#evolve-workflow-code-with-version-markers).

## Start workflows from your application

Ask for `LaravelWorkflowClientInterface` in a controller, a command, a listener or a job. It takes the workflow's type from the class and the task queue from the configuration:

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

For more options, such as another queue, time limits, a memo or a priority, pass `DurableWorkflow\Bridge\Laravel\WorkflowStartOptions`. Without time limits, a run may take as
long as it needs. A run with a limit can [keep some time for its cleanup](/build/failures-retries/#reserve-cleanup-time-before-a-timeout).

To get at a workflow that's already running, use `$workflows->handle(GreetingWorkflow::class, $workflowId)`.

To try it, add a command to `routes/console.php`:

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
and two ways to stop a run:

- `cancel($workflowId, $reason, $cleanupTimeoutSeconds)` lets the workflow
  [clean up first](/build/workers/#let-a-cancelled-workflow-clean-up).
- `terminate($workflowId, $reason)` closes the run at once, without its cleanup.

In a test with the fake, check them with `assertCancellationRequested($workflowId)`
and `assertTerminated($workflowId)`.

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
one signal for that key and intent.

Laravel signs the run, arguments, expiry, and request ID with `APP_KEY`.
Anyone holding the link can send the signal before expiry and read its
arguments. Keep the arguments free of secrets and at or below 2 KiB of JSON.
Set `durable-workflow.signal_urls.enabled` to `false` to disable the route, then
rebuild the Laravel route cache if you use it. Publish the confirmation view
with `php artisan vendor:publish --tag=durable-workflow-views`.

The worker writes to Laravel's log and sends a `WorkerDiagnosticEvent` for each message. **If a run doesn't start,** compare the line `Registered and polling` with your start call: the
type and the task queue have to be the same.

## Test your application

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

The fake records what your application starts, without a Server. To test the workflow itself, use the
[`WorkerTestHarness`](/build/testing/).

## Run it in production

Run `php artisan durable-workflow:work` under a supervisor, in a process of its own next to PHP-FPM or Octane. The web application only starts workflows and asks for results.
[Supervise the process](/build/workers/#supervise-the-process) has examples for systemd, Supervisor and Kubernetes. A complete application with FPM and Octane is in the
[repository](https://github.com/durable-workflow/sdk-php/tree/main/examples/laravel-http).

### Separate tokens in production

Give the web application only `DURABLE_WORKFLOW_CLIENT_TOKEN` and the worker process only
`DURABLE_WORKFLOW_WORKER_TOKEN`, each in the environment of its own process, for example in the
unit file or the container's secrets. Each token can then do only what its process needs. Read
[Authentication](/operate/authentication/#separate-client-and-worker-credentials).

### Time limits for requests

Requests to the Server end after 60 seconds. Set your own limits in seconds with `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` for the application and
`DURABLE_WORKFLOW_WORKER_REQUEST_TIMEOUT_SECONDS` for the worker. [What a timeout means](/getting-started/client-setup/#set-time-limits-for-requests)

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

### Plan continuity before changing packages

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

### Path A: Workflow v1 to service mode

This path changes state ownership directly. The SDK can be installed while v1
remains present and draining.

1. Install the service-mode channel and publish configuration:

   ```bash
   {{ release.composerCommand }}
   php artisan vendor:publish --tag=durable-workflow-config
   ```

2. Put attributed service-mode classes in `app/Workflows` and
   `app/Activities`, and test them with [the fake](#test-your-application).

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

### Path B: Embedded 2.x to service mode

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
