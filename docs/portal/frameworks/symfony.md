---
layout: layout.njk
title: Symfony
description: Run your first Durable Workflow in a Symfony project, then see the bundle's settings, tests and production setup.
lead: "Create a Symfony project, add a workflow and an activity, and start them with a console command. It takes about two minutes. Settings, tests and production come after that."
previous:
  label: Laravel
  url: /frameworks/laravel/
next:
  label: Deployment
  url: /operate/deployment/
---
You need PHP 8.2 or newer with the `pcntl` extension, Composer and Docker. The bundle works with Symfony 6.4, 7 and 8. On Windows, use WSL 2.

## 1. Create the project

```bash
composer create-project symfony/skeleton durable-greeting
cd durable-greeting
{{ release.composerCommand }}
```

In a project that you already have, only the last command is needed.

## 2. Start the Server

The Server keeps the state of your workflows:

```bash
docker rm -f durable-workflow-server >/dev/null 2>&1 || true
docker run -d --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  {{ release.serverImage }} &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

If you did the [first workflow](/getting-started/first-workflow/) in plain PHP, this is the same Server.

## 3. Turn on the bundle

Add the second line to `config/bundles.php`. In a new project, the file then looks like this:

```php
<?php

// config/bundles.php
return [
    Symfony\Bundle\FrameworkBundle\FrameworkBundle::class => ['all' => true],
    DurableWorkflow\Bridge\Symfony\DurableWorkflowBundle::class => ['all' => true],
];
```

Tell the bundle where the Server is:

```yaml
# config/packages/durable_workflow.yaml
durable_workflow:
  endpoint: '%env(DURABLE_WORKFLOW_SERVER_URL)%'
  credentials:
    token: '%env(DURABLE_WORKFLOW_AUTH_TOKEN)%'
```

Both values come from the environment. These are for the Server that you've just started:

```bash
cat >> .env <<'ENV'

DURABLE_WORKFLOW_SERVER_URL=http://localhost:8080
DURABLE_WORKFLOW_AUTH_TOKEN=dev-token
ENV
```

## 4. Save three files

The workflow, `src/Workflow/GreetingWorkflow.php`, decides what happens, step by step:

```php
<?php

namespace App\Workflow;

use DurableWorkflow\Attribute\Workflow;
use DurableWorkflow\Worker\WorkflowContext;

final class GreetingWorkflow
{
    #[Workflow('app.greeting')]
    public function run(WorkflowContext $context, string $name): string
    {
        return $context->activity('app.greet', [$name], [
            'start_to_close_timeout' => 10, // seconds for one attempt
            'retry_policy' => ['max_attempts' => 3],
        ]);
    }
}
```

The activity, `src/Activity/GreetingActivity.php`, does the real work, such as sending a mail or calling another service:

```php
<?php

namespace App\Activity;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Worker\ActivityContext;

final class GreetingActivity
{
    #[Activity('app.greet')]
    public function greet(ActivityContext $context, string $name): string
    {
        return "Hello, {$name}!";
    }
}
```

Give every activity a `start_to_close_timeout`: it says how long one attempt may take. Without it, the Server notices only after 5 minutes that a worker was killed. `retry_policy` says how often the activity is tried. [Without a limit](/build/failures-retries/#how-often-an-activity-is-tried), it's tried until it succeeds.

The command, `src/Command/GreetCommand.php`, starts the workflow and waits for its result:

```php
<?php

namespace App\Command;

use DurableWorkflow\WorkflowClientInterface;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;

#[AsCommand('app:greet')]
final class GreetCommand extends Command
{
    public function __construct(private readonly WorkflowClientInterface $workflows)
    {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addArgument('name', InputArgument::REQUIRED);
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $handle = $this->workflows->startWorkflow(
            workflowType: 'app.greeting',
            workflowId: 'greeting-'.bin2hex(random_bytes(4)),
            taskQueue: 'default',
            input: [$input->getArgument('name')],
        );
        $output->writeln($handle->result(15));

        return Command::SUCCESS;
    }
}
```

## 5. Run it

Start the worker. It finds the two classes by their attributes, and keeps this terminal:

```bash
php bin/console durable-workflow:worker
```

When it prints `Registered and polling`, start the workflow in a second terminal:

```bash
cd durable-greeting
php bin/console app:greet Ada
```

It prints `Hello, Ada!`. Every step of the run is in Waterline, at `http://localhost:8080/waterline/`. Sign in with `dev-token`.

- **Restart the worker after you change a workflow or an activity.** It keeps the old code until then.
- **The worker does one task at a time.** Start the command a second time as soon as an activity takes longer than others may wait. See [When you need a second worker process](/build/workers/#when-you-need-a-second-worker-process).
- **Messenger doesn't run workflows.** You need this worker next to `messenger:consume`. A message handler can start a workflow, but don't run the worker in one.

## If something doesn't work

| What you see | What to do |
| --- | --- |
| `Environment variable not found` | Add the two variables to `.env`. |
| `There is no extension able to load the configuration for "durable_workflow"` | Add the bundle to `config/bundles.php`. |
| `no worker polls the task queue "default" yet` | Start the worker. |
| `refused the token of this client request (HTTP 401)` | `DURABLE_WORKFLOW_AUTH_TOKEN` must be the Server's `DW_AUTH_TOKEN`. |
| The worker doesn't name your class when it starts | `php bin/console debug:container --tag=durable_workflow.handler` lists the classes that the bundle found. They must be under `src/` and have the attribute. |

## Use your services

Type `WorkflowClientInterface` in a constructor, as the command above does, wherever you want to start a workflow, send it a signal or ask for its state.

An activity is an ordinary service. Its constructor can take your mailer, repositories and HTTP clients.

A workflow can take services too, but its code runs again from the beginning after a restart, each time in a new object. So call only services that always give the same answer, and leave everything else to activities. [Keep workflow code deterministic](/build/workflows-activities/#keep-workflow-code-deterministic) has the rules.

If a workflow or activity isn't under `src/`, add its service to the list `durable_workflow.handlers`.

## Test it

```bash
composer require --dev symfony/test-pack
```

Save this test as `tests/GreetingTest.php`. It needs no Server:

```php
<?php

namespace App\Tests;

use DurableWorkflow\Bridge\Symfony\WorkerFactory;
use DurableWorkflow\Testing\WorkerTestHarness;
use Symfony\Bundle\FrameworkBundle\Test\KernelTestCase;

final class GreetingTest extends KernelTestCase
{
    public function testTheWorkflowStartsTheActivity(): void
    {
        $workers = self::getContainer()->get(WorkerFactory::class);
        $harness = new WorkerTestHarness($workers->make());

        self::assertSame('Hello, Ada!', $harness->runActivity('app.greet', ['Ada']));

        $commands = $harness->runWorkflow('app.greeting', ['Ada'])->commands;
        self::assertSame('app.greet', $commands[0]['activity_type']);
    }
}
```

```bash
php bin/phpunit
```

To test code that starts workflows, add the trait `InteractsWithDurableWorkflow` to the test. Its `fakeDurableWorkflow()` puts a fake client into the container and returns it. [Testing](/build/testing/#test-code-that-starts-workflows) shows what the fake can do.

## Settings

All of them are under `durable_workflow` in the file from step 3:

| Setting | Default | Meaning |
| --- | --- | --- |
| `endpoint` | `http://localhost:8080` | The Server's address, without `/api` |
| `namespace` | `default` | The namespace of the workflows |
| `task_queue` | `default` | The queue that the worker takes tasks from. `--queue` changes it for one worker |
| `credentials.token` | | One token for everything |
| `credentials.control_token`, `credentials.worker_token` | | [Separate tokens](#run-it-in-production) for the application and the worker |
| `request_timeout_seconds` | 60 | How long a request of the application may take |
| `worker_request_timeout_seconds` | 60 | The same for the worker's requests. Waiting for tasks has its own limit, `poll_timeout_seconds` |
| `worker.activity_processes` | `false` | [Each activity runs in its own process](/build/workers/#run-each-activity-in-its-own-process), so that a cancellation can stop it at any point |
| `worker.shutdown_timeout_seconds` | no limit | With activity processes: how long a stopping worker waits for its activity. See [Graceful shutdown](/operate/graceful-shutdown/) |
| `worker.refused_token_timeout` | 300 | How long the worker goes on [when its token is refused](/build/workers/#a-refused-token) |
| `worker.changed_arguments` | `off` | What happens when [changed code gives a finished activity other arguments](/build/workers/#changed-arguments) |
| `worker.session_capabilities`, `worker.max_concurrent_worker_sessions` | none, 10 | [A series of activities on one worker](/build/workers/#run-a-series-of-activities-on-one-worker) |
| `worker.supported_patch_ids` | none | The [staged workflow patches](/build/workers/#staged-workflow-patches) that the worker's code knows, for example `['shipping-rate']` |
| `worker.sticky_cache.capacity`, `worker.sticky_cache.ttl_seconds` | 100, 300 | How many histories the worker keeps in memory, and for how many seconds |

## Run it in production

Let a supervisor restart the worker, here with [Supervisor](http://supervisord.org/):

```ini
[program:durable-workflow]
command=php /srv/app/bin/console durable-workflow:worker
directory=/srv/app
process_name=%(program_name)s_%(process_num)02d
numprocs=4
autostart=true
autorestart=true
stopsignal=TERM
stopwaitsecs=45
```

- **Separate tokens:** the web application and the worker each get a token that can do only what they need. Set the first variable only for the web application and the second only for the worker. [Authentication](/operate/authentication/#separate-client-and-worker-credentials) shows how the Server gets them.

  ```yaml
  # config/packages/durable_workflow.yaml, instead of token
    credentials:
      control_token: '%env(default::DURABLE_WORKFLOW_CLIENT_TOKEN)%'
      worker_token: '%env(default::DURABLE_WORKFLOW_WORKER_TOKEN)%'
  ```

- **Deploys:** restart the workers after each deploy, and read [Evolve workflow code](/build/workflows-activities/#evolve-workflow-code-with-version-markers) before you change a workflow that has open runs.
- **Memory:** `--max-tasks`, `--max-time` and `--memory` let a worker [stop by itself](/build/workers/#let-a-worker-stop-by-itself), so that the supervisor starts a fresh one.
