---
layout: layout.njk
title: Your first workflow
description: Install the Durable Workflow PHP SDK, start a self-hosted Server, and run your first workflow.
lead: Install the SDK, start a Server with Docker, and run a worker and a client. It takes about two minutes, most of it for the Server's download.
next:
  label: Client setup
  url: /getting-started/client-setup/
---
## What you need

- PHP 8.1 or newer with `ext-json`, and Composer 2.
- Docker for the Server.
- Two terminals. The worker keeps the first one, and the client runs in the second one.

On Windows, use WSL 2: the commands need a Unix shell.

## 1. Install the SDK

```bash
mkdir durable-php-quickstart
cd durable-php-quickstart
composer init --name=acme/durable-php-quickstart --no-interaction
{{ release.composerCommand }}
```

## 2. Start the Server

This starts the Server version that this SDK release was tested with. It keeps its data in a Docker volume, so your workflows survive a restart:

```bash
{{ release.serverImageCommand | safe }}
docker run -d --name durable-workflow-server \
  -p 8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_DRIVER=token \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false \
  "$DW_SERVER_IMAGE"
curl -fs -o /dev/null --retry 60 --retry-delay 1 --retry-all-errors http://localhost:8080/api/ready && echo "The Server is ready."
```

If Docker says that the name is already in use, you have this Server from an earlier try. `docker start durable-workflow-server` starts it again.

Both terminals need the same settings, so put them in a file:

```bash
cat > settings.sh <<'SETTINGS'
export DURABLE_WORKFLOW_SERVER_URL='{{ release.quickstart.runtime_targets.server.client_input }}'
export DURABLE_WORKFLOW_NAMESPACE='{{ release.quickstart.runtime_targets.server.namespace_input }}'
export DURABLE_WORKFLOW_TASK_QUEUE='php-quickstart'
export DURABLE_WORKFLOW_CLIENT_TOKEN='dev-token'
export DURABLE_WORKFLOW_WORKER_TOKEN='dev-token'
SETTINGS
```

## 3. Copy the three files

The SDK package brings them along:

```bash
for file in bootstrap worker client; do cp vendor/durable-workflow/sdk/examples/$file.php .; done
```

`worker.php` has the workflow and its activity:

{% sourceFile "worker", "php", "worker.php" %}

An activity does the real work, for example a request to another service. Give every activity both options: `start_to_close_timeout` says how long one attempt may take, and `retry_policy` how often it's tried. Without them, an activity whose worker is killed fails after 5 minutes and isn't tried again.

`client.php` starts the workflow and waits for its result:

{% sourceFile "client", "php", "client.php" %}

<details class="code-disclosure"><summary><strong>bootstrap.php</strong> loads Composer and reads the settings</summary>

{% sourceFile "bootstrap", "php", "bootstrap.php" %}

</details>

## 4. Run it

Start the worker in the first terminal. It keeps running:

```bash
. ./settings.sh
php worker.php
```

It prints one line when it's ready, starting with `Registered and polling`. After that it prints only problems, not every task.

Open a second terminal, go to the same directory and start a workflow:

```bash
cd durable-php-quickstart
. ./settings.sh
php client.php
```

<div class="outcome"><strong>Expected result</strong><p>The client prints a new workflow ID, <code>php-quickstart-…</code>, and <code>"result":{"greeting":"{{ release.quickstart.expected_result.result.greeting }}"}</code>. Run it as often as you like: each run gets its own ID.</p></div>

See the run and its history in Waterline, at `http://localhost:8080/waterline/`. The token is `dev-token`.

## 5. See that it's durable

Stop the worker with <kbd>Ctrl</kbd>+<kbd>C</kbd> and start a workflow without it. After 5 seconds, the client tells you that no worker polls the task queue. Start the worker again: it takes the waiting run, and the client gets its result.

The Server keeps the run, its history and its result. When a worker stops in the middle, another one replays the history and goes on after the last completed activity.

## If something doesn't work

| What you see | What to do |
| --- | --- |
| `Can't reach the Durable Workflow Server` | Check with `docker ps` that `durable-workflow-server` runs, and read `docker logs durable-workflow-server`. |
| `refused the token` | The token must be the `DW_AUTH_TOKEN` of the Server, here `dev-token`. |
| `Set the … environment variable` | Run `. ./settings.sh` in this terminal. |
| `no worker polls the task queue` | Start `worker.php`, with the same task queue as the client. |
| `no worker on the task queue … runs the workflow type` | Compare the name in `startWorkflow()` with the one in `#[Workflow]`. The same goes for activities. |
| `The workflow ID … is already in use` | Each workflow ID works once. Choose a new one for a new run. |
| `port is already allocated` | Something else uses port 8080, perhaps another Server. |

## When you need a second worker process

A PHP worker process does one task at a time. While it runs a long activity, no other workflow, signal or update on its task queue goes on. For development, one process is enough. Start a second one as soon as an activity takes longer than others may wait: open another terminal, run `. ./settings.sh` and `php worker.php` again. The Server shares the tasks between them.

In production, start several processes with [your process supervisor](/build/workers/#supervise-the-process).

## Clean up

This deletes the Server and all its workflows:

```bash
docker rm -f durable-workflow-server
docker volume rm durable-workflow-quickstart
```

Next, configure [clients with separate tokens](/getting-started/client-setup/) or read about [workflows and activities](/build/workflows-activities/).
