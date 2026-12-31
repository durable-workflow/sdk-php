# Laravel HTTP example

A Laravel application that starts, reads, signals, queries and cancels
workflows over HTTP. It runs with nginx and PHP-FPM, or with Laravel Octane on
RoadRunner. The workflows and activities run in a separate worker process,
`php artisan durable-workflow:work`.

## Run it

You need Docker, a running Durable Workflow Server and two tokens for one of
its namespaces: one with the client role and one with the worker role.

```bash
git clone --depth 1 https://github.com/durable-workflow/sdk-php.git
cd sdk-php/examples/laravel-http
```

Put these values into a file outside this directory, for example
`/private/example.env`:

```text
APP_KEY=<base64 application key>
DURABLE_WORKFLOW_SERVER_URL=<Server base URL>
DURABLE_WORKFLOW_NAMESPACE=<namespace>
DURABLE_WORKFLOW_CLIENT_TOKEN=<client token>
DURABLE_WORKFLOW_WORKER_TOKEN=<worker token>
EXAMPLE_STATE_DIRECTORY=<absolute path of a writable directory>
```

The containers run as user and group `1000:1000`, which must be able to write
to the checkout and to the state directory.

Start it with PHP-FPM:

```bash
docker compose --env-file /private/example.env -f compose.yaml -f compose.fpm.yaml -f compose.worker-pool.yaml up --build -d
```

Or with Octane:

```bash
docker compose --env-file /private/example.env -f compose.yaml -f compose.worker-pool.yaml up --build -d
```

Both start four HTTP workers and two workflow workers. Without
`compose.worker-pool.yaml` there is one workflow worker. The application
listens on `http://localhost:8088`; `EXAMPLE_HTTP_PORT` changes the port.

The HTTP container gets only the client token, and the worker container only
the worker token.

## Use it

`example-alpha` and `example-beta` are two made-up users. Replace
`ExampleContext` with your application's own authorization before you expose
the application. Every request needs an `X-Request-Id`.

```bash
curl -f http://localhost:8088/api/workflows \
  -H 'Authorization: Bearer example-alpha' \
  -H 'X-Request-Id: start-1' -H 'Content-Type: application/json' \
  -d '{"id":"first","kind":"short"}'
curl -f http://localhost:8088/api/workflows/first \
  -H 'Authorization: Bearer example-alpha' -H 'X-Request-Id: read-1'
```

Each `kind` runs the same activity first:

| Kind | Then |
| --- | --- |
| `short` | It completes. |
| `timer` | It sleeps for one second. |
| `signal` | It waits for `POST /api/workflows/{id}/signal`. |
| `cancel` | It sleeps for five minutes, so that you can cancel it with `POST /api/workflows/{id}/cancel`. |

`POST /api/workflows/{id}/query` returns the phase of a workflow.

A query keeps its HTTP worker busy until the answer arrives, so allow for that
when you choose the number of HTTP workers. `EXAMPLE_HISTORY_CAPACITY` and
`EXAMPLE_HISTORY_TTL` set how many histories a workflow worker keeps in memory
and for how many seconds.

## Stop it

```bash
docker compose --env-file /private/example.env -f compose.yaml down
```

Then delete the state directory.
