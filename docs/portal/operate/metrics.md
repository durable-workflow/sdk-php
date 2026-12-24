---
layout: layout.njk
title: Metrics
description: Count and time the requests, polls and tasks of the PHP SDK, and send them to OpenTelemetry or Prometheus.
lead: See how many tasks a worker does, how long they take, and how long they waited.
previous:
  label: Execution tracing
  url: /operate/tracing/
next:
  label: Troubleshooting
  url: /operate/troubleshooting/
---
Metrics are off until you choose where they go. The Python SDK uses the same names, units and tags, so one dashboard serves both.

## Choose a recorder

Pass a `MetricsRecorder` to the client. A worker inherits its client's
recorder; give the worker its own recorder to send worker polls and tasks
somewhere else.

```php
use DurableWorkflow\Client;
use DurableWorkflow\Metrics\InMemoryMetricsRecorder;
use DurableWorkflow\Worker;

$metrics = new InMemoryMetricsRecorder();
$client = new Client('https://runtime.example', workerToken: $token, metrics: $metrics);

$worker = Worker::create($client, 'orders');                               // inherits $metrics
$separate = Worker::create($client, 'orders', metrics: $workerRecorder);   // explicit override
```

The SDK provides:

| Recorder | Use |
| --- | --- |
| `NoopMetricsRecorder` | The default. Pass it explicitly to discard observations. |
| `InMemoryMetricsRecorder` | Tests and diagnostics. Read series back with `counter($name, $tags)` and `histogram($name, $tags)`. |
| `OpenTelemetryMetricsRecorder` | Forwards to your OpenTelemetry `MeterProvider`. Needs the optional `open-telemetry/api` package. |

Your own recorder implements `increment(string $name, float $value = 1.0, array $tags = [])`
and `record(string $name, float $value, array $tags = [])`. Keep both fast. If one of them throws, the SDK goes on without it.

## Instruments

| Name | Type | Unit | Tags |
| --- | --- | --- | --- |
| `durable_workflow_client_requests` | counter | `1` | `method`, `route`, `plane`, `status_code`, `outcome` |
| `durable_workflow_client_request_duration_seconds` | histogram | `s` | same as above |
| `durable_workflow_worker_polls` | counter | `1` | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_poll_duration_seconds` | histogram | `s` | same as above |
| `durable_workflow_worker_tasks` | counter | `1` | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_task_duration_seconds` | histogram | `s` | same as above |
| `durable_workflow_worker_task_schedule_to_start_seconds` | histogram | `s` | `task_kind`, `task_queue` |

- **Requests:** a request that the SDK had to send again counts once.
- **Time until the start:** `durable_workflow_worker_task_schedule_to_start_seconds` is how long a workflow task or an activity waited
  for a worker. Waits before a retry and planned delays don't count. If it grows, start more workers. The Server measures it, so the
  clocks of your machines don't matter.
- **Everything is per process.** Without a worker, there are no values. So also set an alert for values that are missing.

## Tags

No tag has the ID of a workflow or a run, a payload, a token or an error message. So the number of series stays small:

- `route` is the path with placeholders, for example `/workflows/{workflow_id}/runs/{run_id}`. A path that the SDK doesn't know is `unknown`.
- `status_code` is the HTTP status, or `none` if no answer came.
- `plane` is `worker` for requests of a worker, otherwise `control`.
- `task_queue` is the name of your queue. Don't make a queue per run or customer, or the number of series grows with them.

## Outcomes

| Instruments | Values |
| --- | --- |
| Client requests | `ok`; `http_error` for an HTTP error status; otherwise the exception class name, such as `DurableWorkflow\Exception\TransportException` |
| Worker polls | `task`, `empty`, `backpressure` (HTTP 429 or backend lock pressure), `stopped`, `error` |
| Worker tasks | `completed`, `failed`, `aborted` (the task no longer belongs to this worker), `cancelled`, `deferred`, `expired`, `error` |

The outcome of a task says how the worker got on with it, not how the workflow ended. When a workflow fails and the worker reports
that, the task is `completed`.

If an activity runs [in its own process](/build/workers/#run-each-activity-in-its-own-process), the worker still counts it. What the
activity itself records there doesn't arrive.

## Export with OpenTelemetry

Install the OpenTelemetry SDK and an exporter, and set up the provider in your application:

```php
use DurableWorkflow\Client;
use DurableWorkflow\Metrics\OpenTelemetryMetricsRecorder;
use OpenTelemetry\Contrib\Otlp\MetricExporter;
use OpenTelemetry\Contrib\Otlp\OtlpHttpTransportFactory;
use OpenTelemetry\SDK\Metrics\MeterProvider;
use OpenTelemetry\SDK\Metrics\MetricReader\ExportingReader;

// composer require open-telemetry/sdk open-telemetry/exporter-otlp
$transport = (new OtlpHttpTransportFactory())
    ->create('http://otel-collector:4318/v1/metrics', 'application/x-protobuf');
$meterProvider = MeterProvider::builder()
    ->addReader(new ExportingReader(new MetricExporter($transport)))
    ->build();

$client = new Client('https://runtime.example', workerToken: $token,
    metrics: new OpenTelemetryMetricsRecorder($meterProvider));
```

PHP sends nothing in the background. In a worker that runs for long, call `$meterProvider->forceFlush()` regularly, and `shutdown()` at
the end. `examples/metrics-opentelemetry.php` is a complete worker.

## Scrape with Prometheus

Send the metrics to an OpenTelemetry Collector, as above. Prometheus then reads them from there:

```yaml
receivers:
  otlp:
    protocols:
      http:
exporters:
  prometheus:
    endpoint: 0.0.0.0:9464
service:
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [prometheus]
```

Prometheus adds to the names: counters end in `_total`, and histograms become `_bucket`, `_sum` and `_count`.
