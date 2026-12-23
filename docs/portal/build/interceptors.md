---
layout: layout.njk
title: Interceptors
description: Wrap every workflow task, activity, query and update check of a PHP worker, for audit logs, metrics or tenant context.
lead: An interceptor runs around every task of a worker. Write audit logs, metric tags or tenant context once instead of in each handler.
previous:
  label: Failures & retries
  url: /build/failures-retries/
next:
  label: Testing
  url: /build/testing/
---
## Log every activity and workflow task

Extend `PassthroughWorkerInterceptor` and write only the methods that you need. Call `$next($context)` once to go on:

```php
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\Interceptor\ActivityInterceptorContext;
use DurableWorkflow\Worker\Interceptor\PassthroughWorkerInterceptor;
use DurableWorkflow\Worker\Interceptor\WorkflowTaskInterceptorContext;
use DurableWorkflow\Worker\Interceptor\WorkflowTaskOutcome;
use Psr\Log\LoggerInterface;

final class AuditInterceptor extends PassthroughWorkerInterceptor
{
    public function __construct(private readonly LoggerInterface $audit)
    {
    }

    public function executeWorkflowTask(WorkflowTaskInterceptorContext $context, callable $next): WorkflowTaskOutcome
    {
        $outcome = $next($context);
        $this->audit->info('workflow task', [
            'workflow_id' => $context->workflowId,
            'attempt' => $context->workflowTaskAttempt,
            'commands' => $outcome->commandTypes(),
        ]);

        return $outcome;
    }

    public function executeActivity(ActivityInterceptorContext $context, callable $next): mixed
    {
        $this->audit->info('activity started', [
            'activity_type' => $context->activityType,
            'attempt' => $context->attemptNumber,
        ]);

        return $next($context);
    }
}

$worker = new Worker($client, 'orders', interceptors: [new AuditInterceptor($logger)]);
```

The first interceptor in the list is the outermost one: it starts first and ends last.

## Add them in Laravel or Symfony

List the classes. The framework's container creates them:

```php
// config/durable-workflow.php
'worker' => [
    'interceptors' => [App\Durable\AuditInterceptor::class],
],
```

```yaml
# config/packages/durable_workflow.yaml
durable_workflow:
  worker:
    interceptors:
      - App\Durable\AuditInterceptor
```

`Worker::create()` also takes class names, and creates them through the PSR-11 `container` that you pass. Without a container, the class can't have required constructor arguments.

## The four methods

| Method | Runs around | What it can change |
| --- | --- | --- |
| `executeWorkflowTask()` | the workflow code of one workflow task | nothing |
| `executeActivity()` | one attempt of a remote or local activity; `$context->local` tells them apart | arguments, with `$context->withArguments()`, and the result |
| `executeQueryTask()` | a query handler | arguments and the result |
| `executeUpdateValidation()` | the [check of an update](/build/messages/#refuse-an-update-before-its-accepted) | nothing |

The [API reference](/api/) lists what each `$context` holds.

## Rules for workflow tasks

- The worker sends exactly the commands that the workflow code gave. The outcome is a copy, so changing it has no effect.
- `$outcome->commandTypes()` has only the commands that this task adds, not the ones that replay repeats. `$context->replaying` says whether earlier tasks have recorded commands already.
- A task can be repeated. If you write to an audit system, a second write of the same task must do no harm.
- An exception from the interceptor fails the workflow task, and the Server tries it again. The same happens when it doesn't call `$next`, or calls it twice.
- Catching an exception of the workflow code doesn't hide it from the worker.

For an update check, an exception from the interceptor means that no decision was made. The update isn't accepted, and the caller can try again.

With `enableCooperativeCancellation`, activities run in a process of their own, and so does `executeActivity()`. A value that it changes in memory isn't visible in the worker.
