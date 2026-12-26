---
layout: layout.njk
title: Upgrading
description: Upgrade the Server first and the PHP workers after it, and keep running workflows replayable.
lead: Upgrade the Server first, then the workers one after the other. Running workflows continue where they were.
previous:
  label: Deployment
  url: /operate/deployment/
next:
  label: Authentication
  url: /operate/authentication/
---
The [changelog](https://github.com/durable-workflow/sdk-php/blob/main/CHANGELOG.md) says
for every release which Server it needs, what is gone and what to use instead.

## Upgrade the Server and the workers

PHP SDK 3.71.1 works with Server 3.77.1 or later. Some of its fixes need Server 3.80.0, so upgrade the Server first:

1. Read "How to upgrade" in the changelog, and change your workflow code where it says so.
2. Upgrade the Server from the previous release. Don't skip a release. The present workers go on with it.
3. Deploy the new SDK with your workflow code, and replace the workers one after the other.

The new workers continue every run that began with PHP SDK 3.70.0 or later. **If you still use an earlier SDK,** upgrade to 3.70.0 first, and
let the runs that began before it end there. For runs that take longer,
[Workflows that wait for months](https://durable-workflow.com/docs/deployment#long-waits) says what to do.

A worker checks the Server once, when it starts. If the Server is too old, the worker ends with a message that
names both versions:

```text
This SDK needs Durable Workflow Server 3.77.0 or later. The Server at http://localhost:8080 is 3.76.0.
```

Server 3.77.0 was never published, so use 3.77.1.

**Going back:** runs that the new workers continued may not replay on the earlier SDK. Take a
backup of the Server's database before the upgrade, and restore it if you have to go back.

## Keep conditions replayable

The worker records a fingerprint of each `waitCondition()` predicate. While a run that reached the
condition is open:

- You can reformat the code, move it and change comments.
- You can't change the predicate itself. The replay ends with `NonDeterministicWorkflow`. Use
  [version markers](/build/workflows-activities/#evolve-workflow-code-with-version-markers) for such a change.
- Every worker needs PHP's tokenizer extension and the PHP source files.

Deploy the files in one step and restart the workers. Replacing files under a running worker can make the
fingerprint differ from the code that is loaded, above all with `opcache.validate_timestamps=0`.

## Rebuild the Laravel handler cache

If `durable-workflow.discover` or `durable-workflow.warn_unregistered_handlers_in` contains directories,
production workers need a current handler cache to start. After each deployment, run
`php artisan durable-workflow:cache` or `php artisan optimize` before `php artisan durable-workflow:work`.
