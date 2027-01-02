# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this
project follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Fixed

- **A child workflow isn't tried again if it ended with an error that can't be retried.** If an activity, a local activity or a child of its own fails with `non_retryable` and the workflow
  doesn't handle that, the worker now passes it on, and the `retry_policy` of the parent goes by it. An error that the workflow throws itself can still be retried.
  `ChildWorkflowFailed` has `nonRetryable` now, like `ActivityFailed`.

## [3.80.0] - 2027-01-02

This version needs Server 3.85.0. Update both together.

### Changed

- **The cancellation of a scope arrives at once, even if the workflow waits in it for a step from outside,** for example for a child that it started before the scope. `await()`
  throws the scope's `WorkflowCancelled`. The step goes on, and a later `await()` outside the scope gives its result. Before, the cancellation arrived only when that step had ended.

### Fixed

- **The cleanup after a cancelled group runs to its end.** If `all()` with a local activity was cancelled before it started, and the next group was one with `cancel_remaining`,
  the next workflow task ended the run with "Explicit parallel failure policies require queued activities, children, timers or condition waits". The rest of the cleanup never
  ran. The worker had taken that group's failure policy for the cancelled one.
- **A second `cancel()` of a scope no longer stops the run.** If the workflow cancelled a scope again in a later task, and right after it another scope, each further workflow
  task failed with "The workflow requested the cancellation of another scope at this sequence".
- **An error of the replay itself no longer ends the run.** It fails the workflow task, and the run waits.
- **An activity with a time limit of one second runs.** With `start_to_close_timeout`, `schedule_to_close_timeout` or `heartbeat_timeout` of 1, its function never started: the
  worker gave up each attempt at once, because it couldn't renew the lease in the last second of the limit. Now an activity starts without that renewal if its limit ends
  before the lease. This also holds for a longer limit if the renewal doesn't get through. A refusal by the Server still ends the attempt.
- **With several Servers, a difference between their clocks no longer ends an activity.** If one Server handed out the activity and another one, whose clock was a little
  behind, answered the renewal of its lease, the worker refused that answer. Then the activity never started, or its running function was dropped. That also happened to a
  local activity with a `heartbeat_timeout`. Now each time in an answer counts only from that answer's own `server_time`, and a heartbeat counts from when the worker sent it.
- **The clock of the worker's own machine no longer takes part either.** If it was ahead of the Server's by more than the cleanup time of a cancelled run, none of the cleanup's
  steps ran. With `activityProcesses`, a running function was stopped if its `start_to_close_timeout` or `heartbeat_timeout` was shorter than the difference. Now the worker
  counts each of these times from what the Server said the time was, and the Server decides whether an activity may go on.
- **Frequent heartbeats no longer end a long local activity.** With `activityProcesses`, the worker stopped renewing the lease of its workflow task if the function sent
  a heartbeat more than once a second. If the function ran for longer than the lease, its result was lost. That happened to local activities in a group, in a scope or with a
  `cancellation_policy`.
- **A run no longer stands still when each answer of the Server takes a few seconds.** The worker gave up its request to start an activity after 3 seconds and sent it again
  with the same limit. The Server had recorded the start, but the function never ran. The cancellation of a scope had 5 seconds for all its requests together and never
  arrived. Now each repeat of a request has twice as long as the one before, up to 20 seconds, and each request for a scope has its own time.
- **A condition that is true counts, although a local activity beside it takes longer than the condition's time limit.** In `all()`, the worker said that a condition is true only
  after the local activities of the group. If the limit was over by then, the group gave `false` for it. Now the worker says so before the next local activity starts.
- **On a slow connection, a long history no longer makes workflow tasks fail.** Before a local activity in a group, in a scope or with a `cancellation_policy`, the worker can
  read the history again, and had 5 seconds for all its pages together. If that wasn't enough, for example with many large values, the task failed and had to start again. A
  repeat had the same 5 seconds, so a single page that took longer never got through. Now each page has its own time, and a repeat has more.
- **While the lease lasts, the worker repeats a request that gets a 5xx or 429, whatever reason the answer names.** Before, an answer with a reason that the worker didn't
  know, such as one from a proxy, ended the attempt: the result was lost, or the function ran again.
- **A worker session outlasts a pause between its activities.** The worker renewed the session's lease only while one of its activities ran. After a pause longer than
  `leaseSeconds`, 120 by default, another worker could get the next activity, without the file or the model that the first one holds. With `allowReacquireAfterFailure: false`,
  the activity never started. Now the worker renews the lease until the workflow ends, the session is closed or its `ttlSeconds` are over, whatever else the worker does.
- **A Server that answers slowly no longer makes an activity run twice.** This is about local and other activities. While the worker waited for the answer to another request,
  such as the renewal of a lease, it noticed neither that the function had returned nor that its time limit was over. So a local activity that ended in time could count as
  timed out and run again. With `activityProcesses`, a function might never start, because the worker's own questions before the start used up the limit. Now an activity
  starts as soon as the Server has handed it out, its result goes to the Server as soon as the function has returned, and with `activityProcesses` the function is stopped at
  its limit. For a local activity that the worker runs alone, the limit counts from the start of the function to its return, and no longer includes the start of the
  process that renews the task's lease.
- **The report of a finished activity no longer waits while the worker asks the Server which values it takes.** The worker asked again once a minute, before the next request
  with a value. With a Server that answers slowly, a result was reported late. Now the report goes out with what the worker knows, and the worker asks again before a poll.
- **An answer that comes just after the time limit of a local activity no longer fails the workflow task.** This is about local activities in a group, in a scope or with a
  `cancellation_policy`. The Server goes by when a request arrives, so it can still say yes after the limit. The worker refused such an answer. If it was the one to the start
  of the activity, the run even waited until the task's lease was over. Now the activity gets its timeout, as at any other limit.
- **No attempt of such a local activity is lost if the function before it ran far past its time limit.** If it returned in the last second of the workflow task's lease, the Server
  recorded the start of the next attempt, or of the next local activity, but the worker had no time left to run it. Now the worker renews the lease first. If the Server
  refuses that, nothing is started.
- **Nor is one lost if the worker is asked to stop just before the function starts.** For the first such local activity, the worker starts a process that keeps the workflow task.
  A signal in these few milliseconds ended that, after the Server had recorded the attempt. Now the worker waits on, and it starts the process before the attempt.
- **Such a local activity survives a restart of the Server.** The worker gave its attempt up as soon as one request didn't get through: `heartbeat()` threw, the result of a function
  that had run was lost, and with `activityProcesses` the function was killed. With one attempt, the activity failed. Now the worker repeats each of these requests until the
  Server answers, for as long as it has the task and the function is within its time limit, as it does for every other activity.
- **A worker that takes longer than 30 seconds to stop no longer lets a local activity run twice.** Once asked to stop, it sent no more heartbeats, so the Server could take it for
  lost and give its workflow task to another worker. This happened while a local activity waited for its next attempt, and with `activityProcesses` also while the function ran.
  Now the heartbeats go on until the worker's last task has ended or `shutdownTimeoutSeconds` is over, and they say that it takes no new work.
- **`select()` takes a timer of 0 seconds and a condition with the time limit 0** (durable-workflow/server#2400).
- **A run no longer stands still if the workflow cancels its scope and then races a step against a condition without time** (#1049). Code does that when a deadline has passed:
  `select()` with a condition whose time limit is 0. Every later workflow task failed. Now `select()` throws the scope's `WorkflowCancelled`, as `waitCondition()` does.
- **Nothing starts in a cancelled scope after the workflow has left it** (#1028). If a race in `select()` is won at once, its other members don't start. `await()` on such a
  member started it even if the scope of the race had been cancelled. Now it throws the scope's `WorkflowCancelled`.
- **If a scope's cancellation arrives while the workflow awaits a handle, each later `await()` on it gives that cancellation too.** Before, a child workflow or a loser of
  `select()` that had just ended gave its own result there, for example in the cleanup.
- **An activity with the policy `abandon` at which the workflow gets the cancellation of its scope counts as open,** even if it had just ended. Before, its await gave
  its result, and the cancellation came at the next call.
- **A step that was open when the run was cancelled gives the workflow that cancellation at each later `await()`,** as with the cancellation of a scope. Before, the cleanup
  got the step's own result if the step had ended by then. That also holds for an abandoned step of a scope that the workflow has left.
- **A local activity keeps its retries if its error text isn't UTF-8.** Such a text can come from the output of a program. Before, the first failure was final, and the workflow
  got a message about failure metadata in place of the error's own type and text. Now the text is repaired in the report, as for an ordinary activity.
- **The duration of a timer and the time limit of a condition take any number.** A text or an interval below 0 counts as 0, as a number below 0 did already. Infinity and
  NaN are refused. Before, `sleep(INF)` returned at once.
- **The replay of an exported history gives a workflow the fields of a failure in the recorded order.** Before, they were sorted. If the workflow made text of them, for example
  with `json_encode`, the replay said that its result differs.
- **A NUL character in the reason of a scope's cancellation fails only the call.** Before, the Server refused the whole task each time, so the run stood still. If an update
  handler passed on such a text from its caller, other updates got no answer either. Now only this update fails.
- **A scope with `shieldParent` holds the run's cancellation back where the workflow awaits a child workflow from outside the scope** (#1052). Before, that await threw the run's
  cancellation and the child was asked to stop, so a cleanup in such a scope could lose its remaining steps. Now the await gives the child's result, and the cancellation arrives
  after the scope, as with any other step.
- **A local activity no longer starts again without end if its next attempt is more than about 30 seconds away.** The worker told the Server nothing during that wait, so the Server
  gave the workflow task away, and it began with the first attempt again. The run never went on, and the activity ran more often than its policy allows. In a cancelled run,
  a wait of 15 seconds could be enough. Now the worker keeps its task during the wait, and a cancellation ends the wait at once.
- **A local activity in a group, in a scope or with a `cancellation_policy` may run until its time limit.** Before, the worker stopped it a second earlier and dropped its result, so
  it ran again. With a limit of one second, it never ran at all. That holds for `start_to_close_timeout`, `schedule_to_close_timeout`, `heartbeat_timeout` and the end of the
  cleanup time of a cancelled run.
- **If such a local activity does take too long, the workflow task goes on,** and the workflow gets the timeout or the next attempt starts. Before, the workflow task failed with
  "Prepared local execution lost trustworthy callback authority", and the run waited until the lease was over.
- **A run no longer waits up to 60 seconds for the retry of a local activity.** That happened to a local activity with a `cancellation_policy`, in a group or in a scope, if another
  step ended while it failed. The Server gave a workflow task before the retry was due, and the worker kept that task until its lease was over. Now the worker says that the
  workflow waits, and the retry runs when it's due.
- **If the Server refuses to start a local activity for another reason, the waiting run says so.** Before, the worker kept the workflow task without a word until its lease was over.
- **If the name or an option of a local activity isn't UTF-8, the waiting run says so.** In a cancellation scope, or with a `cancellation_policy`, the run stood still
  without a recorded reason. It now has `payload_encode_failed`, as for any other step. For a name or an option, that reason now names the field, for example `queue`.
- **An error whose class name isn't UTF-8 is reported.** Before, no report of it reached the Server, so its activity ran until its time limit, and a workflow never ended.
- **An activity runs if the Server's answer to its start was lost.** If the worker or the connection stood still for ten seconds just then, the worker no longer asked again.
  The Server had started the activity, but nobody ran it until its lease ended after five minutes. With `max_attempts` 1, the activity failed then, although it had never run.
  Now the worker asks until the Server answers.

## [3.79.0] - 2027-01-01

### Changed

- **If a condition lost its race in `select()`, `await()` on its handle is always a new wait** (#1022). Its `timeout` starts again, and if the condition is true by
  then, the workflow goes on at once. Before, `await()` returned `false` if the first time limit had passed, even if the condition was true by then.
- If an activity is cancelled just before it begins, the worker doesn't run it and says so at the level `info`. Before, this
  ordinary case was a warning (`worker.activity_delivery_abandoned`).

### Fixed

- **`replayNow()` always has a time in the workflow's own code** (#1024, #1031). It's the time when the last wait ended. Before, it threw `ReplayClockUnavailable` after an
  activity that had sent a heartbeat or had been tried again, after an update that arrived during a step, after `await()` on a handle from `select()`, in a cancellation
  scope, in the cleanup after a cancellation, and after everything that doesn't wait, such as `sideEffect()` or a local activity. A loop with a deadline failed there.
- **An uncaught `ReplayClockUnavailable` no longer ends the run** (#1024). The workflow task fails and says why, and the run goes on once the code is corrected.
  It now only comes in wait conditions, queries and updates.
- **`replayNow()` stays the same in every replay and never goes back** (#1031). If the workflow awaited a child that was cancelled with its scope, the time changed once
  the child had ended, so code that decided by it no longer matched its history. After a condition that was true at once, it could be earlier than before.
- **A run no longer stands still after `await()` on a condition from `select()`** (#1022). It happened if the condition had lost and its time limit passed just
  while the worker started the new wait, and if the condition had won in the same workflow task. The run then failed every task with
  `History contains condition_wait at step …`.
- **A run no longer stands still at a condition in a group or a race inside `cancellationShield()`** (#1032). It happened if the scope around the shield had been
  cancelled: the condition was never checked again, although its signals were there. A `waitCondition()` by itself worked.
- **A run no longer stands still in the cleanup of a cancelled scope inside another cancelled one** (#1033). It happened if the workflow waited in the inner scope for a step
  of the outer one. The cleanup's steps then belonged to the inner scope, and the Server refused them at every attempt.
- **The worker frees a waiting workflow completely, before it does anything else** (#1019). If an object kept its own generator and the workflow waited between
  two of its items, PHP ran the generator's `finally` block at any later moment. If the block failed, an activity of another run failed with it and ran
  twice. Two such objects could even crash the worker.
- **A cleanup that catches every error around `remaining()` no longer takes another way** (#1031). After an activity of the cleanup, the worker asked for the time before
  the Server had given one.
- **A replay test also works if the workflow reads `replayNow()` before its first step** (#1027). Before, `replayPortableHistory()` threw `ReplayClockUnavailable`
  there.
- If a `finally` block uses a value that the workflow still waits for, PHP's warning about it no longer reaches your log when the worker frees the waiting
  workflow. It still does if the workflow itself gets there.

## [3.78.0] - 2027-01-01

This version needs Server 3.84.0. Update both together.

### Changed

- **With payload protection, the Server also learns why a run waits** (durable-workflow/.github#1095). If workflow code no longer fits its history, or the worker
  can't read a recorded value, `task_attention` now names the step, its kind, and the activity or signal. Before, it had one fixed sentence. The
  messages of your own exceptions still stay in the worker, and so do all values and the keys of maps.
- If a memo changed in a replay, the message names the step. Before, it had both complete memos as base64.
- **`Client::failWorkflowTask()` needs a failure type and a reason.** If you wrote a worker of your own on it, pass `workflow_task_failure` for an ordinary error.
  Its arguments `selectionChildAwait` and `cancellationPoint` are gone: they belong to a task without commands, and `completeWorkflowTask()` takes them.

### Fixed

- **An activity could run twice, or a worker could end, because of another run** (#1013). If a workflow waits inside a `try`, PHP also runs its `finally` block
  when the worker frees that workflow. A value that the block uses may not be there yet, as in
  `try { $booking = $context->activity('book'); } finally { $booking->release(); }`. PHP threw the block's error wherever the worker was at that moment: in an
  activity of another run, which failed and ran again, or between two tasks, where the worker left a task or ended. Now such an error is dropped. It counts
  only when the workflow itself gets there.
  One form isn't covered: if an object keeps its own generator and the workflow waits between two of its items, the generator's `finally` block can still fail
  in another run's activity, which then runs twice (#1019). The next version covers it.
- **A worker's memory no longer grows with the number of finished runs** (#1012). If a workflow took a step in a `finally` block while an error was on
  its way out, or a cancellation left a scope, the worker could keep the history of that run for good. Over random programs, that was about 65 KB for each.
- **A run no longer stands still if a scope is cancelled and then a scope inside it,** before a worker has delivered the first cancellation (#1014). If a step
  ended between the two, the worker chose a place for the outer cancellation that the workflow had already passed. A run whose history has that place stays
  where it is: terminate it and start it again.
- **A run no longer stands still if its cancellation comes at a condition right after a shield** (#1015). In the shield, the workflow awaited a condition that
  had lost a race and whose wait had ended, as in `cancellationShield(fn () => $late->await())` and then `waitCondition(...)`. This happened every time, with
  the cancellation of a run or of a scope. Such a run goes on by itself once the worker is updated.
- **An ordinary error of a workflow task no longer counts as a replay error.** Without a reason, the Server searched the message for words such as
  `InvalidArgument`, and then waited up to five minutes before the next try. The worker now always sends a reason, `workflow_task_failure` if there is no other.
- **A start input that the worker can't read has the reason `payload_type_mismatch`,** like a recorded value (durable-workflow/server#2372): the codec, the bytes
  or the key don't fit. The run goes on by itself once a worker can read it.
- Messages and guides no longer say that a run waits for a repair after you have corrected its code. The Server keeps trying, and a repair only makes it
  try at once.

## [3.77.0] - 2027-01-01

This version needs Server 3.84.0. Update both together.

### Added

- `UpdateFailed::$failureType` is the type of the error in the update's handler or validator, for example `DomainException` (durable-workflow/server#2342).

### Changed

- **With external payload storage, large values also reach another run** (durable-workflow/server#2341): the arguments of a child workflow, of
  `continueAsNew()` and of a signal to another workflow. Before, they were limited to 2 MiB, also with storage.
- **A replay test finds a workflow that ends in another way** (#941). `Replayer` now also fails when a run that completed, failed or continued as new in the
  history has another result now, fails with an error of another class, doesn't end, or takes a new step just before its end. Before, such a test passed.
  A change that `getVersion()` guards is no new step.

### Fixed

- **A local activity no longer runs again and again behind a step that the Server refuses** (durable-workflow/.github#1089), such as a search attribute that
  is too long. The worker now sends such steps before it runs the local activity. That costs two requests if there are any. Side effects, versions and other
  local activities in front of it cost none.
- **If the Server refuses a local activity in a group or a scope or with a `cancellation_policy`, or a step in front of it, the workflow task fails with the
  reason.** Before, the run waited for the end of the task's lease and showed nothing.
- **A search attribute goes to the Server exactly as you write it.** The SDK cut the spaces off a text that was too long with them, and off a date, and made
  an empty text for a number `null`. Use `null` to remove an attribute.
- **`upsertSearchAttributes()` no longer throws for a name, a type or a value that the Server doesn't take.** An uncaught error ended the run. Now the run
  waits, names the reason under `task_attention`, and goes on with corrected code. You can also declare the types of only some attributes.
- An enum as a search attribute can be replayed. The Server recorded its text, and the next replay found another value.

### Removed

- `payloadReference` of `WorkflowStreamAppendItem` and `WorkflowStreamItem` (durable-workflow/server#2341). Server 3.84.0 refuses the field, and a workflow that
  set it would stand still. Put a reference of your own into the item's `payload`. In the constructor of `WorkflowStreamAppendItem`, `itemType` is now the
  second argument, and `payload` has no default any more.
- The low-level client methods no longer accept an `external_storage` envelope, a reference to a value in storage of your own. The Server refuses it in every
  request, so a workflow task with one could never complete. For large values, set up external payload storage in the Server.
- `Client::deregisterWorkerRegistration()` without the token of the registration. The client remembers the token of a worker that it runs. For any other
  worker, pass the one that its registration returned.
- `ActivityFailed::SERVER_LEASE_LOST_TYPE`. Every Server that this SDK works with records the reason, and `leaseLossReason()` returns it.

## [3.76.0] - 2026-12-31

### Fixed

- **Steps that are only too much together no longer end the run** (durable-workflow/.github#1061). All steps of one workflow task may have 32 MiB and write
  5,000 history events by default. Above that, only the workflow task fails now, with the size and the limit, and the run goes on with corrected code. A
  local activity that already ran doesn't run again.
- **A step that was open when its scope was cancelled ends with `WorkflowCancelled`,** whatever kind of step it is and wherever the workflow awaits it
  (#940). An activity gave `ActivityFailed` and a child workflow `ChildWorkflowFailed`, so a cleanup that catches `WorkflowCancelled` was skipped. A step
  with the policy `abandon` was even waited for until it ended. A step that ended before the cancellation keeps its own result or error.
- **In a cancelled scope, the workflow goes on where it has nothing to wait for** (durable-workflow/.github#984): a condition that is already true, a signal
  that is already there, and a child workflow that has ended. Before, these gave the cancellation again.
- **The run's own cancellation isn't lost when the workflow awaits a step of a cancelled scope in a shield.** It now arrives at the next step after the
  shield, so a cleanup after that needs its own shield. Before, the workflow could go on waiting until the Server ended the run after its cleanup time.

### Removed

- The exceptions `WorkflowTaskCompletionTooLarge` and `WorkflowTaskHistoryLimitExceeded`. `Client` throws a `ServerException` with the same `status`,
  `reason` and `details`.

## [3.75.0] - 2026-12-31

### Changed

- **A cancellation now reaches the workflow between two local activities,** within about a second (#987). Before, with default settings, all local
  activities of the workflow task still ran, and the run could end as `completed`.
- **Queries and update validators read a run's history by pages, as workflow tasks do** (durable-workflow/server#2345). A worker that still has the run
  in memory reads only what is new.

### Fixed

- **A worker that lost its workflow task starts no other local activity of it** (#987). With default settings it went on, so steps ran twice that didn't
  have to. The same goes for a run that was terminated.
- **Many short local activities run faster with `activityProcesses: true`.** The worker renews the lease of the workflow task at most once a second
  between them, instead of six times for each.
- **A worker never answers from a part of the history.** If a page is missing or the history has a gap, the task fails, and the message says what is
  missing.
- **The history that a workflow task replays has a fixed end,** also if the run goes on while the worker reads the pages.
- **A run with many large structured results no longer stands still** (#985). Each workflow task reads all recorded results again. With 100 results of
  1.7 MB, a task took longer than its lease from result 73 on, so the run never went on.
- **Less memory for large values.** A replay reads a result when the workflow gets it and doesn't keep it.
- **The result of a race that a group of child workflows wins is right** when a member before the group, such as a timer, is still open. `result()` gave
  `['two', null]` instead of `['one', 'two']`.
- **A map key that isn't valid UTF-8 is refused when it's written**, as a text value is. No SDK could read it back.
- **The worker says when a workflow task took longer than its lease**, with a warning `worker.claim_aborted` and the reason `lease_expired`.

### Removed

- `AvroPayloadCodec::parseSchema()`, and `apache/avro` as a dependency: the SDK reads and writes its one payload schema itself. If your application uses
  Apache Avro directly, require the package in its own `composer.json`.
- 32-bit PHP: Composer now refuses it. A payload's integers have 64 bits, so they never fit there.

## [3.74.0] - 2026-12-31

### Removed

- **Staged workflow patches, logical turns and SDK behavior flags** (durable-workflow/.github#1043). With staged patches, a run could stop for good, and
  `patched()` could return `false` without a word.
  - **What to do:** take `supportedPatchIds` out of your worker, or `supported_patch_ids` out of the Laravel or Symfony configuration.
  - **Instead:** `patched()`, `deprecatePatch()` and `getVersion()` work without any option. To change the code of a workflow, stop the old workers first
    and then start the new ones.
  - The methods of `Client` that served these features and the exception `UnsupportedSdkBehaviorFlag` are gone, too.

### Changed

- **A workflow has to declare the signals that it reads** (durable-workflow/.github#986). The Server accepts any other signal only for a run
  that started before a worker was there, so a run could wait forever, without a word. Now the workflow task fails with `undeclared_signal`, and the
  message names the signal. Declare it with a `#[Signal]` method or `declareSignal()` and deploy the worker again; then the run goes on.

### Fixed

- **One signal with wrong arguments no longer stops a run** (durable-workflow/server#2331). The worker opens each new signal and checks it against its
  declaration before the workflow goes on. If it doesn't fit, the Server withdraws it, the worker logs `worker.signal_rejected`, and the run goes on.
- **A local activity no longer runs again on each new try when its workflow task fails after it** (durable-workflow/.github#1052). The worker records it
  before it reports the failure.
- **A value that no payload can hold no longer ends the run** (durable-workflow/.github#1052). Now only the workflow task fails, with
  `payload_encode_failed` and the name of the step, and the run goes on with corrected code. A workflow can't catch this error any more. It holds for
  an argument, a memo, the result of a side effect, a stream item, a service call and the workflow's own result.
- **A run no longer stands still for good after a signal to another workflow with a very deeply nested argument** (durable-workflow/.github#1058). The
  worker sent it and then couldn't read it back from history. Now the encoder keeps the decoder's limits: a value nested more than 1,024 levels deep,
  or with more than 1,048,576 values, is one that no payload can hold.
- **An activity whose result can't be encoded is no longer retried, and the workflow gets the error,** as an `ActivityFailed` with the type
  `ActivityCodecError` (durable-workflow/.github#1058).
- **`heartbeat()` throws `ActivityCodecError` if its details can't be encoded or nest more than 16 levels deep, and an activity that doesn't catch it
  fails for good**
  (durable-workflow/.github#1058). Before, it was retried without end, or a closure was recorded as an empty object.
- **`heartbeat()` also throws it if the Server refuses the details, for example because they are too large.** Before, the activity was retried without end,
  and with `activityProcesses` the run waited, because the activity never got the error.
- **An activity whose result is too large fails once, with `ActivityResultTooLarge`, also without external payload storage** (durable-workflow/.github#1060).
  Before, the worker repeated the report without end and the run stood still, and a local activity ran again and again. The message names the size and
  the limit, and what to do.
- **Local activities that are only too large together no longer run again and again.** The worker records them in between and goes on.
- **A large value no longer makes local activities run again while the external payload storage is away** (durable-workflow/.github#1060). The worker records
  it before the next local activity runs, and stores the large arguments of a local activity before that one runs.
- **Many small local activities in one workflow task no longer end the run** (durable-workflow/.github#1061). The Server takes 5,000 history events at
  once, and each local activity writes at least three. The worker now records them in between, whenever 1,000 events are waiting.
- **Very short local activities keep their workflow task, too.** The worker missed the ones that end at once when it renewed the task's lease. If a task with
  many of them took longer than its lease, the Server gave it to a worker again.
- **The heartbeats of a local activity may have 16 MB together by default.** Before, the run stood still above 1 MB. Above the new limit, `heartbeat()` throws
  `ActivityCodecError`.
- **A local activity no longer fails after 1,000 heartbeats** (durable-workflow/.github#1061). The Server records 1,000 of them. After that, each new one
  replaces the attempt's last.
- **A run no longer fails if the Server refuses to record its steps before a task ends.** Only the workflow task fails.
- **A value is no longer refused because of the storage threshold of a namespace whose storage is switched off.** It's sent inline if it fits.
- **A run no longer stands still if a local activity in a group, in a scope or with a `cancellation_policy` has values above the threshold of the external
  payload storage.** The Server takes no reference there, so the worker sends them inline. A result above 2 MB fails the activity once with
  `ActivityResultTooLarge`, and with larger arguments the workflow task fails with a message that names the limit.
- **A step with a value that is too large, or a workflow's result, fails the workflow task with a message that names the size and the limit**
  (durable-workflow/.github#1060). The run goes on with corrected code, and local activities that have run aren't run again.
- **An update whose answer is too large fails, with the type `UpdateResultTooLarge`, and the workflow goes on.** Before, the run stood still. The Server's
  limit for an answer is 256 KB, for a query's answer too.
- **`UpdateFailed` has the message of the failure,** for example the text of the handler's exception. Before, it only said "Server returned HTTP 422".
- **A query's answer may use that limit in full.** Before, the worker sent a second, readable copy that counted too. The Server makes that copy itself.
- **A client call with a value that is too large fails with status 413 instead of 503,** because trying it again doesn't help.
- **With external payload storage, runs no longer stand still at the input of a child workflow, at continue-as-new or at a stream item.** The Server takes no
  reference there, so the values go inline.
- **A local activity no longer runs again because the external payload storage is away or full.** If an upload fails, every value that fits goes inline, also above the
  configured threshold, and the run goes on. Only a value that is too large for that waits for the storage.
- **The failure of a local activity whose result can't be encoded says why.** Before, only one in a scope or a group did.
- **A cancellation that arrives just as a local activity in a scope or a group ends no longer fails the workflow task.** The run is cancelled in the
  same task.
- **A cancellation of a scope that an update's handler asks for names its update in history,** so replay no longer has to guess from its place who asked.
  Update the SDK together with the Server.
- **An update that cancels a scope no longer makes tasks fail while the cancellation of another scope waits** for a child or an activity to stop.
  The task goes back to the Server, the worker does other work, and the update is answered after the delivery. Other updates are answered at once.
- **A run that waits for a cancelled activity to stop no longer holds up the worker's other runs.** The worker asks the Server once whether the
  activity has stopped, and gives the task back. Before, it asked for half a second in each task.

## [3.73.0] - 2026-12-30

**Update it together with Server 3.82.0: stop the workers, update the Server, and start the new workers.** If you use `dw server:start-dev`, update `dw`
to 2.48.0, which has this Server.

### Changed

- **The SDK needs Server 3.82.0 or later.** With an older one, a worker ends at its start with a message that names both versions.
- **Remove these worker options, because they no longer exist:** `enablePreparedLocalActivities`, `enableActivityContinuation` (`activity_continuation` in
  Laravel and Symfony), `stopOnStaleRegistration`, `enableCompletionPipelining` and `requireQueryTaskAuthority`.
- A run that already has a local activity from an older version may fail its replay as non-deterministic.
- **Local activities in the same group run one after the other,** also with `activityProcesses`.

### Fixed

- **A local activity can run in a group and in a scope with a worker's default settings** (durable-workflow/sdk-php#951). Before, every workflow task
  failed, and with a `cancellation_policy` the run failed. A group can now also have a local activity beside a condition.
- **A run no longer stands still if one of several local activities in a group is tried again** (durable-workflow/sdk-php#951). It happened with
  `activityProcesses` and `enablePreparedLocalActivities`.
- **A cancelled run stops its activity also when that activity keeps the only worker busy** (durable-workflow/server#2300). Before,
  the activity didn't hear of the cancellation. If it ran longer than the cleanup time, the run closed without its cleanup. The worker now says with
  each workflow task where the workflow waits, and the Server delivers the cancellation there. If a signal, an update or the end of a race already
  waits for the workflow, this still takes a second worker.
- **A run no longer stands still if a scope is cancelled while the workflow awaits a race's losing condition** (durable-workflow/sdk-php#946). It
  happened when the race ran in that scope and the workflow awaited the condition after leaving it. Now the `await()` gets the cancellation, as it does
  for a timer or an activity that lost.

## [3.72.0] - 2026-12-30

**Update it together with Server 3.81.0: stop the workers, update the Server, and start the new workers.**

### Changed

- **A cleanup around a cancellation scope runs when the whole run is cancelled, also without a shield** (durable-workflow/.github#904). The run's
  cancellation now arrives where the scope's `WorkflowCancelled` leaves the outermost scope. Before, it interrupted the next step, so the first step of
  the cleanup never started. Code that catches the exception and goes on isn't interrupted any more: ask `$context->isCancellationRequested()` first.
  A run that was cancelled in a scope before the upgrade may fail its replay as non-deterministic.
- **With `enablePreparedLocalActivities`, a local activity or a group in a shield gets its own `shieldParent` scope.** The Server knows a shield only
  from such a scope. Before, cancelling the run stopped the local activity in the shield, and the rest of the cleanup was lost. A run that already has
  a local activity in a shield from an older version may fail its replay as non-deterministic.

### Fixed

- **A run no longer stands still if it's cancelled at the step after an awaited one** (durable-workflow/.github#1036). A workflow that
  started a child with `startChildWorkflow()` or kept the handle of a step that lost a race, awaited it and went on, never got its cancellation
  at the next step and never cleaned up. The replay took the `await()` for the cancelled call. The same goes for a `cancel()` of the step that
  lost, for a second `getVersion()` with the same change ID, and for the cancellation of a scope.
- **The cancellation of a scope arrives at a child that is only started after a shield.** Before, the Server refused the start with
  `operation_scope_cancellation_prepared`, and the run stood still.
- **More cancelled runs that stood still now clean up and end.** Random programs found them. In each, the run or a scope was cancelled:
  - after `cancel()` of the step that had lost a race. The worker repeated the same task until its memory was full.
  - while the workflow awaited, inside a scope, a step or a condition from outside it, such as the loser of a race. The cancellation of the run, or of
    the scope around, now arrives at that `await()`. Before, it waited for the step to end, or got lost.
  - after a scope inside another one was cancelled and left a child behind.
  - after the workflow had awaited a step of a cancelled scope that ended by itself.
  - while the workflow awaited a step of a `shieldParent` scope outside that scope. The step ends first, and the next one gets the cancellation.
  - before a record such as `sideEffect()`, or a condition that became true, in a cancelled scope with an open step.
  - at about the time when the workflow cancelled a scope that it then left with an open step. This also goes for a scope inside
    another one, and for a workflow that awaits the step in a shield or in another scope.
  - after `cancel()` of a timer or an activity that had lost a race and had already ended, while an activity in a shield lost its worker.
    The worker sent the `cancel()` again with every task, and the activity's retry never started.
- **`cancel()` of a child workflow, a group or a condition that lost a `select()` no longer makes the run stand still.** The Server takes the command
  only for an activity or a timer, so the worker repeated the task without end. A child workflow or a group now gets a `LogicException` that says how to
  stop it: in a cancellation scope. A condition that lost is over, so its `cancel()` does nothing.
- **A run no longer ends as cancelled if the workflow only awaits a step that has ended.** This happened if the workflow had left the step's scope
  and another step of the scope was still open, such as a timer that had lost a race.
- **The first cleanup step is no longer lost after an awaited timer.** If the run's cancellation ended a timer that the workflow awaited outside the
  timer's scope, the workflow got `WorkflowCancelled` there, and once more at the first step of its cleanup. Now it gets one, as in every other case.
- **A local activity works in every cleanup and in every shield, also with `enablePreparedLocalActivities`.** With that option, a run stood still
  if a local activity started:
  - in the cleanup without a shield, or in a shield that began after the run was cancelled.
  - together with others in a group, in the cleanup of a cancelled scope.
  - in the cleanup of an inner scope while the cancellation of the scope around it was on its way, or if that cancellation came afterwards.
  - in the cleanup of a scope that the workflow cancelled while it cleaned up after the cancellation of the run.
  - as the step at which the cancellation of a scope arrived, if another scope was cancelled later.
  - in a group in a scope inside a shield, if the cancellation of that scope arrived at the group.
  - in a scope with `shieldParent: true`, after the run was cancelled.
- **A local activity that the Server refuses twice in a row no longer keeps the worker busy.** With `enablePreparedLocalActivities`, the worker asked
  again without a pause and without a message. Now it reports `worker.claim_aborted`, and the task is tried again after a pause.
- **A cleanup in a scope with `shieldParent: true` runs in a cancelled scope.** Before, opening the scope threw the cancellation again.
- **A local activity or a side effect no longer runs twice after a race.** If a condition won a `select()` or ended a group, and another member ended
  during the next local activity, the Server refused the whole task and the activity ran again. Now the end of the condition is recorded first.
- **The cancellation of an outer scope no longer costs a workflow task.** If an inner scope with an open condition had been cancelled before,
  the worker refused the Server's correct answer and repeated the task a few seconds later.
- **The history of a completed run replays although a cancellation came during its last task.** Before, the replay wanted to deliver it.
  The history also replays if the workflow only got the cancellation of a scope, at a step that it awaited outside, and then ended.
- **What a workflow does right before an error is no longer lost.** If nothing caught the error, a memo, a search attribute, a side effect or a
  version from the same workflow task never reached the Server. That includes the last steps of a cleanup, before `throw $cancelled`.
- **A worker no longer misses a stop signal.** One that arrived in the moment between two tasks could be lost, and the worker went on until it was killed.
  PHP itself can still lose one while an exception is thrown. PHP 8.4.27 and 8.5.12 fixed that.
- **A cleanup is no longer lost if an activity stops just as the worker gives up asking for it.** The worker asks for up to 5 seconds whether an
  activity of a cancelled scope has stopped. If the last answer said yes but came too late, the worker left the run, and nothing woke it until the
  cleanup time was over.
- **A worker does other work while an activity of a cancelled scope stops.** Before, it asked for up to 5 seconds whether the activity had stopped, and
  did nothing else. If many runs were cancelled at once with few workers, their cleanups waited for each other.
- **An update that arrives while an activity of a cancelled scope stops no longer makes workflow tasks fail.** If the activity took longer than 5 seconds,
  the worker reported `operation_cancellation_delivery_reserved` and tried again until the activity had stopped.
- **One worker can serve many open runs with PHP's default `memory_limit`.** It keeps the histories of up to 100 recent runs, whatever they need. With
  128 MB, 60 runs whose activities send many heartbeats were too much: PHP ended the worker. Now the oldest histories go as soon as half of the limit is in
  use. The worker also frees large histories of finished tasks at once.
- **A signal that is declared without a signature takes any arguments,** as in `declareSignal('orders.process', 'approve')`. The worker told the
  Server that it has no parameters, and Server 3.81.0 would refuse every argument with `invalid_signal_arguments`.
- **An activity runs although its reservation is short.** The worker dropped it without asking the Server if the poll had been open for longer than
  the reservation lasts, or if the reservation had less than 2 seconds left, as in a cleanup of 5 seconds.
- **A worker that stood still for long goes on.** It ended with `poll_cached_task_expired` if the Server had given its task to another worker meanwhile.

### Known limitations

- **Leave logical turns off in the Server** (`DW_WORKFLOW_TURN_ENROLLMENT`, off by default). With them (#934):
  - a cancelled workflow can stand still.
  - `getVersion()` or `patched()` right after `startChildWorkflow()` can take the old path for new code, and records no marker.

## [3.71.1] - 2026-12-26

**This release works with Server 3.77.1 or later. Upgrade to Server 3.80.0 first,** because the fix needs it. Then replace the workers, one by one.

### Fixed

- **A run no longer stands still if it's cancelled at a settled group of which a member has failed** (durable-workflow/server#2252). With
  `failurePolicy: 'settle'`, the workflow still waits for the other members then, but the worker took the group as ended and never asked for
  the cancellation. The same goes for the cancellation of a scope.

## [3.71.0] - 2026-12-25

**This release works with Server 3.77.1 or later. Upgrade to Server 3.79.0 first,** because some of the fixes need it.

**How to upgrade from 3.70.0,** in this order:

1. **Let runs that began before 3.70.0 end** with your present workers, or terminate them and start them again. This release no longer
   supports them, see "Removed" below. Runs that began with 3.70.0 go on.
2. **Look for these things in your code** and change them in the same deployment:
   - **A child workflow that should keep running when its parent is cancelled** now needs `'cancellation_policy' => 'abandon'`.
     Without a policy, it's cancelled too. The same goes for a child that was only started in a scope that is cancelled later.
   - **A workflow that asks for a staged patch** with `patched()` needs the patch ID in the worker's `supportedPatchIds`. In Laravel
     and Symfony, that's the new setting `worker.supported_patch_ids`. Otherwise its runs wait at that line until you list it.
3. **Give a stopping worker enough time.** It now finishes the local activities of its workflow task first. The time that your
   supervisor waits before it kills the process has to be longer than they take, or than `shutdownTimeoutSeconds`.
4. **Upgrade the Server** to 3.79.0. The present workers go on with it.
5. **Replace the workers,** one by one as always. Runs that stand still because of one of the errors below then go on, unless it says otherwise.
   Two rare kinds of runs need care:
   - **A run that is cleaning up after its time limit,** if its workflow catches `WorkflowTimeoutCleanupRequested` around a cancellation
     scope and also runs steps after the time limit in a `catch (WorkflowCancelled)` or a `finally` elsewhere. Let such cleanups end
     before you replace the worker, which takes at most the run's `timeoutCleanupSeconds`. Otherwise the run stands still with
     `NonDeterministicWorkflow`, **the rest of its cleanup doesn't run**, and it closes with the cleanup `expired`.
   - **A run that cancelled one of its own scopes,** or an outer scope after an inner one. If a worker with 3.70.0 gets it back in the
     middle of the cleanup, its task can fail there. It goes on as soon as a new worker has it again.

### Added

- **A local activity can run in the cleanup of a cancelled scope** (durable-workflow/server#2054), in `cancellationShield()`. Until now, the
  run stopped there with `cancellation_scope_local_activity_not_supported`. If the worker dies before the result is recorded, the
  activity runs again, so give a refund an idempotency key.
- **A worker that runs out of memory says in which task** (#882). PHP ends the process then, and its own message names no run. The
  worker's last log line is now `worker.out_of_memory` with the workflow ID, the run ID, the task and the `memory_limit`.

### Changed

- **A child workflow without a `cancellation_policy` is cancelled like an activity** (durable-workflow/.github#1002): when the parent is
  cancelled while it waits for the child, when `all()` cancels the remaining steps, and when the scope of the child is cancelled.
  Before, it ran on. Children that are already running keep the policy they started with. A child that an open run starts after the
  upgrade gets the new one.
- **Cancelling a scope also stops the steps that are still open in it after its body has ended** (#920), for example a child workflow that
  was only started, or an activity that lost a race. The same happens when the whole run is cancelled. Until now, they ran on. The workflow
  gets no exception. **If a child has to outlive its scope, start it with `'cancellation_policy' => 'abandon'`.**
- **`wait_cancellation_completed` holds the workflow wherever it stands** (#920), also when it goes on outside the scope, until the child has
  ended. If the workflow shouldn't wait, use `try_cancel`.
- **A staged patch that the worker doesn't list stops the task, and the message names it** (durable-workflow/.github#989). Until now, the run
  silently took the old branch, and nothing said why the patch couldn't be activated. The run now waits for a worker that lists the patch.
  A run that has already passed the line goes on as before.
- **The Composer package is about half the size.** It holds the source, the resources, the short examples, the SDK reference and
  this changelog. Tests, scripts, the website and the Laravel example application stay in the repository.

### Fixed

**Steps that ran more than once, or were lost**

- **An activity that ends in the last second of its time keeps its result** (#924). The time can be its own limit, such as `start_to_close`, or
  the cleanup time of its cancelled run. The worker could give the activity up just before the end, with `activity_maintenance_unavailable`
  or "The request time budget expired", so **a refund that was paid could be missing in the run.** The worker also no longer gives up an
  activity because its helper process takes more than 5 seconds to answer, as long as the lease lasts.
- **A local activity of more than 10 seconds in the cleanup of a cancelled run was begun again and again** (#922), by one worker after the
  other, until the cleanup time was over. So **a refund could be paid several times.** The Server leases the task of a cancelled run for
  10 seconds, up to and including 3.78.0, and the worker renewed it too late. It now renews it every 3 seconds. The same could happen in every
  run if the Server's `DW_WORKFLOW_TASK_TIMEOUT` is 10 or less. With an earlier version of this SDK, set `activityProcesses: true`, or
  use `activity()` instead of `localActivity()` there.
- **A worker that is stopped during a local activity no longer runs the activity twice or makes the run fail.** After SIGTERM, for example in
  a deployment, the worker could give its task away at a heartbeat, or, with `activityProcesses: true`, end the activity in the middle.
  Another worker then ran it again from the start, so **a card could be charged twice.** Or it recorded the local activity as cancelled, and
  the workflow failed. A stopping worker now finishes the local activities of its workflow task, as it does with ordinary activities. If
  `shutdownTimeoutSeconds` is over or a second signal comes, another worker runs the local activity again, also without a retry policy.
  Without `activityProcesses`, the worker can end only between two local activities or at a heartbeat.

**Runs that stood still**

- **The cancellation of a scope arrived late** (durable-workflow/server#2054). If the workers or the Server were away for longer than the
  scope's cleanup time, the worker never delivered the cancellation, and the run waited forever. With Server 3.79.0, the cleanup time
  begins when the scope learns of its cancellation, and `deadline()` and `remaining()` tell its real end. With an earlier Server, such runs
  still wait, and the worker's log says that the scope's cleanup time is over.
- **A scope was cancelled after a scope inside it had its own cancellation** (#912), for example because the workflow cancelled the inner one
  and went on. Each scope now keeps the cancellation that reached it first. The outer scope's cancellation arrives in the outer scope and leaves
  the inner one alone, also while the inner one still waits for an activity to stop.
- **An update cancelled a scope** while a scope inside it was cancelled and still waited for an activity to stop. Now the inner scope's
  cancellation is delivered first, then the update gets its answer.
- **A cancellation after `startChildWorkflow()`** arrived in that call, which had returned long before, and not where the workflow waits. A
  `catch` around the later wait never ran, and a child was cancelled although the workflow didn't wait for it. If the cleanup ran a step,
  the run stood still with `NonDeterministicWorkflow`. **Such a run stays so: terminate it.** In a cancelled scope, a started child is
  cancelled with the scope, unless its policy is `abandon`.
- **A worker with `supportedPatchIds` ran a workflow with cancellation scopes.** If the Server recorded the run in logical turns, which it does
  with `DW_WORKFLOW_TURN_ENROLLMENT`, each new scope failed its workflow task once. A cancellation never arrived in a scope: the task
  failed again and again with `workflow_task_turns_required`, and the run couldn't be cancelled either.
- **A prepared local activity ran in the cleanup of a scope** (`enablePreparedLocalActivities`, durable-workflow/server#2054). If the scope's
  cleanup time was shorter than the lease of the workflow task, which it is with the defaults, the worker left the activity when it renewed
  the lease. The run then failed or stood still. With Server 3.79.0, the cleanup time doesn't limit the activity at all. With an earlier
  Server, the activity times out at the end of the cleanup time.
- **The `retry_policy` of a child workflow had a number as text or as `2.0`** (durable-workflow/.github#989). The Server refused the step
  again and again. Such numbers now work, as they do for an activity since 3.70.0.

**Cleanups**

- **`WorkflowTimeoutCleanupRequested` also arrives in a cancellation scope** when the time limit of the run is reached. It was a plain
  `WorkflowCancelled`, so a `catch (WorkflowTimeoutCleanupRequested)` around a scope never ran. The exception extends `WorkflowCancelled`, and
  its context has `isTimeout()` in a scope too.
- **A run says correctly whether its cleanup finished** (durable-workflow/.github#985):
  - If the time limit was reached while the workflow waited in a cancellation scope, a finished cleanup was recorded as `failed`. It's
    `completed` now.
  - If a cancelled run gave up on its cleanup by cancelling a scope of its own, and ended with that, the cleanup was recorded as `completed`.
    It's `failed` now, as after a time limit.

**Values**

- **A map in the details of a heartbeat comes back as a map** (#884). An `AvroMapValue` arrived in the next attempt as
  `['pairs' => …]`. It's now an `AvroMapValue` again if it's empty or has the keys 0, 1 and so on, and an array otherwise.

**The worker's log**

- **An ordinary end of a run is no error.** These are `info` now: a run that is cancelled while it waits in a scope (was `error`), and, with
  `activityProcesses: true`, an activity whose run is cancelled or terminated (was `warning`). If the time limit of a run passes during an
  activity, the warning says so. It said "The original activity lease is unavailable".
- **An activity that needs more than 5 seconds to stop is no error either** (durable-workflow/server#2054). If it was started in a cancelled scope
  with `wait_cancellation_completed`, the worker logged `worker.handler_failed`, "The Server didn't answer in time", and failed the workflow
  task. Now it leaves the task with the note `worker.cancellation_scope_delivery_waiting`, and the run goes on when the activity has stopped.

### Removed

- **Runs that began before Server 3.77.1 and PHP SDK 3.70.0 are no longer supported** (#879). Many go on all the same, but nothing tests that any
  more. These don't:
  - **A run that has waited for a message of a stream,** one that a signal left waiting because the condition was still false, and one that
    reached a condition that was already true. It stops with `NonDeterministicWorkflow`. Go back to 3.70.0, and it goes on where it was.
  - **A run that is being cancelled during the upgrade.** It can get the cancellation at the wait before the step where it stands.
- A condition or a `select()` that is decided at once, added to the code of an open run, now stops the run with
  `NonDeterministicWorkflow`, as any other added step does. Until now, the replay took it for one that PHP SDK 3.69 had left out of
  the history. Use `patched()` or `getVersion()` for such a change.
- Portable histories that Server 3.76 or earlier exported are refused with "Portable history checksum verification failed" if they
  hold an empty map or a map with the keys 0, 1 and so on.

## [3.70.0] - 2026-12-24

**This release needs Server 3.77.1 or later. Upgrade the Server and all workers together.**

- **How to upgrade:** stop all workers, upgrade the Server to 3.77.1, and start the workers with this SDK. Server 3.77.1
  refuses workers with an earlier SDK, and this SDK doesn't start with an earlier Server. The
  worker then ends with "This SDK needs Durable Workflow Server 3.77.0 or later", and the version that it found.
  Use 3.77.1 all the same: Server 3.77.0 was never published.
- **Workflows that are running** wait meanwhile and go on where they were. Runs from Server 3.76 with PHP SDK 3.69 are tested.
  Two rare forms don't. Let such runs finish before the upgrade, or terminate them and start them again:
  - **A workflow waits until one of two signals is there, then looks which one.** If the other signal arrives as well before the
    next step has ended, PHP SDK 3.69 can change its choice, because it also shows later signals during a replay (#875).
    This release stays with the first choice. If a later wait doesn't fit that, the run stops with an error that
    names the wait. If all waits fit, nothing can notice it, and **the run can go on with a wrong value**.
  - A `select()` was decided at once by the workflow's own data, and the run is being cancelled during the upgrade. If the run
    has had no signal, no update and no wait for a condition so far, it stands still until its cleanup time is over.
- **`cancel()` now lets the workflow clean up.** To close a run at once, as `cancel()` did until now, use `terminate()`.
  A run with more than 10,000 history events still closes at once, without a cleanup. Let long workflows continue as new
  before that. The answer shows it: its `outcome` is `cancelled` instead of `cancellation_requested`.
- **Activities without a retry policy are now tried until they succeed**, with waits of 1, 2, 4 and up to 100 seconds. That's
  how Server 3.77.1 treats every SDK. Until now, they had one attempt. Check your activities before the upgrade:
  - An error that trying again can't fix, such as a declined card, has to be reported with `ActivityFailure::nonRetryable()`.
    Otherwise the workflow doesn't get to its `catch` block, and a saga undoes nothing.
  - A step that must not run twice needs `'retry_policy' => ['max_attempts' => 1]`.
  - A policy without `backoff_seconds` now waits too. `'backoff_seconds' => []` tries again at once.
  - An activity that is open during the upgrade keeps its policy, and local activities keep one attempt.
- **Very large answers need memory.** The Server accepts up to 33.5 MB from one workflow task and fails the run above that. With
  PHP's usual `memory_limit` of 128 MB, a worker runs out of memory from about 20 MB on, as with PHP SDK 3.69. PHP then ends it
  with "Allowed memory size … exhausted" (#882). At about 36 MB, PHP SDK 3.69 could still report the failure.
- **What it brings:** a cancelled workflow cleans up on every worker, without a setting, wherever it waits. A
  condition ends its wait once, at a time that doesn't change. All signals and updates that have arrived
  come with one task, in the order in which they arrived.

### Removed

These public names are gone. Most of them asked whether the Server can do something. Server 3.77.1 can do all of it.

| Gone | Instead |
| --- | --- |
| `ServerCapabilityUnavailable`, `TaskDeliveryUncertain` | Nothing throws them any more. Catch `ServerException`. |
| `ClusterInfo::supportsCommandRequestKeys()`, `supportsSignalWithStart()`, `supportsTaskQueueActivityDispatchPause()`, `supportsWorkflowStreamDirectives()`, `supportsWorkflowTaskAttentionFilter()`, `supportsWorkflowVersionUsage()`, and the constants for them | Leave the check out. |
| `Version::supportsCooperativeCancellation()`, `supportsDurableSelection()`, `supportsMessageStreams()`, and the constants of `Version` for minimum protocols | Leave the check out. |
| `Client`: the parameter `workerProtocolVersion` | Leave it out. There is one worker protocol. |
| `Client::supportsContinueAsNewTargetBuild()`, `claimedTaskReadyAgeAvailable()`, `observabilityContextAvailable()`, `WORKFLOW_STREAM_DIRECTIVES_UNAVAILABLE` | Leave the check out. |
| `Client::activityContinuationHistory()` | The worker reads this history itself. |
| `requestCancellation()` and `requestSelectedRunCancellation()` of the handles, `Client::requestWorkflowCancellation()` | `cancel()`, `cancelSelectedRun()`, `cancelWorkflow()` with the same arguments. In `cancelWorkflow()`, the cleanup time comes last, after the run ID. |
| `ParentClosePolicy::RequestCancel`, `'request_cancel'` | `ParentClosePolicy::RequestCancellation`. The child cleans up first. Open runs go on when you change it. |
| `$withCleanup` of `assertCancellationRequested()` in the test fakes | `assertCancellationRequested()` for `cancel()`, `assertTerminated()` for `terminate()`. |
| `Worker`: the parameter `enableCooperativeCancellation`; in Laravel `worker.cooperative_cancellation` and `DURABLE_WORKFLOW_COOPERATIVE_CANCELLATION`, in Symfony `worker.cooperative_cancellation` | Leave it out: every worker lets a workflow clean up. To run each activity in its own process, as this setting also did, use `activityProcesses: true`, `DURABLE_WORKFLOW_ACTIVITY_PROCESSES` or `worker.activity_processes`. |
| `Worker`: the parameter `enableCancellationScopes` | Leave it out. Scopes always work. |
| `Worker`: the parameter `parallelGroupPolicies` | Leave it out. `all()` takes every `failurePolicy`. |
| `CancellationScopeCapability`, and the parameters of `Replayer::replay()` for it | Leave them out. A replay runs scopes. |
| `ExecutionTelemetry::task()`, `TraceCarrier::supported()` | The worker opens the span of a task itself. In your own code, use `ExecutionTelemetry::activity()`. |
| `WorkflowTaskInterceptorContext::$updateId` | `$updateIds`: a task can carry several updates. |
| `$observabilitySupported` of the interceptor contexts | Leave the check out. |

In `composer.json`, `extra.durable-workflow.minimum-server-version` replaces `supported-server-versions` and
`supported-server-release-baselines`.

### Changed

- `cancel()` asks the workflow to stop, and it cleans up first. It takes an optional time limit for that, 10 minutes by
  default, and returns the Server's answer. An application's own `CancellableWorkflowHandle` or
  `LaravelWorkflowOperationsInterface` has to follow: both have the new `cancel()`, and `terminate()`.
- Every worker delivers a cancellation to its workflow and runs cancellation scopes. That needs neither `pcntl` nor a
  process of its own for each activity. An activity still learns of the cancellation at its next heartbeat.
- The Laravel client, its facade and the test fakes have `terminate()`.
- A member of `select()` that is decided when the race begins wins at once, and nothing else starts. If you
  race a payment against an approval that is already there, the payment doesn't start.
- After `waitCondition()`, `replayNow()` returns the time when the workflow task began that found the condition
  true. Until now, it kept the time from before the wait.
- `signals()` and `updates()` return what had arrived when the workflow task began, also during a replay.
- A worker answers all updates that have arrived in one task.
- You can change the options of a step while runs are open: timeouts, retry and cancellation policies, the duration of
  a timer, the time limit of a condition, and whether a scope is shielded. A recorded step keeps its recorded options.
  Until now, some of these changes stopped every open run with `NonDeterministicWorkflow`.
- With Server 3.77.1, a worker that stops leaves its worker sessions to the next worker. `WorkerSession::close()` and
  `Client::closeWorkerSession()` end a session for good, unless you give the reason `worker_shutdown`.
- Search attributes keep the spaces at their ends, because Server 3.77.1 records texts as they were sent. Two are sent without
  the spaces: a date, and a text that is over its limit only because of them (2,048 bytes, or 255 for a keyword and a list
  item). An empty text for a number, a date, a yes/no value or a list still removes the attribute.
- `enableActivityContinuation: true` now does the same as leaving it out. Only `false` turns it off.

### Fixed

- **A local activity that takes longer than 60 seconds no longer runs again and again.** Until now, the Server took the
  workflow task back after a minute and gave it out again, so the activity started once more and the run never ended.
  The worker could also stop altogether, with "Worker registration was fenced after its leases were recovered".
  You recognize it by the warning `worker.claim_aborted` with the reason `task_not_leased`, about once a minute for
  the same run. A small PHP process now renews the task while a local activity runs. You don't have to change
  anything, and such runs end after the update. A local activity that sent heartbeats wasn't affected.
- A worker that was silent for more than a minute, for example because its machine was asleep, registers again and
  goes on. Until now, it stopped if the Server had given its workflow task to another worker in the meantime. With
  `stopOnStaleRegistration: true`, it still stops.
- **Two worker processes with the same worker ID no longer stop each other.** Until now, they took the registration from
  each other again and again, until both stopped. Now the process that registered last goes on. The other one finishes the
  activity that it's running and stops with an error that names the ID. Give each process an ID of its own, or leave
  the ID out. Processes that your application forks from one `Worker` then get different IDs too.
- **A run that reads thousands of signals or updates goes on after a restart of its worker.** Until now, `signals()` and
  `updates()` decoded all messages of the name again at each call. A replay of 2,000 signals, read one by one, took
  minutes. That's longer than a workflow task may take, so the run stood still. Now it takes less than a second.
- When the Server answers with an error for a while, the worker repeats the report of a finished step until the step's
  lease is over. Until now, it gave up after about 10 seconds after a 500 or a 503, and the step ran a second time.
- A cancelled run that waits in `select()` or `all()` for a condition or a child workflow can clean up. Until now,
  it closed without its cleanup after the cleanup time (#865). The way through a cancellation scope isn't needed any more.
- A cancellation that arrives while a worker finds a condition true goes to the workflow's next step. Until now, it
  went back to the condition, although the workflow had already continued, and the run closed without its cleanup.
  The same goes for a cancellation that arrives while a local activity runs.
- When the cleanup of a cancelled run fails, everybody can see it. The run has the closed reason `cleanup_failed`, and
  `WorkflowCancelled` names the error, in its message and in the new `$cleanupFailure`. Until now, such a run looked
  like one that had cleaned up.
- With an active staged patch, `patched()` returns `true` after a group, a race, a child workflow, a signal to another
  workflow or a Nexus call too. Until now, it returned `false` there, and the run took the old branch. A run that did
  so stays on the old branch.
- `heartbeat()` throws `ActivityCancelled` when the activity was cancelled, as the docs say. Until now, the activity got an
  error about its lost lease, and the worker logged a warning.
- With each activity in its own process, the result of a local activity is kept when the cancellation arrives just as it ends.
- An error without a message is reported by its type, such as "DomainException was thrown without a message." Until now, the
  Server refused the report. A workflow or an update that threw such an error stood still. An activity ended with another
  error, and with Server 3.77.1 it would start again and again, even after `ActivityFailure::nonRetryable()`.
- An activity or a workflow can throw an anonymous class, such as `new class extends RuntimeException {}`, when the Server uses
  PostgreSQL. Its name has a NUL character, which PostgreSQL doesn't store. Until now, the run stood still and the worker ended.
- Time limits, `max_attempts` and `backoff_seconds` take whole numbers as texts, such as `'60'` from the environment. Server
  3.77.1 takes integers only. A time limit of `60.0` works too, and a fraction is rounded up, as in `sleep()`. Local
  activities and service calls also take `'60'` as a time limit now. Texts such as `'1e3'` or `'0x10'` are refused with the
  name of the option. Until now, the run stood still.

## [3.69.2] - 2026-12-23

**Exported history files with an empty map are accepted.** Since 3.0, the Server computes a wrong checksum for
them, so the SDK refused them, although nobody had changed them.

- **Who is affected:** anyone who replays an exported history with `Replayer::replayPortableHistory()`. It happens
  with the files of every Server from 3.0 to 3.76.0, if they hold an empty map (`{}`), for example in an argument or
  in a memo.
- **How to recognize it:** the error says "Portable history checksum verification failed."
- **What to do:** update the SDK and use the same file again. It needs no new export. Workers and runs aren't
  affected.

### Fixed

- Servers 3.0 to 3.76.0 compute the checksum as if an empty map were `[]`. Server 3.77.1 computes it over the file
  as it is. The SDK accepts both. A changed file still fails (#876).

## [3.69.1] - 2026-12-23

**A condition's time limit in `select()` or `all()` no longer starts again with every signal.**

- **Who is affected:** workflows that call `deferCondition()` with a time limit in `select()` or `all()`, and
  get a signal that leaves the condition false. A limit of two days started again with each such signal, so
  the wait could go on for much longer, or never end. `waitCondition()` on its own always kept its limit.
- **What happens now:** the limit counts from the moment the wait began, whatever arrives.
- **Runs that are open during the upgrade** go on. A wait that 3.69.0 opened keeps the old behavior until it ends.
- **Update all workers of a task queue together.** A worker with 3.69.0 can't continue a wait that 3.69.1 opened. It
  logs `condition_wait_occurrence_mismatch`, and the run waits for a worker with 3.69.1.

### Fixed

- A condition in `select()` or `all()` keeps its time limit after a signal that leaves it false (#873).
- The worker asks for the delivery of a run's cancellation also when a signal has left every condition of an
  `all()`, or the condition behind an `await()`, false. Until now it waited without a word (#865). The Server
  refuses this delivery, so for now, use the way in the guide "Let a cancelled workflow clean up".
- When the Server can't deliver a cancellation, the log says so and what follows from it.

## [3.69.0] - 2026-12-23

**A step that a workflow prepares and forgets is no longer lost without a word.**

- **Who is affected:** workflows that call `deferActivity()`, `deferChildWorkflow()`, `deferTimer()` or
  `deferCondition()` and never pass the result to `all()` or `select()`. The step didn't run, and the
  run completed as if it had.
- **What happens now:** the workflow task fails, and the error names the method, the file and the line.
  The run stays open and goes on when the code is corrected. This also applies to runs that are open
  during the upgrade.
- **What to do:** pass the step to `all()` or `select()`. If you leave it out on purpose, call `cancel()`
  on it. An ordinary `$context->activity(…)` isn't affected: it waits by itself.

### Added

- `StepNeverStarted` names the forgotten steps. `cancel()` on a prepared step leaves it out. Runs that
  already completed this way still replay (#864).
- Code that uses a prepared step as if it were the result, such as `$receipt['id']`, no longer fails the
  run for good. The error names the forgotten step first, and then what PHP reported.
- A run that fails for another reason before it starts a prepared step, such as a failed activity, or that
  was cancelled, ends as before. After a failure, the log names the step in `worker.steps_not_started`.
- PHPStan reports a `defer…()` call whose result is unused.

### Changed

- When the Server isn't running or refuses the token, PHP prints the reason and your own lines for an uncaught
  exception, not 60 lines of stack traces. `getPrevious()` and `getTraceAsString()` still have the rest.

### Fixed

- `await()` on a condition that lost its race in `select()` returns `true` when the condition holds.
  Until now it could wait forever, or return `false` at its time limit, if the condition became true
  while a newer `waitCondition()` was open. Runs that are stuck there go on with the next workflow
  task, for example after a signal (#859).
- A connection that is lost while the worker reads a workflow's history or takes over an activity no
  longer holds the run up until the lease ends, about a minute. The worker sends the request again,
  up to 5 times (#863).
- The console no longer says that a workflow failed when only the connection was lost. When a workflow
  task fails, it names the workflow's type instead of the task's ID.
- The Symfony guide leads from a new project to a completed workflow in five steps.
- The first-workflow guide starts a Server that only your own machine can reach. Until now, others on the
  network could reach it too, and its token is public. If you followed the guide on a shared network, run
  its step 2 again. Your workflows are kept.
- A worker that stops without an answer to a finished activity's result no longer claims that the attempt
  failed. The Server may have recorded the result.

## [3.68.0] - 2026-12-23

**An ordinary restart of the Server no longer ends a worker.**

- **Who is affected:** applications with Guzzle 7, for example Laravel applications whose
  `composer.lock` has `guzzlehttp/guzzle` 7. If the Server or a proxy cut the connection during a
  request, `run()` ended with `cURL error 56: Recv failure: Connection reset by peer`. That
  happened by chance: the worker survived when the connection was refused.
- **Also fixed, whatever the Guzzle version:** `run()` ended when the Server started with an empty
  database, for example after `docker compose down -v`, or when the computer had slept for more
  than a day.
- **What to do:** upgrade the workers. A supervisor started them again before. Without one, such as
  `php artisan durable-workflow:work` in a terminal, the worker was gone.

### Fixed

- With Guzzle 7, the worker tries again after a connection that was reset. With every Guzzle version,
  it also tries again after an answer that breaks off halfway (#861).

### Changed

- `Worker::run()` registers again after `worker_not_registered`, and prints one line about it. That
  also goes for a refusal in the middle of a workflow task: the worker drops the task, and the Server
  hands it out again. If the Server then refuses the worker again, the worker waits longer each time,
  up to a minute. It empties its workflow cache. `stopOnStaleRegistration: true` applies only when the
  worker stood still, not when the Server has no record of it ([.github#954](https://github.com/durable-workflow/.github/issues/954)).
- An activity that is running when the registration disappears finishes, and the worker sends its
  result. If the Server has no record of the activity either, the worker logs
  `worker.activity_unknown` once. With `enableCooperativeCancellation: true`, it stops such an
  activity early.
- `worker.reregistering` has a `message` that the console shows. `worker.reregistered` is now logged
  at the level `info` instead of `warning`.

## [3.67.1] - 2026-12-23

**A workflow no longer gets stuck when it goes on after a race that a condition lost.**

- **Who is affected:** workflows with `select()` in which a timer or a child wins and a
  condition loses. The run stops when a later signal finds the workflow in a `waitCondition()`
  that isn't true yet, or when the workflow opens a cancellation scope after the race. Seen
  with 3.66.1 and 3.67.0; earlier versions most likely have it too.
- **How to recognize it:** the run stays open, and the worker logs `worker.claim_aborted` with
  `condition_wait_resolution_clock_confirmation_required`, or a failed task with
  `Prepared local prefix contains an unsupported retained-claim command`.
- **What to do:** upgrade the workers. Runs that are stuck go on by themselves.

### Fixed

- The worker opens a condition that lost its race again only when a signal has closed it.
  Before, it did so with every task, and the Server refused the task if the workflow was at a
  newer wait or a new scope (#858).
- A run whose lost condition opened again behind later steps can be replayed after it was
  cancelled, or when it has a cancellation scope (#858).
- A new `select()` in the same task as such an opening no longer costs a failed workflow task with
  `selection_sequence_mismatch` (#858).
- PHPUnit and Pest count the checks of `WorkerTestHarness`, `WorkflowClientFake` and the Laravel
  fake, such as `assertWorkflowEmits()`. A test with only such checks is no longer reported as
  risky. If you marked one with `#[DoesNotPerformAssertions]`, remove the attribute.

## [3.67.0] - 2026-12-23

**Replay tests now find a step whose arguments changed.** After a field of a workflow's
input is renamed, an open run reads the field as empty and gives its next activity an
empty value. No replay test noticed.

**A replay test that passed can now fail** with `activity_identity_mismatch`. The message
shows the step, the recorded value and the new one. If you changed the arguments on purpose,
accept it with `acceptChangedArguments: ['charge']`. Running workers behave as before.

### Added

- `Replayer::replay()`, `Replayer::replayPortableHistory()` and `WorkerTestHarness::runWorkflow()`
  compare the arguments of activities, local activities and signals to other workflows with the
  recorded ones. They take `acceptChangedArguments`, a list of activity types and signal names.
  Map order doesn't count, and neither does a field that is null on one side and missing on the
  other, or a whole number that became a float with the same value
  (durable-workflow/.github#879).
- **`changedArguments` on `Worker` for running workers:** `ChangedArguments::Off` (the default), `Warn`,
  which logs a warning, and `Block`, which holds the run until a worker with matching code takes
  it. In Laravel it's `DURABLE_WORKFLOW_CHANGED_ARGUMENTS`, in Symfony `worker.changed_arguments`.
  The messages of a worker name the changed places, never the values.
- `ReplayResult::$argumentsNotCompared` names the steps whose recorded arguments a replay couldn't
  read, for example because they are in external storage.

### Changed

- A replay without a worker reads recorded local activities. Before, it needed an executor for them.
- Changed arguments of a signal to another workflow are compared by the same rules. Before, a number
  that became a float with the same value stopped the run.

### Fixed

- `select()` starts nothing when a signal that the Server has received, but not applied yet, is about
  to decide it. That's the case when `select()` is the first step of a run that was started together
  with the signal, and when a signal arrives just before the race begins. Before, the signal won, but
  the other member had started. The workflow task ends, and the race is decided in the next one.
  ([.github#942](https://github.com/durable-workflow/.github/issues/942))

## [3.66.1] - 2026-12-23

**`select()` no longer misses a signal that arrived before it.**

- **Who is affected:** every version up to 3.66.0 with `select()`. A workflow races a condition
  against a timer or a child, and the signal or update that makes the condition true arrives
  before the race begins, for example during the activity before it. `waitCondition()`, with or
  without a `timeout`, and `all()` were right.
- **How to recognize it:** the workflow reports that the time is up although the signal came in
  time, or it waits for the child. The run's history shows `SignalReceived` before
  `ConditionWaitOpened`, and no `ConditionWaitSatisfied` after it.
- **What to do:** upgrade the workers. A run that already waits in such a `select()` goes on when
  the other member ends. If that never happens, send the signal again. If the condition reads an
  update, send any signal that the workflow declares; another update doesn't wake it.

### Fixed

- A condition that is already true when `select()` begins wins at once, the first in the list if
  there are several. `select()` then starts no other member. Awaiting the handle of such a member
  starts it, and `cancel()` does nothing. A run whose history has the opened race replays as before.
  If `select()` is the first step of a run that was started together with the signal, the signal
  still wins, but the other member starts as well. The workflow sees a signal only after its first task.
  3.67.0 fixes this.
  An update counts once a worker has applied it. An update that's applied after the race began still
  doesn't wake the race ([Server #2133](https://github.com/durable-workflow/server/issues/2133)).
  ([.github#942](https://github.com/durable-workflow/.github/issues/942))

## [3.66.0] - 2026-12-22

**A worker no longer loses an activity's result when the Server restarts at the same time.**

- **Who is affected:** every earlier version. The worker gets SIGTERM, for example in a
  deployment, and the Server is away for a moment just when an activity finishes. Three
  seconds were enough.
- **How to recognize it:** the activity did its work, but the run's history records it as failed,
  or it ran a second time. The worker's process usually ended with exit code 0. A worker with a
  `logger` has logged the event `worker.outcome_unpublished`.
- **What to do:** upgrade the workers. If your supervisor gives the process less than 40 seconds
  after its longest activity, set `shutdownTimeoutSeconds`. Read
  [Graceful shutdown](https://php.durable-workflow.com/operate/graceful-shutdown/).

**A better first install, too.** A worker now says when it's ready and which tasks failed, the
client says why a workflow waits, and one worker process no longer waits up to ten seconds
between two steps.

### Added

- **Messages on the console.** In plain PHP, Laravel and Symfony, a worker prints one line when
  it's ready, with the Server, the task queue and the registered types. It prints one
  line for each failed task, with the error, file and line, and nothing for a task that
  worked. A plain PHP worker with its own `logger` or `diagnosticListener` prints nothing, as
  before. Pass a `Psr\Log\NullLogger` to turn the messages off.
- **Why a workflow waits.** While `result()` waits, the client says after 5 and 30 seconds
  what's missing, for example `no worker on the task queue "orders" runs the workflow type
  "greter" yet; its workers run "greeter"`. The same text is in the error when the client stops
  waiting (durable-workflow/.github#921).
- `WorkflowStillRunning` is thrown when the client stops waiting while the workflow goes on.
  It extends `WorkflowTimedOut`, so existing code goes on working.
- `Client` takes a `logger` for these messages.

### Changed

- The errors for an unreachable Server, a refused token and a workflow ID that's already used
  say what to do. Their class, status and reason are the same as before. If your code
  compares the message text, use the status or the reason instead.
- **A running worker no longer stops at the first refused token.** After a 401 or 403 it goes on
  trying, and stops with an error when one kind of request has been refused for 5 minutes. Set
  `refusedTokenTimeout` to change that time, in Laravel `DURABLE_WORKFLOW_REFUSED_TOKEN_TIMEOUT`;
  0 stops it at once, as before. A worker that's just starting still stops at once
  (durable-workflow/.github#911).
- An idle worker sends about 35 requests per minute instead of 23, heartbeats included.
- `result()` goes on waiting while the Server is away, for example during a restart. It logs one
  warning and asks again until your timeout is over. Before, one read without an answer ended
  the wait, although the workflow went on. If the Server is still away at the end, the error says
  for how long. `updateOutcome()` waits for an update in the same way (durable-workflow/.github#928).
- `result()` looks for the result after 50 milliseconds the first time, and then less often,
  up to the interval you set.
- The first workflow and Laravel guides are new. CI follows them literally.

### Fixed

- A stopping worker gave up at the first report of finished work that got no answer. Now it
  repeats the report until `shutdownTimeoutSeconds` is over, for 30 seconds without that setting,
  and for at least 5 seconds. If the result still can't be sent, `run()` throws the new
  `ActivityResultNotSent`, which names the activity, and the process ends with an error. This
  covers local activities too (durable-workflow/.github#933).
- With one worker process, two activities at once took over 5 seconds, and an update could fail
  after 10 seconds although the worker was idle. The worker waited for one kind of task
  while another one was ready (durable-workflow/server#2087). Now the two activities take 0.1
  seconds, and the update 0.2 seconds.
- `ActivityFailed::leaseLossReason()` now goes by the reason that the Server records for a lost
  worker, no longer by the name of a PHP class. A failure that an activity reports itself can't
  look like a lost worker any more (durable-workflow/server#2114).
- After a lost answer, a worker could log an error although the run went on correctly: it sent its
  workflow completion again, and the Server had already given the task to another worker. That's
  now an `info` event, `worker.claim_aborted`, without a failure report.
- When the Server was away just as a cancelled activity stopped, the worker gave up reporting it
  after a few tries. The cancelled run then waited until its cleanup time was over, 10 minutes by
  default. Now the worker reports it until then (durable-workflow/.github#924).

## [3.65.2] - 2026-12-22

**Before you upgrade: finish or terminate open runs that use cancellation scopes.** Steps
after a scope's cancellation follow new rules, and an open run may not replay with them.
Runs without scopes aren't affected.

**Upgrade if you use sagas, cancellation scopes or `enableCooperativeCancellation: true`.**
Two faults could start a compensation although nothing had failed, or stop one halfway:

- A stopping worker ended its running activity at once, for example on every deployment (#831).
- A worker that couldn't do a step gave the workflow an error (#828).

**Still not possible: local activities and cancellation scopes in the same workflow** (#829).
Use a normal activity instead.

### Added

- `shutdownTimeoutSeconds` on the worker limits how long a stopping worker waits for its
  running activity. In Laravel it's `worker.shutdown_timeout_seconds` or
  `DURABLE_WORKFLOW_SHUTDOWN_TIMEOUT`, in Symfony `worker.shutdown_timeout_seconds`.
  Without it, the worker waits until the activity ends (#831).

### Changed

- With cooperative cancellation, a worker that is asked to stop takes no new work and
  finishes its running activity, as it always did without the setting. A
  cancellation, a second signal or the time limit still ends the activity. After the
  last two, its retry policy applies. This also covers systemd and Ctrl+C, which send
  the signal to every process of the worker (#831).

### Fixed

- A step that the worker can't do is no longer an error in the workflow. The task fails with
  a clear message, and another worker or a corrected one can go on (#828).
- A run no longer gets stuck when a workflow goes on in a cancelled scope
  (durable-workflow/.github#916). A step without a shield ends with the scope's
  cancellation. A shielded step, for example a saga's compensation, belongs to the
  nearest enclosing scope that isn't cancelled, or to the run. A loop that ignores the
  cancellation fails its task after 1,000 steps with `cancelled_scope_step_limit`.
- A pause in a shielded cleanup can be longer than the rest of the scope's cleanup time. The
  run got stuck there.

## [3.65.1] - 2026-12-22

**Upgrade if a workflow calls `localActivity()`, `cancellationScope()` or
`continueAsNew()` with a `targetBuild` after an activity.** From 3.38.0 to 3.65.0, such a
workflow could run its compensation although nothing had failed (#826).

- **What happened:** directly after an activity, such a call threw an error into the
  workflow. A saga then ran its compensation, for example a refund. A workflow
  with its own `catch (Throwable)` went into its error path. Without either of them,
  nothing went wrong.
- **Affected versions:** 3.38.0 to 3.65.0 with default settings, and 3.12.0 to 3.37.0 only
  with `enableActivityContinuation: true`.
- **Find stuck runs:** most sagas are stuck afterwards. The run stays `waiting`, and the
  worker logs `worker.handler_failed` with "Recorded activity detail changed from
  *compensation* to local:*activity*" or "Authored scope opening, parent or shielding
  changed".
- **Find completed runs:** a workflow that caught the error itself can have completed,
  without a log entry. In its history, the compensation or error path is
  scheduled directly after an `ActivityCompleted`, and nothing failed or was
  cancelled before it.
- **What to do with them:** check what the compensation did, for example whether a refund
  was sent. With several compensations, some may have run and others not. Then
  terminate a stuck run, and start the workflow again if the work is still needed. 3.65.1
  doesn't continue such a run, because its history has steps that should
  never have happened.
- **If you can't upgrade yet:** set `enableActivityContinuation: false` on the worker, in
  Laravel `DURABLE_WORKFLOW_ACTIVITY_CONTINUATION=false`, in Symfony
  `activity_continuation: false` under `durable_workflow.worker`. This protects
  runs from then on.

**Two related problems aren't fixed in this release:**

- **Don't use local activities and cancellation scopes in the same workflow.** The run gets
  stuck (#829). If the scope comes directly after the local activity, **the local activity
  runs again on every attempt**, so a payment in it would be sent several times
  (durable-workflow/server#2101). Use a normal activity instead.
- **A saga also compensates when a worker refuses one of its steps** (#828). This can hit a
  workflow that works: a worker without `enableCooperativeCancellation: true`, for example in a
  rolling deployment, takes over a run and refuses its next `cancellationScope()`. The saga
  then compensates, and the run is stuck. **Give all workers of a task queue the same settings, and
  turn cooperative cancellation on everywhere before you deploy a workflow with
  scopes.** The setting for activity continuations doesn't help here. A run whose scope is
  already open isn't affected: it waits until a worker with the setting takes it.

### Fixed

- The worker no longer sends the steps of a wrong path after an activity (#826), as described
  above.
- A workflow can cancel a scope that it opened inside `cancellationShield()` (#814).
  The shield held that request back too, so the wait in the scope went on until it
  ended by itself. The shield still holds back everything from outside: the run's
  cancellation and that of a scope around it.
- A workflow that waits for a condition inside a shield no longer gets stuck when its
  run is cancelled (#815). The worker tried to open the wait again, and the Server
  refuses that after a cancellation request
  (`cancellation_cleanup_command_not_available`). One case still needs a newer Server:
  a wait in a scope, in `all()` or in `select()` that a signal wakes while its
  condition stays false (durable-workflow/server#2099).
- After a scope's cancellation arrived, the code in that scope can record a side effect,
  a version marker, a memo or search attributes (#819). The worker refused them, so the
  task failed on every attempt.
- When a run is cancelled while a worker delivers a scope's cancellation, the same task
  now delivers both (#820). Before, that task failed once and the next one went on.
- A workflow can cancel a scope and then open another one in the same workflow task
  (#823). Every attempt of that task failed, so the run was stuck. If the scope already
  had a cancellation request, the task still fails, now with
  `cancellation_scope_repeated_request`: remove the second `cancel()`.
- When the Server doesn't answer in time while a scope is opened or its cancellation is
  delivered, the worker's error says so (#821). The task fails after about five seconds,
  and the next attempt continues. No step is lost, as long as the Server is back
  before the scope's cleanup time is over.

**Upgrading:**

- Replace all workers of a task queue. Once a 3.65.1 worker has opened a scope inside a
  shield, an older worker refuses that run as nondeterministic.
- **Runs that are stuck in a condition wait continue** with the first task on a 3.65.1
  worker, until the run's cleanup time is over. They need no repair.
- **Runs that wait in a scope inside a shield** although the scope was cancelled get the
  cancellation when something wakes them, for example a signal or the end of the wait. This works
  until the scope's cleanup time is over, which is 30 seconds after the request by default.
  After that, the run goes on without the cancellation, as with earlier workers.
- **Runs that failed on such a record in a cancelled scope continue** with their next
  attempt on a 3.65.1 worker. If the workflow caught the refusal and went on, it gets the
  same refusal when it replays, so its history still fits.
- **Runs that are stuck because they cancelled a scope and opened another one continue**
  with their next attempt on a 3.65.1 worker. They need no repair.

**Known issue:**

- When a scope is cancelled, a saga inside it can't run its compensations. The worker
  refuses them, and the run is stuck (durable-workflow/.github#916). Open the scope
  inside `saga()->run()` instead of the saga inside the scope. The compensations then
  run after the scope has ended. Tested on Server 3.74.0.

## [3.65.0] - 2026-12-22

### Added

- A worker can stop by itself, so that a supervisor starts a fresh process: after a
  number of tasks, after a time or at a memory limit (#796). It finishes its current
  task, deregisters and ends with exit code 0. Plain PHP:
  `$worker->run(maxTasks: 1000, maxSeconds: 3600, maxMemoryMegabytes: 200)`. The
  Laravel and Symfony commands have `--max-tasks`, `--max-time` and `--memory`. All
  are off by default. The guide has
  [examples for systemd, Supervisor and Kubernetes](https://php.durable-workflow.com/build/workers/#let-a-worker-stop-by-itself).
  Measured on Server 3.74.0 with 40 runs whose activities leak memory, at a
  `memory_limit` of 128 MB: with a limit of 80 MB, 8 processes ended with exit code
  0, and no task was repeated. Without a limit, 4 processes crashed in the middle
  of a task, and those 4 runs were still open after 50 seconds.
- The Laravel and Symfony workers have a setting for cooperative cancellation:
  `worker.cooperative_cancellation`, in Laravel also
  `DURABLE_WORKFLOW_COOPERATIVE_CANCELLATION`. Without it, a cancelled run on
  these workers closed without its cleanup. The default stays off. Run at least
  two worker processes with it (#768). If your application has its own copy of
  `config/durable-workflow.php`, add the key there.
- With it, each activity runs in a child process. The bridges give that process
  its own database connections, and in Laravel its own Redis connections. The new event
  `DurableWorkflow\Bridge\Event\ActivityProcessStarted` lets you replace other
  connections there.
- `requestCancellation()`, the call that lets a cancelled workflow clean up, is easier
  to find (#812). Editors and static analysis see it on `WorkflowHandleInterface`,
  the Laravel client and the `DurableWorkflow` facade, and the handle and fakes for
  tests support it. `cancel()` closes a run at once, without its cleanup, and its doc
  text now says so. The interfaces only document the new method, so your own
  implementations keep working. The next major release will declare it.
- In tests, `assertCancellationRequested()` accepts `withCleanup: true` or `false` to
  tell the two calls apart.
- `Worker::create()` accepts `enableCooperativeCancellation`, as the constructor
  already did.

### Changed

- The first-workflow guide starts the current Server, 3.74.0, instead of 2.5.0, and
  needs one step less (#767). The machine-readable quickstart contract has version 3:
  it names this image and no longer has the `cloud` target. Its version 2 schema
  stays online for packages that name it.
- Error messages, configuration comments and package keywords no longer mention
  Durable Workflow Cloud. Exception classes and reasons are the same, and a base URL
  with a path still works.

### Fixed

- With cooperative cancellation, `exit()` or a fatal error in an activity runs the
  handler's shutdown functions, and never the destructors of objects that the
  child process shares with the worker.
- A cancelled workflow that cleans up and throws `WorkflowCancelled` again is logged
  as `info`, no longer as `error`. The entry is still `worker.handler_failed`.

### Known issues

These faults of cancellation scopes are in earlier releases too. Their fixes are planned
for 3.65.1.

- A run gets stuck when its workflow cancels a scope and then opens another one in the
  same workflow task (#823). Run an activity between the two.
- After a scope's cancellation arrived, the code in that scope can't record a side
  effect, a version marker, a memo or search attributes: the task fails on every
  attempt (#819). Do that after the scope ended.
- A cancelled run gets stuck when it waits for a condition inside
  `cancellationShield()` (#815). End it with `terminateWorkflow()`.
- A scope that is opened inside `cancellationShield()` doesn't get its own
  cancellation (#814). The wait in it goes on until it ends by itself.
- If a whole run is cancelled while a scope's cancellation is being delivered (#820), or
  if the Server needs more than about five seconds for that delivery (#821), one
  workflow task fails. The next attempt goes on.

## [3.64.2] - 2026-12-22

### Fixed

- A run that is cancelled while its workflow is in a cancellation scope no longer
  loses its cleanup when the code records something before its next wait, for
  example with `sideEffect()` (#801). The task failed again and again until the
  cleanup time was over. Without a scope, this always worked. Server 3.74.0 still
  refuses it when the code first records a version marker, a memo or search
  attributes, starts a child, signals another workflow or opens a further scope
  (durable-workflow/server#2056).
  A run that is already stuck this way continues on a worker with this release and
  runs its cleanup, as long as its cleanup time isn't over.
- When the Server refuses to open or cancel a scope, the worker's error now names
  the Server's reason.
- A cancelled run cleans up when a local activity had ended just before the
  cancellation was requested (#805). The worker asked the Server to deliver the
  cancellation at that local activity, although the workflow already waited for the
  next step. Each further task then failed, until the cleanup time was over.
  Workers with `enablePreparedLocalActivities` weren't affected. A run that already
  received its cancellation in the wrong place isn't repaired. It closes when its
  cleanup time is over, 10 minutes after the request by default. To end it sooner,
  terminate it: `$client->terminateWorkflow($workflowId)`. Its cleanup doesn't run
  either way, so do that by hand.
  You recognize such a run by its status `waiting` and, in the worker's log,
  `worker.handler_failed` with "History contains ... but workflow scheduled activity".
- A cancelled workflow no longer waits needlessly for an activity with
  `'cancellation_policy' => 'wait_cancellation_completed'` that has already ended
  (#804). The Server delivers the cancellation only after it knows that the
  activity's code has stopped.
  - A worker with `enableCooperativeCancellation` now also confirms the stop of an
    activity that ends in the same second as the cancellation.
  - A worker without it now reports the end of a cancelled activity also after it
    lost the lease. Server 3.74.0 takes that as proof when a cancellation scope was
    cancelled, but not yet when the whole run was (durable-workflow/server#2095).
    For that, run such activities on a worker with `enableCooperativeCancellation`.
  - If the activity ends only after a scope's cleanup time (30 seconds by default),
    the workflow still gets no cancellation (durable-workflow/server#2054).
- When the Server refuses an activity's result because that attempt is already
  closed or has a different result, the worker no longer sends a failure report
  that the Server refuses too. `worker.handler_failed` now says what to check
  after a `conflicting_completion`: whether two workers use the same worker ID,
  or whether the attempt ran twice.

## [3.64.1] - 2026-12-22

### Fixed

- The worker no longer keeps the history of a waiting run in memory for good
  (#795). **This could stop production workers.** Every release from 2.0.0
  to 3.64.0 has this problem.
  - **Who is affected:** workflows with a `waitCondition()` or `deferCondition()`
    whose condition uses the workflow context, for example
    `fn () => $context->signals('approve') !== []`. That includes conditions in
    `all()`, `select()` and cancellation scopes. Activities, timers, children and
    conditions that don't use the context were never affected.
  - **How to recognize it:** the worker process ends with
    `Allowed memory size of ... bytes exhausted`, or its memory grows with every
    workflow task and never goes down.
  - **What happened to the runs:** the Server gave the task to a worker again
    after its lease ended. No run was lost, but each one waited for that.
  - **Measured on Server 3.74.0:** one run with 300 small updates took the worker
    to 1.3 GB. Now its peak is 27 MB. After 150 short runs the worker still grew.
    Now it stays level.
  - **Until you upgrade:** restart your workers regularly. The worker has no option
    to stop by itself after a number of tasks or at a memory limit (#796).
  - A worker still needs memory for the whole history of a run: 86 MB for 5,000
    small signals. The guide has
    [the numbers and what to set](https://php.durable-workflow.com/build/workers/#how-much-memory-a-worker-needs).
    Let long runs continue as new well before 10,000 events. Above that number,
    Server 3.74.0 refuses every further step (durable-workflow/server#2091). With
    `DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=5000` and
    `DW_V2_HISTORY_EVENT_WARNING_THRESHOLD=4000` on the Server, `historyBudget()`
    recommends it early enough.

  PHP can't free a Fiber that is reachable from the value it was suspended with
  ([php-src#26320](https://github.com/php/php-src/issues/26320)). The SDK now
  empties that value. Commands and histories are the same as before.
- An activity gets its full timeout again when the worker's poll had waited before
  the activity arrived (#798). The worker took that wait off `start_to_close_timeout`,
  `schedule_to_close_timeout` and `heartbeat_timeout`: up to 5 seconds with the
  default settings, up to about 9 with a longer poll timeout.
  - **Who is affected:** activities that need most of their timeout, or that send no
    heartbeat for most of `heartbeat_timeout`. This started with 3.23.0.
  - **How to recognize it:** the attempt timed out, although the activity's own log
    says that it finished in time. The worker reports `worker.claim_aborted` with
    `activity_execution_budget_expired` or `activity_maintenance_unavailable`.
  - **Until you upgrade:** make these timeouts 10 seconds longer.

## [3.64.0] - 2026-12-22

### Changed

- One failing task no longer stops the worker (durable-workflow/.github#881).
  **In every 3.x release up to 3.63.3**, one bad run could end the worker
  process. The restarted worker claimed the same task and ended again, so the
  whole task queue was held up. With Laravel and Symfony workers it was the
  same. These cases stopped it:
  - an activity whose own `Client` call was refused, for example with a 401, 404
    or 409 (only without `enableCooperativeCancellation`);
  - a query handler with such an error, or with a very long error message;
  - a command too large for the namespace when no external storage is set up;
  - an update that was still running when another event woke its workflow
    (`update_queued_behind_wake`), for example a timer or a cancellation;
  - an activity the Server refused to admit, and other refusals of a single
    task's result;
  - a task whose stored payload was missing or damaged.

  Now such an error fails or skips only its own task, and the worker polls
  again. **These still stop the worker:**
  - a 401 or 403 for the worker's own requests;
  - a refused registration or protocol version;
  - what PHP can't catch: running out of memory, `exit()` in a handler, a crash
    or a killed process. The
    [worker guide](https://php.durable-workflow.com/build/workers/#errors-that-end-the-process)
    shows how to run the worker under a supervisor.
- When the Server refuses a workflow's commands with a 422, the worker reports
  the task as failed with the reason `workflow_task_refused`. The Server retries
  it after about 1, 2, 4, 8, 16 and 32 seconds, and then every 60 seconds. Before,
  the worker left the task to its lease, and it came back at a constant interval.
  Once you deploy a fix, the run continues without a repair.
- A run that is cancelled while one of its workflow tasks is running now gets
  its cleanup in time. This concerns workers with
  `enableCooperativeCancellation`. The Server refuses the next step of such a
  task. The worker only logged that and kept the task until its lease ended. So
  with the default cleanup time of 600 seconds, the cleanup started up to 60
  seconds late. With a cleanup time of 60 seconds or less, it was lost, and the
  run closed without it. Now the task is retried after about a second, and the
  workflow gets the cancellation.

  **On Server 3.74.0, 3.64.0 alone isn't enough for every workflow:**
  - If the workflow was about to start a group or a `select()`, the cleanup still
    stops after its first step. Server 3.75.0 will fix this
    (durable-workflow/server#2050).
  - In the cleanup of a cancelled run, the Server refuses a group, a `select()`, a
    child workflow, a memo, a search attribute, a version marker, a signal to
    another workflow and any wait. Use activities, timers, local activities and
    side effects there (durable-workflow/server#2073).
- `worker.handler_failed` now names the task, workflow ID, run ID and type, and
  the status and reason of a refusal. Two new log entries do the same:
  `worker.task_abandoned` for a task the worker could neither finish nor fail,
  and `worker.task_unfinished` for one an outage interrupted. **Check your
  alerts:** if you noticed bad tasks because the worker stopped, alert on these
  entries instead.
- `tick()` still throws a task's error to its caller. With completion
  pipelining, an outage is now thrown once and no longer on every later
  `tick()`.

## [3.63.3] - 2026-12-22

### Fixed

- With `enableCooperativeCancellation: true`, a Server outage no longer stops a
  running activity (sdk-php#773). The Worker asks the Server about once a second
  whether the activity may continue, and a request without an answer counted as a
  stop. The activity's work was lost, and without a retry policy the activity
  failed. It now keeps running while its lease lasts, up to 5 minutes from the
  last renewal, and its result is reported once the Server is back. The Worker
  still stops it when the Server refuses it or when its lease is about to end.
  Without the option, nothing changes: the callback runs inside the Worker
  process and can't be stopped. After an outage longer than the lease, the old
  and the new attempt can run side by side, and only the new one's result
  counts. Such activities need to be safe to run twice.
- An activity that outlasts its lease still reports after its Worker's
  registration was superseded (sdk-php#773), with the option on or off. The
  Worker stopped renewing the lease, so an activity that ran more than about
  5 minutes longer was refused. The Worker still ends once the activity has
  reported.
- A scope can be cancelled while the workflow waits in a `select()` inside it
  (sdk-php#779). The Worker refused to deliver that cancellation, and every
  workflow task failed with `cancellation_scope_execution_not_supported: scope
  selection groups require their own qualified delivery contract`. The same
  happened when the scope's next call was an `all()` or `select()` that hadn't
  been scheduled yet, for example after an inner scope with `shieldParent: true`.
  Runs that are stuck by this continue after the upgrade, without a repair. If
  the scope was cancelled longer ago than its cleanup time (30 seconds by
  default), terminate the run: Server 3.74.0 and earlier refuse such a late
  cancellation for good (server#2054). Server 3.58 and 3.59 can't deliver a
  scope's cancellation at an `all()` or `select()` that is already waiting. The
  workflow task keeps failing there, as before, and the run has to be
  terminated. Upgrade those Servers to 3.60.0 or later.
- When the Server refuses to deliver a scope's cancellation, the workflow task's
  error now names the Server's reason.

## [3.63.2] - 2026-12-22

Runs could get stuck at a `waitCondition()` in two situations. Upgrade every
worker whose workflows can be in either one:

- **A wait inside `cancellationScope()` gets a signal that leaves its condition
  false.** The run gets stuck at its next workflow task, also when nothing is
  cancelled. Affected: 3.60.0 to 3.63.1.
- **A condition is already true at the moment it is waited for**, or its timeout
  is zero, and one of these applies:
  - A later `waitCondition()` with the same key, or also without a key, has to
    wait. Once the run or its scope is cancelled, this happens with different
    keys too. Affected: 2.5.2 to 3.63.1.
  - The wait is inside `all()`, with any key. Such a wait could also return
    `false`.

**How to recognize an open run, and what to do**

Upgrade every worker on the task queue first. The error messages below point to
this bug only if the workflow code hasn't changed.

| What you see | What to do |
| --- | --- |
| The workflow task fails with `Authored operation cancellation scope changed` | Nothing more. The upgrade frees the run, within about a minute. |
| The workflow task fails with `Condition wait occurrence changed`, `Condition wait predicate fingerprint changed` or `Condition wait key changed` | Repair the run with `POST /api/workflows/{id}/repair`. A new signal also continues it. The upgrade alone doesn't. |
| Either of these errors, and the scope was cancelled longer ago than its cleanup time (30 seconds by default) | Terminate the run. Server 3.74.0 and earlier refuse such a late cancellation for good ([server issue 2054](https://github.com/durable-workflow/server/issues/2054)). |
| One of the `Condition wait` errors, and the whole run was cancelled | Nothing. A repair is refused, and the run ends as `cancelled` when its cleanup time is over, without its cleanup. A signal doesn't help on Server 3.74.0 and earlier ([server issue 2053](https://github.com/durable-workflow/server/issues/2053)). |
| The run waits on an `all()` group. History has a `ConditionWaitOpened` for a condition that already held, and every other member has finished | Send a signal that the workflow declares. A repair answers `repair_not_needed`, because the Server doesn't see the run as blocked. |
| The same, but the workflow declares no signals | The run can't be continued, and a redrive is refused. Terminate it and start the work again with a new workflow ID. |
| History has a `ConditionWaitTimedOut` for a wait inside `all()` whose condition already held when the group started | The run isn't stuck. It went on with `false`, and keeps that value. Check whether its result is still right. |

Once a run has recorded a group on this release, it may not replay on an earlier
one, so don't move workers back.

### Fixed

- A wait inside a cancellation scope no longer gets stuck when a signal arrives
  that leaves its condition false (sdk-php#776). Replay took the opening that
  the signal had closed for the wait's result, and the workflow task failed with
  `Authored operation cancellation scope changed`. The scope couldn't be
  cancelled in that state either. Affected since 3.60.0.
- Replay no longer takes a later call's recorded wait for that of an earlier
  `waitCondition()` that recorded nothing (sdk-php#771). It compares the wait's
  occurrence ID as well as its key, and for waits recorded before 3.9.3, which
  have no ID, the predicate fingerprint. In those older histories, two waits
  whose predicates are on the same source line still can't be told apart.
- A wait inside `all()` whose condition already holds when the group starts
  resolves to `true` at once and records nothing (sdk-php#771). It was recorded
  as open, and nothing checked it again until a message arrived or its own
  timeout ended. `select()` still opens such a wait (sdk-php#772).
- Histories recorded by earlier releases replay as they were recorded.

### Changed

- The Laravel adoption contract (`docs/laravel-adoption-contract.json`) moves to
  `schema_version` 2 and describes service mode as the only destination:
  - Each mode has a `role`: `migration_source` for Workflow v1 and embedded 2.x,
    `destination` for service mode.
  - The `v1_to_v2_embedded` transition and `qualification.embedded` are removed.
  - `embedded_transition_authority` is renamed `embedded_v2_support_authority`.
  - The service `state_owner` is `server`, and the service qualification target
    is `standalone_server`.
  - The embedded 2.x source range is `^2.51.1`, the first release with the
    bridge's Laravel and PHP floors.
  - `history_disposition` is `remains_with_source` from Workflow v1, whose
    history the Server cannot import, and `remains_with_source_unless_imported`
    from embedded 2.x, which adds the `import_eligible_runs` open-run policy.

## [3.63.1] - 2026-12-21

A PHP worker that receives a capabilities digest it cannot resolve now reads
the object that digest names from cluster info, instead of the Server's full
capabilities set.

### Fixed

- When a worker answer names a capabilities digest the transport cannot
  resolve, the transport now puts `worker_protocol.answer_capabilities` from
  `GET /api/cluster/info` in its place, the object a digest names (Native
  3.72.0 and later; sdk-php#761). It used
  `worker_protocol.server_capabilities`, the full set, which can also hold
  members a worker only gets by negotiating them, such as workflow task
  turns. On a Server that does not publish
  `answer_capabilities`, the transport still uses `server_capabilities`. When
  `answer_capabilities_digest` equals the digest that could not be resolved,
  the transport holds that pair, so the next request sends that digest
  instead of `none`.

## [3.63.0] - 2026-12-20

PHP workers declare the requirement capabilities that worker sessions need,
starts can reserve time for deadline-triggered cleanup, and workflow code reads
the Server's history budget replay-safely, against Native 3.70.1.

### Added

- `Worker` and `Worker::create()` take `sessionCapabilities`, the names a
  worker offers worker sessions, such as `gpu:nvidia-l4`, and
  `maxConcurrentWorkerSessions` (sdk-php#755). Native offers a session's
  activities only to a worker whose registration lists every one of the
  session's `requirements`, so a PHP worker could previously hold only
  sessions without requirements. Each name is 1 to 255 bytes of UTF-8 without
  surrounding whitespace and can't be a protocol capability name; repeats are
  dropped. The limit is at least 1, and left unset the registration still
  sends 10, Native's default. The Laravel and Symfony bridges read
  `worker.session_capabilities` and `worker.max_concurrent_worker_sessions`.
  The Go SDK names them `SessionCapabilities` and `MaxConcurrentWorkerSessions`.
- `Client::startWorkflow()`, `signalWithStart()` and `prepareSignalWithStart()`
  take `timeoutCleanupSeconds`, which reserves the last part of the run's
  execution or run timeout for cleanup (sdk-php#754). It is sent only when set,
  and the SDK checks the Server's rules first: 1 to 86,400 seconds, shorter
  than each timeout given. Laravel's `WorkflowStartOptions` and
  `WorkflowClientFake` carry it.
- `TimeoutCleanupNotSupported`, a `ServerException`, reports Native's 422
  `timeout_cleanup_not_supported` with the task queue it names: no live worker
  on the queue advertises timeout cleanup, and nothing was started.
- Child workflows take a `timeout_cleanup_seconds` option, in seconds or any
  duration form, shorter than the child's own timeouts.
- `WorkflowContext::historyBudget()` returns the Server's history budget for
  the current workflow task as a `HistoryBudget`: `eventCount`, `sizeBytes`,
  `fanOut`, `continueAsNewRecommended`, `pressure` and `pressureDimensions`.
  The first execution records the reading as a side effect and replay returns
  the recorded value, so a loop that continues as new on the recommendation
  decides the same way on every replay. A recorded value that is not a budget
  reading fails replay as nondeterministic.

### Tested

- `NativeWorkerSessionCapabilityTest` runs against Native 3.70.1: a session
  activity waits until a worker that lists every requirement polls, a worker
  missing one is refused the session with `session_requirements_not_met`, and
  a worker at its limit with `worker_session_limit_exceeded`. The
  dispatch-only `Connected Native 3.70.1 parity` CI job runs it on the
  published image.
- The `native-history-budget-*` replay fixtures, cut from Native 3.70.1
  exports, cover a budget loop's continue-as-new decision, an `approaching`
  reading and the successor's first reading, and
  `native-child-timeout-cleanup-durations` a child started with
  `'timeout_cleanup_seconds' => '20 seconds'`. `NativeTimeoutCleanupHistoryBudgetTest`
  runs against Native 3.70.1: the typed refusal, a run and a child that clean
  up at the work deadline and close timed out with outcome `completed`, and a
  budget loop under low thresholds that continues as new where Native
  recommends and replays to the same decision. The parity CI job runs it too.

## [3.62.1] - 2026-12-19

The payload codec refuses blobs that are not canonical base64
([.github issue 824](https://github.com/durable-workflow/.github/issues/824)).
Histories that 3.62.0 wrote replay unchanged.

### Fixed

- `AvroPayloadCodec::decode()` refuses a payload blob that is not the
  canonical base64 text of its frame, such as one with a trailing line feed,
  without `=` padding, or with padding bits set, with
  `invalid_payload_framing`. `base64_decode($blob, true)` accepts all three,
  so the codec accepted blobs that the other SDKs refuse (sdk-php#747).
  Every writer produces canonical text, so only altered blobs change
  behavior. The tests decode the shared framing vectors in
  `tests/fixtures/avro-framing/avro-value-framing-v1.json`, and the codec
  regression corpus gains `avro-value-v1-noncanonical-base64-rejected`.

## [3.62.0] - 2026-12-19

Activities in a cancellation scope can use `abandon` on Native 3.67.0 and
later, and a timer can race a receipt-ordered condition (sdk-php#741).
Histories that 3.61.1 wrote replay unchanged.

Adopts Native 3.67.0's new selection pairs and scoped `abandon` activities
(sdk-php#741, Server #1808, #1927). Histories that earlier releases wrote
replay unchanged.

### Added

- Activities with the `Abandon` policy can join a cancellation scope on a
  Server whose `cancellation_scopes` lists `abandon` in
  `activity_cancellation_policies` (Native 3.67.0 and later). The scope's
  delivery leaves such an activity running to its `schedule_to_close_timeout`.
  Awaiting it returns its outcome when history records that outcome before
  `CancellationScopeDelivered`; the scope's next call then throws the scope's
  `WorkflowCancelled`. Otherwise the await throws `WorkflowCancelled`, and the
  later outcome changes nothing. Older Servers still refuse the activity with
  `cancellation_scope_activity_abandon_not_supported` before anything is
  recorded. Replay refuses a history in which a scope fenced an `Abandon`
  activity, which Native never records.
- `CancellationScopeCapability::version1WithAbandon()`, the offline replay
  descriptor equal to Native 3.67.0's.

### Fixed

- A timer that fires while a receipt-ordered condition races it in a
  `select()` is a `SelectionCandidateReady` on Native 3.67.0. Replay accepts a
  candidate that names a `TimerFired`, not only a child's close, so the
  condition decides over inputs received before the fire: an earlier signal
  satisfies it, and otherwise it names the fire as the competing resolution.
  Previously such a history was refused with `condition_input_order_mismatch`.

### Tested

- `select()` races a child or an `all()` group of children against a timer,
  and a timer against a condition, on Native 3.67.0 with no SDK change: PHP
  leaves the pair check to the Server, which lists the pairs in
  `selection_member_pairs` and refuses other shapes. A losing timer is
  cancelled at its own position, the third for a group of two children.
- Native 3.67.0 exports join the replay corpus: both outcomes of a timer
  racing a receipt-ordered condition, and scoped `abandon` activities whose
  outcome lands before the delivery, after it, or never before the run
  closes. Exports of the five other pairs, which replay on earlier releases
  too, are replayed by `SelectionPairReplayTest`. They include an outcome recorded between an update
  handler's scope request and the delivery, which the Go SDK's replay refused
  (sdk-go#425). PHP keeps update requests out of the body's recorded steps and
  replays it.
- `NativeSelectionPairTest` and `NativeScopedAbandonTest` run each case
  against Native 3.67.0, and check the refusals on Native 3.65.0.

## [3.61.1] - 2026-12-18

A sticky worker no longer decides differently from a cold replay after a
signal is applied (sdk-php#737). Histories that 3.61.0 wrote replay
unchanged.

### Fixed

- A sticky worker now observes the same applied signals as a cold replay of
  the same history (#737). Server #1878 adds `workflow_sequence` to a worker's
  `SignalReceived` once the signal is applied, but a sticky history suffix or
  continuation tail starts after the events the worker caches, so a cached
  receipt kept its earlier form. A signal consumed by a condition wait with no
  `SignalApplied` (an undeclared signal) then looked unapplied, and under the
  applied-only view `signals()` could return a shorter list, or record the
  `signals-applied-only` marker, where a cold worker would not. The worker now
  fills in the cached receipt's `workflow_sequence` from the event that
  applies it: the `SignalApplied` naming the signal, or else the
  `ConditionWaitSatisfied` whose `workflow_signal_id` is the signal. A present
  `workflow_sequence` never changes, and full histories replay exactly as the
  Server sends them.
- When the run's message cursor advanced after a signal task but no event
  names the delivered signal (a condition wait that keeps its input order, or
  one awaiting its resolution clock's confirmation), the worker reads
  authoritative history instead of replaying a cached receipt that may be
  out of date.

## [3.61.0] - 2026-12-18

Hardens binary Avro decoding against payloads that expand into millions of
allocations or spin on a forged length (sdk-php#730), with limits shared by
every Durable Workflow SDK. Legitimate payloads and recorded histories decode
unchanged.

### Security

- The binary Avro decoder limits the values one payload decodes to
  1,048,576 by default, the same in every Durable Workflow SDK (#730). Each
  value counts once, and so does each map key. A payload over the limit is
  refused with a `CodecException` whose message starts with the new
  `avro_value_limit_exceeded` code, before a compact frame of cheap items can
  expand into millions of PHP arrays.
- Arrays and maps may nest at most 1,024 levels. A deeper payload is refused
  as `invalid_payload_framing` instead of recursing without bound.
- An array or map block whose count is larger than the bytes left in the
  payload is refused at once with the new `avro_block_count_exceeds_input`
  code. Such a payload was refused as a truncated `invalid_payload_framing`
  only after its items were read.
- A bytes, string or map key length past the end of the payload is refused
  before it is read. Apache Avro's string reader looped once per declared
  byte, so a 20-byte payload declaring a length near `PHP_INT_MAX` kept a
  worker busy indefinitely.
- A block's declared byte size is checked, as in the Go and Python SDKs: a
  negative size, a size past the end of the payload, or a size that doesn't
  match the block's items is refused as `invalid_payload_framing`. The SDK's
  encoder never writes block sizes.

### Added

- `new AvroPayloadCodec(maxValues: ..., maxDepth: ...)` sets the decode
  limits. `maxDepth` can only lower the 1,024 default (64 matches the
  Server's Avro JSON bound). A `Client` built with the codec applies the
  limits to everything it, its workers and its replays decode, including
  protected plaintext. `PayloadProtection` takes the codec as an optional
  fourth argument when used on its own. The defaults keep histories recorded
  by 3.60.0 replaying unchanged unless a payload holds more than 1,048,576
  values. See [Decode limits](docs/protocol.md#decode-limits).

## [3.60.0] - 2026-12-17

Condition waits can join cancellation scopes on Native 3.63.0 and later, and
workflow stream emits refuse cleanly on a Server that would drop them. Both
are additive. Histories that 3.59.0 wrote replay unchanged.

### Added

- Condition waits join cancellation scopes on Native 3.63.0 and later, whose
  `cancellation_scopes` descriptor lists `signal_wait` and `condition_wait` in
  `member_kinds` (sdk-php#729, durable-workflow/server#1808). A
  `waitCondition()` or `deferCondition()` inside a scope sends
  `cancellation_scope_id`, and its timeout joins the scope. PHP workflows wait
  for signals through conditions over `signals()`, so this covers signal waits
  too; the SDK authors no `open_signal_wait`. Without the member kinds, the
  refusal (`cancellation_scope_condition_wait_not_supported`) is unchanged.
- The scope's cancellation closes its open waits and their timeouts. The wait
  throws `WorkflowCancelled` with the scope's `ScopedCancellationContext`
  wherever the workflow awaits it: at the wait, at a `select()` handle, or
  after the delivery landed at another call of the scope. A cancelled wait is
  never evaluated or reopened again, and while its scope holds an undelivered
  request a grouped scoped wait is not reopened either. A wait that resolved
  first keeps its result. A signal received after the fence, or just before
  it, does not satisfy the cancelled wait; the Server applies it on its own
  task and the next wait reads it through `signals()`.
- Selection-handle delivery. When the descriptor's `delivery_call_kinds` lists
  `selection_handle`, awaiting a resolved scoped `select()`'s other member
  inside the cancelled scope is the delivery boundary. A descriptor without
  `delivery_call_kinds` delivers at every call kind except `selection_handle`.
- The worker checks the `deliver` response's `wait_cancellations`: one receipt
  per frozen wait, the scope's and each descendant's, naming the wait's first
  outcome in the refreshed history. Replay checks each scoped
  `ConditionWaitCancelled` or `SignalWaitCancelled` against the preparation it
  names: its schema, run, scope, request, timer and opening, and no other
  outcome for the same wait (`cancellation_scope_wait_history_invalid`).

### Fixed

- A scope member's descriptor hash keeps an all-group's
  `parallel_group_policy` after the group kind, as Native's does. Before, the
  preparation of a scope whose member sat in a group with an explicit failure
  policy failed replay (`invalid_cancellation_scope_history`).

- A workflow task whose commands append to, close or error a workflow stream
  now fails with `workflow_stream_directives_unavailable` (failure type
  `RuntimeCapabilityUnsupported`) when the Server's cluster info does not
  advertise `workflow_stream_directives`. Native before 3.62.0 recorded the
  `record_side_effect` and dropped its `workflow_stream` directive, so stream
  readers never saw the items or the close (durable-workflow/server#1870).
  The task is retried, and it completes once the Server is upgraded to Native
  3.62.0 or later. A prepared local-activity checkpoint carrying a stream
  directive defers its claim on such a Server for the same reason (#727).

## [3.59.0] - 2026-12-16

Update handlers can cancel a cancellation scope. This works on Native 3.58.0
and later, the same Servers that run scopes.

### Added

- Update handlers can cancel a cancellation scope (sdk-php#704).
  `QueryContext::cancellationScopeId()` names the scope of the operation the
  run is waiting on. `QueryContext::requestScopeCancellation()` sends
  `request_scope_cancellation` in the same completion as the update's
  `complete_update`, and the Server delivers it on a later workflow task. A
  failed update commits no request, and query handlers stay read-only.
- Replay leaves a scope request that an update made out of the workflow's
  authored commands. It recognises the request by the update's workflow task
  in history.

## [3.58.1] - 2026-12-16

### Fixed

- Prepared local activities send the lease owner's `registration_token` on
  the `local-activities` routes: prepare, recover, checkpoint,
  checkpoint-group, and each attempt's control, heartbeat, outcome and
  acknowledge-cancellation (durable-workflow/server#1827). Native refuses a
  prepared request without the token with `409 lease_credential_mismatch`.

## [3.58.0] - 2026-12-15

Cancellation scopes turn on for workers with cooperative cancellation when
the Server advertises `cancellation_scopes` version 1. Native 3.58.0 is the
first published release that does.

### Added

- Cancellation scopes (sdk-php#702, durable-workflow/server#1800). When the
  Server advertises `server_capabilities.cancellation_scopes` version 1 to a
  worker with `enableCooperativeCancellation: true`, scopes turn on without
  any other option. `WorkflowContext::cancellationScope()` is public and its
  body receives a `CancellationScope`. `CancellationScope::cancel()` authors
  the `request_scope_cancellation` command, which replays against
  `ScopeCancellationRequested` at its sequence. The cancellation is raised as
  `WorkflowCancelled` only at the recorded delivery, at the next await inside
  the scope after the request. Child workflows join scopes: preparation and
  delivery cover their frozen `child_members`, and a delivery that waits for a
  `wait_cancellation_completed` child
  (`cancellation_scope_child_completion_not_established`) completes the task
  and delivers again when the child closes. Replay accepts the Server's
  `CancellationScopeRequestConflicted` records.
- Signal and condition waits, local activities and activities with the
  `Abandon` policy are refused inside a scope before any command is sent
  (`cancellation_scope_condition_wait_not_supported`,
  `cancellation_scope_local_activity_not_supported`,
  `cancellation_scope_activity_abandon_not_supported`), as are kinds and
  policies the Server's descriptor does not list.

### Changed

- Without `cancellation_scopes` version 1, `cancellationScope()`,
  `CancellationScope::cancel()` and a scoped child workflow fail the workflow
  task with `cancellation_scope_execution_not_supported` before anything is
  recorded. The `enableCancellationScopes` source opt-in keeps its earlier
  scope replay and run-cancellation delivery on such a Server.

## [3.57.0] - 2026-12-14

Workers admit provisional activity deliveries, and opted-in workers take
Avro JSON activity arguments under the v2 descriptor.

### Added

- Provisional activity delivery (`activity_delivery_release_v1`,
  durable-workflow/server#1598, sdk-php#698). A `Worker` with activities lists
  the flag, and once the registration reply advertises version 1 its activity
  polls arrive as reservations (`admission_required: true`). The worker admits
  a reservation before the activity runs, then maintains the lease the grant
  gives. A draining worker releases an unadmitted reservation instead. A
  refused admission (`409`) or an expired reservation is abandoned without
  running, and the Server returns it to its queue with no retry recorded.
  `Client::admitActivityTask()`, `Client::releaseActivityTask()` and
  `Client::activityDeliveryRegistrationToken()` serve low-level callers, which
  opt in by listing `activity_delivery_release_v1` in their capabilities.
- Avro JSON activity arguments v2. An opted-in worker (`avroJson: true`) with
  activities lists `avro_json_activity_arguments_v2` when discovery advertises
  it with `version: 2` together with provisional delivery (Native 3.57.0 and
  later), and proves the confirmed registration on its activity polls. Avro
  JSON arguments become their stored binary, maps in member order, before the
  activity reads them. It never lists `avro_json_activity_arguments_v1`.

### Changed

- The worker lifecycle runner reads whether the worker negotiates provisional
  delivery and then runs the provisional matrix
  (`shutdown_provisional_delivery`, `shutdown_provisional_expiry`) in place of
  the two v1 delivery cells, on Native 3.57.0.

## [3.56.0] - 2026-12-14

Workers ask for Avro JSON workflow-task responses again, under the Server's
version 2 descriptor, which keeps every map in its stored order.

### Added

- Avro JSON workflow-task responses v2 (durable-workflow/server#1794). An
  opted-in worker (`avroJson: true`) with workflows lists
  `avro_json_workflow_task_responses_v2` at registration when discovery
  advertises that descriptor with `version: 2` (Native 3.57.0 and later). It
  keeps the registration token only when the registration reply advertises
  the same descriptor, and sends it on polls, history pages and completions,
  which then carry Avro JSON payloads. It never lists
  `avro_json_workflow_task_responses_v1`, and removes it from a capability
  list passed to `Client::registerWorker()`: a Server that advertises only v1
  is Native 3.56.0 or older, whose Avro JSON input stored maps sorted, so its
  workers keep receiving binary.

### Changed

- Avro JSON keeps map order both ways. The response normalizer writes each
  map's entries in the order the JSON members arrived, at every depth, so an
  Avro JSON answer becomes exactly the frame the Server stored and workflow
  code sees the same order as a binary worker. The client writes Avro JSON
  members in PHP array order instead of UTF-8 key order, so on Native 3.57.0
  and later a signal, update or activity result sent as Avro JSON is stored,
  and read back, in the order it was written. Both directions pass the
  Server's `avro-json-value-v2.json` vectors, now vendored next to v1. Numeric
  member names keep their place and stay string keys, and an empty object
  stays an empty map.
- Side-effect and local-activity results and the continuation's activity
  result still go binary: the ingress discovery members do not say whether
  the Server stores Avro JSON input in member order. Activity arguments stay
  binary, because PHP has no provisional activity delivery.
- The codec regression corpus gains `avro-json-v2-map-member-order`, which
  supersedes `avro-value-v1-unsorted-map-keys` and its sorted projection.

### Upgrade

- Nothing changes on Native 3.56.0 or older, or with `avroJson` off. On
  Native 3.57.0 and later with `DW_AVRO_JSON_WORKFLOW_TASK_RESPONSES_ENABLED`
  on, restarted opted-in workers receive Avro JSON workflow-task responses.
  Runs can move between these workers and binary workers in either direction.

## [3.55.1] - 2026-12-13

Workers stop asking for Avro JSON workflow-task responses, because the
Server's projection sorts map keys and PHP arrays are ordered.

### Changed

- Workers no longer ask for Avro JSON workflow-task responses
  (durable-workflow/server#1794). An opted-in worker (`avroJson: true`) with
  workflows no longer lists `avro_json_workflow_task_responses_v1` at
  registration, even when the Server advertises it, and sends no Avro JSON
  `registration_token` on polls, history pages or completions, so it receives
  binary answers. The Server's projection (Native 3.55.0 and later) writes
  every map in UTF-8 key order, while stored binary keeps the order its
  writer used, and PHP arrays are ordered. A worker reading it saw
  side-effect and local-activity results sorted on replay but in their own
  order on the first run. A run that moved between such a worker and a binary
  worker, in a mixed fleet or on rollback, saw two orders for the same
  payload. The response normalizer stays: an Avro JSON payload in any answer
  is still converted to canonical binary before SDK code reads it. Client
  input, worker writes and the `422 unsupported_payload_codec` fallback are
  unchanged. PHP will ask for the responses again once the Server projects
  maps in stored order under a new descriptor version.

### Upgrade

- Deploy this release to every PHP workflow worker that runs with
  `avroJson: true`. A 3.55.0 worker keeps the responses it registered for
  until it restarts on this release, which then registers without the flag.
  No migration is needed.

## [3.55.0] - 2026-12-13

Optional Avro JSON payloads. Binary Avro stays the default, and nothing
changes until an application opts in and its Server turns the matching
switches on.

### Added

- Optional Avro JSON payloads (server#1598). `new Client(..., avroJson: true)`,
  default `false`; a `Worker` uses its client's setting, and the Laravel
  (`avro_json`, `DURABLE_WORKFLOW_AVRO_JSON`) and Symfony
  (`durable_workflow.avro_json`) bridges pass it to both role clients. The
  client sends a payload as `{"codec": "avro-json", "value": ...}` only on
  routes whose Server switch `GET /api/cluster/info` advertises: keyed signals
  (current and selected run), the `signal_input` of `signalWithStart()`,
  updates, message-stream appends, activity results, failure details and
  binary heartbeat-details envelopes, workflow-task completion and checkpoint
  commands, activity-continuation commands and query-task `result_envelope`.
  Start input, query arguments, schedules, run-scoped stream items, protected
  payloads, external references, side-effect and local-activity results, and
  the continuation's activity result stay binary. A `422
  unsupported_payload_codec` (or a `validation_failed` naming it) from an
  instance with the switch off is resent once as binary under the same key or
  lease, and the route stays binary until discovery is read again (at most a
  minute later). A worker on such a client registers
  `avro_json_workflow_task_responses_v1` when the Server advertises it and
  sends its registration token on polls, offers, history pages and
  completions. Every Avro JSON payload in an answer is converted to canonical
  binary before SDK code reads it, so history and replay stay binary. Strict
  JSON-only mode is not exposed: SDK workers use the negotiated mode with
  binary fallback. Activity arguments stay binary until the SDK implements
  provisional activity delivery. The codec passes the Server's 26 valid and 40
  invalid shared vectors (server `dadc8e01`), vendored and pinned by SHA-256.

### Fixed

- Replay compares the arguments of a signal to another workflow and a service
  operation's request without regard to map order. History that a Server
  stored from Avro JSON holds map entries in UTF-8 key order, which the SDK's
  own encoding of the same value need not match.

### Upgrade

- Deploy this release to every PHP workflow worker before any client or
  worker opts in to Avro JSON on a Server with the switches on. Earlier
  releases replay signal-to-workflow arguments and service-operation requests
  byte for byte, so they can report a nondeterminism for history whose maps
  were stored in canonical order.
- To opt in, set `avroJson: true` (Laravel `DURABLE_WORKFLOW_AVRO_JSON=true`,
  Symfony `durable_workflow.avro_json: true`) after the Server switches are
  on. Turning the option or the switches off again needs no migration.

## [3.54.0] - 2026-12-13

Workers read recorded SDK behaviour flags. Native release builds do not
author flags yet (durable-workflow/server#1784). This release is one of the
readers that must be deployed before authoring is turned on.

### Added

- SDK behaviour-flag reader (worker protocol 1.24, sdk-php#683). A worker
  that negotiates tracked turns (`supportedPatchIds`, even an empty list)
  offers `sdk_behavior_flags_reader` in its registration when the Server
  advertises it, and fails registration with
  `sdk_behavior_flags_reader_registration_mismatch` if the offer is not
  acknowledged. Without tracked turns the worker is not a reader, and a
  Native Server keeps flagged runs away from it. Before any workflow code
  runs, the worker binds each `SdkBehaviorFlagsActivated` event to the turn
  that recorded it and checks that the flags effective at the claimed turn
  equal the claim's `effective_sdk_behavior_flags`. Invalid evidence abandons
  the claim like other invalid tracked history. A flag applies only to turns
  after the one that recorded it, and the activation event is not a replay
  step. This release knows no flags: a claim with an unknown effective flag
  is released through `Client::releaseUnsupportedSdkBehaviorFlag()` as
  `unsupported_sdk_behavior_flag`, keeping its retry budget for a worker that
  knows the flag. The receipt is checked against the claim, and an
  unconfirmed release is logged as
  `worker.sdk_behavior_flag_release_unconfirmed`, never reported as a task
  failure. Queries and update validations refuse such a snapshot with the
  same reason. Offline replay raises `UnsupportedSdkBehaviorFlag` with the
  flag ID and the first affected turn, and a history that ends at the
  recording turn still replays. Go, PHP, Python and Rust readers behave the
  same way.

### Upgrade

- Nothing changes until a Server records a flag. Native release builds do
  not author flags yet (durable-workflow/server#1784), so no run carries one.
- Deploy this release to every PHP workflow worker that negotiates tracked
  turns before flag authoring is turned on, so each one registers as a
  reader.

## [3.53.1] - 2026-12-12

### Fixed

- Replay of a condition wait that was woken by one signal while another was
  received but not yet applied (durable-workflow/server#1750). That task
  records the applied-only signal marker between the satisfied wait and its
  reopen, and replay counted the marker as a step, so the reopen looked like a
  new wait: the next task failed with `NonDeterministicWorkflow` ("Workflow
  reached complete_workflow before consuming its recorded durable history")
  and the run never completed. The marker is now left out before physical
  reopens are joined. Runs whose condition waits began before the Server
  advertised ordered condition input hit it, such as runs carried across a
  Server upgrade.

## [3.53.0] - 2026-12-12

### Added

- Portable activity failure causes (Server #1477). Chain `FailureCause`
  exceptions under an `ActivityFailure` through `previous`, immediate cause
  first. When the Server advertises `activity_failure_cause_chain` version 1,
  the Worker reports them as `failure.causes`: the longest prefix that is made
  of `FailureCause` links, holds at most eight causes, has non-blank types of
  at most 128 bytes and messages of at most 2,048 bytes without U+0000, and
  encodes in at most 16,384 bytes of compact JSON. Strings are never trimmed
  or truncated. Causes never change the reported type, flag or retry. A 409
  `activity_failure_causes_reader_unavailable` or 422
  `invalid_activity_failure_causes` refusal is logged as
  `worker.activity_failure_causes_refused` and the same failure is sent once
  more without causes. Payload protection sends no causes.
- Workflow workers register `activity_failure_cause_chain_reader`, and
  workflow code reads live causes with `ActivityFailed::causes()`, as offline
  replay already does. A history page refused with 409
  `activity_failure_causes_reader_required` abandons that task to its lease.
- `Client::exportPortableWorkflowHistory()` requests and verifies the
  revision-1 `durable-workflow.portable.history-export` envelope and returns
  its exact JSON for `Replayer::replayPortableHistory()`. `Psr18Transport`
  implements the new optional `RawJsonTransport` for it.
- `Client::failActivityTask()` accepts `causes`, a list of
  `ActivityFailureCause`, under the same descriptor, bounds and fallbacks.

### Upgrade

- Causes need Native Server 3.54.0 or later with
  `DW_ACTIVITY_FAILURE_CAUSES_ENABLED` on. On an earlier Server, or with the
  setting off, the Server advertises no descriptor and the Worker sends no
  causes, so nothing changes.
- Roll out in this order: deploy this release to every workflow worker of a
  queue, so each one registers as a reader, then enable
  `DW_ACTIVITY_FAILURE_CAUSES_ENABLED` on Native, then rely on activity workers
  sending causes.

## [3.52.1] - 2026-12-12

### Fixed

- A patch declared in `supportedPatchIds` now keeps the legacy branch and
  records no marker when the Server does not negotiate staged patches, such as
  Native Server before 3.37.0. This matches the Go, Python and Rust SDKs.
  Earlier releases fell back to ordinary `patched()` behaviour there, so a new
  run recorded version `1` and took the new branch before the deployment staged
  the patch. Native 3.37.0 and later negotiate staged patches even with
  `DW_WORKFLOW_TURN_ENROLLMENT` off, and earlier releases already kept the
  legacy branch there.
  Undeclared patch IDs keep ordinary `patched()` behaviour. In a run without
  staged decisions, a declared ID used with `getVersion()` outside the range
  `-1..1` also keeps the ordinary rule instead of failing replay. (#671)

### Upgrade

- Runs that earlier releases started on such a Server keep the decision they
  recorded. A recorded `1` marker replays the new branch and a recorded `-1`
  marker replays the legacy branch. A run reaching the patch for the first time
  after the upgrade takes the legacy branch, as it would with the patch staged
  but not yet active. To take the new branch there, enable workflow turn
  enrollment and stage and activate the patch, or remove the ID from
  `supportedPatchIds` to use ordinary `patched()`. Finish the worker rollout
  before relying on the new rule: during it, an older worker on the queue can
  still record `1` for a new run.

## [3.52.0] - 2026-12-12

### Changed

- The quickstart contract (`docs/quickstart-contract.json`) names the canonical
  `DURABLE_WORKFLOW_SERVER_URL` as its `environment.runtime_url`, matching the
  examples and every other first-party SDK (durable-workflow/.github#621). The
  Laravel HTTP example's README, Compose file, configuration and qualification
  scripts use the same name. `DURABLE_WORKFLOW_RUNTIME_URL` stays an accepted
  alias wherever the SDK and the example configuration read it.

### Security

- `nesbot/carbon` is now required at `^3.15.2`, the first release fixing
  [GHSA-5m4p-gmwq-gpww](https://github.com/advisories/GHSA-5m4p-gmwq-gpww)
  (`CarbonInterval::fromString()` quadratic time) and
  [GHSA-2v85-79j8-g549](https://github.com/advisories/GHSA-2v85-79j8-g549)
  (`isoFormat()` and `translatedFormat()` quadratic time). Carbon 2 support is
  dropped because no Carbon 2 release fixes either advisory. The SDK calls only
  `fromString()`, and 3.51.0 already refuses string durations with more than 32
  parts before Carbon parses them; that bound stays. Every supported Laravel line
  (12.77.0 and later, 13.46.0 and later) already requires Carbon 3, and Carbon
  3.15.2 supports the SDK's PHP 8.1 floor.

### Upgrade

- Applications whose other dependencies hold Carbon at 2.x must move to Carbon
  3.15.2 or later before updating the SDK. Very large string durations with
  millisecond or microsecond parts can convert to different whole seconds on
  Carbon 3 than on Carbon 2 (see the 3.9.0 notes). Before moving workers that
  replay such histories, check those durations or switch to integer seconds.

## [3.51.0] - 2026-12-11

### Added

- `createNamespace()` and `updateNamespace()` take
  `maxWorkflowExecutionTimeoutSeconds` and `maxWorkflowRunTimeoutSeconds`, and
  `NamespaceDescription` reports them. Native Server 3.51.0 applies them to new
  workflow starts: an omitted timeout gets the maximum and a larger one is
  clamped. On update, the default `false` leaves a maximum unchanged, `null`
  clears it, and a positive integer up to 3,153,600,000 sets it.
- The Laravel integration reads the canonical environment names shared by every
  first-party SDK (durable-workflow/.github#621): `DURABLE_WORKFLOW_SERVER_URL`,
  `DURABLE_WORKFLOW_NAMESPACE`, `DURABLE_WORKFLOW_TASK_QUEUE`,
  `DURABLE_WORKFLOW_CLIENT_TOKEN`, `DURABLE_WORKFLOW_WORKER_TOKEN` and the shared
  `DURABLE_WORKFLOW_AUTH_TOKEN`. Every name read before stays supported as an
  alias: `DURABLE_WORKFLOW_RUNTIME_URL` for the Server URL and
  `DURABLE_WORKFLOW_TOKEN` for the shared token. `DURABLE_WORKFLOW_RUNTIME_NAMESPACE`
  is a new alias for the namespace. An empty value counts as unset, and a value
  written directly in `config/durable-workflow.php` still wins over the
  environment. `DurableWorkflow\Bridge\Laravel\EnvironmentVariables` lists the
  names in precedence order. A configuration published by an earlier release keeps
  reading the names it was published with; republish it, or copy its `runtime_url`
  and `namespace` entries from the package configuration, to read the canonical
  names. The plain PHP examples also accept the canonical Server URL and namespace
  names.

### Changed

- Laravel precedence when a canonical name and its alias are both set: the
  canonical name wins. `DURABLE_WORKFLOW_SERVER_URL` now beats
  `DURABLE_WORKFLOW_RUNTIME_URL`, and `DURABLE_WORKFLOW_AUTH_TOKEN` beats
  `DURABLE_WORKFLOW_TOKEN`. Before, a published configuration read only
  `DURABLE_WORKFLOW_RUNTIME_URL`. A role-specific token now overrides the shared
  token for its role, so `DURABLE_WORKFLOW_CLIENT_TOKEN` or
  `DURABLE_WORKFLOW_WORKER_TOKEN` set together with `DURABLE_WORKFLOW_TOKEN` (or
  `DURABLE_WORKFLOW_AUTH_TOKEN`) is accepted instead of refused with "Configure
  either the self-hosted shared Durable Workflow token or scoped client and
  worker tokens, not both." That role uses only its own token, and the other role
  uses the shared token. A shadowed alias must still hold a valid credential.
  Applications that set only one name per setting see no change.
- An empty `DURABLE_WORKFLOW_RUNTIME_URL`, `DURABLE_WORKFLOW_NAMESPACE` or
  `DURABLE_WORKFLOW_TASK_QUEUE` in the package configuration now falls back to
  the next name or the default instead of being passed through as an empty
  setting that fails validation.

### Security

- String durations with more than 32 parts are refused before Carbon parses
  them. `CarbonInterval::fromString()` takes time quadratic in the number of
  parts ([GHSA-5m4p-gmwq-gpww](https://github.com/advisories/GHSA-5m4p-gmwq-gpww)),
  and Carbon 2 has no fixed release. Applications on Carbon 3 should update to
  3.15.2 or later, which also fixes
  [GHSA-2v85-79j8-g549](https://github.com/advisories/GHSA-2v85-79j8-g549).

### Upgrade

- The Laravel bridge requires Laravel 12.77.0 or later on the 12.x line, or
  13.46.0 or later on the 13.x line (`^12.77.0|^13.46.0`). These releases fix
  the framework's December advisories, including `distinct` validation,
  trusted-proxy `X-Forwarded-Prefix` handling, validation message memory use,
  `enforceSameOrigin()` redirects and the `whereRelation()` operator injection
  ([GHSA-4829-mfp9-g3rr](https://github.com/advisories/GHSA-4829-mfp9-g3rr)).
  Upgrade Laravel before updating the SDK in an application using the bridge.
  Embedded-to-service transitions need Workflow 2.51.1 or later, which
  publishes the same floors.

## [3.50.0] - 2026-12-09

### Changed

- A local activity that sets no start-to-close, schedule-to-close or heartbeat
  timeout now gets a start-to-close timeout of
  `WorkflowCommand::DEFAULT_LOCAL_ACTIVITY_START_TO_CLOSE_TIMEOUT` (3,600
  seconds), matching Native's default for a remote activity, so every new
  activity has a finite deadline (durable-workflow/.github#528). Any explicit
  timeout replaces the default, and a cancellation cleanup deadline still caps
  the attempt. A prepared local activity whose original admission recorded no
  timeouts is re-admitted and recovered with its original descriptor, so its
  fingerprint still matches after an upgrade. (#650)

### Added

- `createNamespace()` and `updateNamespace()` take
  `defaultActivityStartToCloseTimeoutSeconds`, and `NamespaceDescription`
  reports it. Native records it as the start-to-close timeout of a newly
  scheduled activity that sets no start-to-close, schedule-to-close or
  heartbeat timeout. On update, the default `false` leaves it unchanged, `null`
  restores the Server default of 3,600 seconds, and a positive integer sets it.
  Already scheduled activities keep their recorded deadline.

## [3.49.0] - 2026-12-08

### Security

- Workers send their registration token with lease requests, continuation
  history, the fleet heartbeat and worker-session requests when the Server
  advertises `lease_registration_token`. Native Server 3.50.0 requires the
  token from every worker by default, so upgrade workers before the Server.
  Against an older Server the worker sends no token and behaves as before.

## [3.48.1] - 2026-12-07

### Fixed

- Activity continuations leave new `sideEffect()` callbacks for the claimed
  workflow task, preventing an extra invocation during speculation (#644).

## [3.48.0] - 2026-12-07

### Added

- `Replayer::replayPortableHistory()` verifies and replays complete revision-1
  portable history exports offline. For recorded remote activity failures,
  `ActivityFailed::causes()` returns the application-authored causes in their
  original order (#640).

## [3.47.1] - 2026-12-06

### Fixed

- Explicit legacy history export requests now require the legacy export schema
  and the requested revision. A portable envelope with the same revision is
  rejected (#635).

### Documentation

- The SDK guides and package description focus on self-hosted Durable Workflow
  Server.

## [3.47.0] - 2026-12-05

### Added

- Managed PHP workers can register the staged patches they understand with
  `supportedPatchIds`. On Native Server queues with tracked workflow turns,
  they replay the recorded patch decision and release incompatible work
  for a worker that supports it (#625).

### Upgrade

- The Laravel 13 bridge requires Laravel 13.44.1 or later for the framework's
  numeric validation security fix. Upgrade Laravel before updating the SDK in an
  application using the bridge. [Laravel advisory](https://github.com/advisories/GHSA-c25c-x5r7-2v5m)

## [3.46.1] - 2026-12-03

### Upgrade

- If your app still uses configuration cached on 3.46.0 without publishing the
  SDK config, run `php artisan config:cache` again after updating.

### Fixed

- A fresh Laravel app discovers handlers in `app/Workflows` and `app/Activities`
  before publishing the SDK configuration. Existing apps with their own
  configuration keep their selected handlers and discovery paths (#620).

## [3.46.0] - 2026-12-03

### Added

- `childWorkflow()`, `deferChildWorkflow()` and `ChildWorkflowHandle::await()`
  accept `resultKind`. A recorded child result of another kind fails the
  workflow task with `payload_type_mismatch` at its `ChildRunCompleted`
  sequence and leaves the run open for a compatible worker (#610).
- `signals()` and `updates()` accept an optional kind for the first argument,
  or an array of field names to kinds for a record argument. A committed value
  of another kind fails the workflow task at its `SignalReceived` or
  `UpdateAccepted` sequence (#610).
- Workflow-task failures with reason `payload_type_mismatch` send
  `failure.codec_error`: `value_kind_mismatch`,
  `external_payload_sha256_mismatch` or `payload_decode_failed` (#610).

### Fixed

- An activity, child-workflow or side-effect result in history that the
  worker can't decode or open now fails the workflow task with
  `payload_type_mismatch` at that event's sequence. It no longer fails the
  workflow, and workflow code can't catch it (#610).
- An external payload in workflow history whose bytes don't match its recorded
  SHA-256 now fails the claimed workflow task at that event's sequence with
  `payload_type_mismatch`. The worker no longer abandons the claimed task until
  its lease expires. Restoring the original object lets the next attempt
  complete the same run (#610).

## [3.45.1] - 2026-12-03

### Fixed

- A worker that receives SIGINT or SIGTERM while an activity poll is in flight
  no longer starts the activity that poll then delivers. It stops that claim's
  lease maintenance, logs `worker.shutdown_claim_unstarted` and deregisters, so
  the Server retries the attempt as `worker_deregistered` with the same
  activity identity. Before, the worker ran the callback after shutdown had
  started. This applies to `Worker::run()` and to the Laravel and Symfony
  worker commands (#611).

### Added

- `scripts/ci/worker-lifecycle/run.py` runs the seven shared worker
  lifecycle cases against an installed SDK and published Server and writes
  receipts for the `.github` lifecycle validator. The `Published worker
  lifecycle` workflow runs it in CI (#611).

## [3.45.0] - 2026-12-03

### Upgrade

- Workflow starts no longer default to a ten-minute run timeout and a one-hour
  execution timeout. Callers that relied on either cutoff must now set it
  explicitly, for example `runTimeoutSeconds: 600` and
  `executionTimeoutSeconds: 3600`, including in Laravel `WorkflowStartOptions`
  (#576).
- A custom client bound to `WorkflowClientInterface` in Laravel keeps the
  3600-second execution and 600-second run fallback until it implements
  `WorkflowClientWithOptionalTimeouts` (#576).

### Added

- `WorkflowClientWithOptionalTimeouts` extends `WorkflowClientInterface` with a
  `startWorkflow()` that accepts unset run and execution timeouts. `Client`,
  `WorkflowClientFake` and the client that the Laravel bridge binds to
  `WorkflowClientInterface` implement it (#576).
- `WorkflowClientFake` and `LaravelWorkflowClientFake` record each start's
  timeouts, with `null` for an unset timeout, and
  `assertWorkflowStartTimeouts()` checks them (#576).

### Changed

- `startWorkflow()`, `signalWithStart()`, `prepareSignalWithStart()` and the
  Laravel bridge's `start()` leave the run and execution timeouts unset unless
  the caller sets them, and the request omits both fields. An unset timeout has
  no deadline unless the namespace sets a maximum (#576).
- Explicit timeouts are sent as given. A timeout of `0` does not mean
  unbounded: the Server rejects the start with a 422 validation error and
  creates no run. Leave the option unset for no deadline (#576).
- `WorkflowClientInterface::startWorkflow()` keeps its integer timeout
  parameters and defaults, so existing implementations still load. When the
  Laravel bridge is bound to a client that implements only
  `WorkflowClientInterface`, it still passes 3600 and 600 for unset timeouts
  (#576).

## [3.44.0] - 2026-12-03

### Changed

- Update handlers never run on replay. Workflow code reads committed update
  and signal arguments from history through `updates()` and `signals()`, so
  removing, retyping, or changing an update handler doesn't affect runs that
  already recorded its updates (#602).
- When a newly claimed update's argument envelope doesn't decode, or its
  arguments don't bind to the handler's declared parameter types, the worker
  fails that update instead of the workflow task. The non-retryable
  `fail_update` has exception type `update_argument_decode_failed` and a fixed
  message that never includes the submitted value. The handler doesn't run,
  and the workflow run continues. A missing or unavailable payload key still
  fails the workflow task, and an exception thrown by the handler after its
  arguments bind is still the handler's own failure (#602).
- With payload protection on Native Server 3.35.0, a refused update is
  recorded and returned as the generic protected update failure, without the
  `update_argument_decode_failed` exception type, until Native preserves that
  code
  ([durable-workflow/server#1508](https://github.com/durable-workflow/server/issues/1508)).
- When `updates()` or `signals()` reads a committed update or signal payload
  that this worker can't decode or open, for example one written under a
  payload key or codec the worker doesn't have, the workflow task fails with
  `payload_type_mismatch` and that event's history sequence instead of
  failing the workflow run. The failure is fenced to the claimed task, and its
  fixed message never includes the payload or the workflow or message name.
  Workflow code can't catch or replace it, including when the code then
  diverges from history. The run stays open for a compatible worker (#602).

## [3.43.0] - 2026-12-03

### Upgrade

- Use PHP 8.2 or newer with the Laravel 12 bridge and PHP 8.3 or newer with
  the Laravel 13 bridge. The core SDK supports PHP 8.1 and later PHP 8 releases.
- In production, workers require a current handler cache when
  `durable-workflow.discover` or `durable-workflow.warn_unregistered_handlers_in`
  contains directories. After deploying the code and configuration, run
  `php artisan durable-workflow:cache` or `php artisan optimize` before starting
  `php artisan durable-workflow:work` (also available as `durable-workflow:worker`).

### Security

- Workers with payload protection use fixed failure messages and omit PHP
  exception traces when reporting failures to Server. Task fences, failure
  types, retryability, and history sequences are still reported (#597).
- The Laravel bridge requires Laravel 12.74.0 or 13.43.0, or a later release
  of the same major (`^12.74.0|^13.43.0`). These floors include the fixes for
  [GHSA-cq3g-fj94-c8p3](https://github.com/advisories/GHSA-cq3g-fj94-c8p3) and
  [GHSA-8h64-cpq2-9h2g](https://github.com/advisories/GHSA-8h64-cpq2-9h2g).
  On older Laravel releases the bridge's service provider throws during
  registration with an upgrade message, so the application does not boot.
  Update Laravel before updating the SDK (#599).

### Laravel

- Use `DurableWorkflow::signalUrl()` to create expiring links for a specific
  workflow run. GET and HEAD show a confirmation page. POST delivers the
  signal with a durable request ID so repeated submissions record it once.
  Delivery requires a Server that deduplicates command request IDs; otherwise
  POST returns HTTP 501. The route is registered by default. Set
  `durable-workflow.signal_urls.enabled` to `false` to turn it off (#571).
- Failed signed-link deliveries log the workflow ID, run ID, signal, and
  reason. Signal arguments and signatures stay out of diagnostic logs (#593).

### Activity failures

- When application code wraps an `ActivityFailure`, the innermost classified
  cause supplies the reported failure type, message, and details. Retries
  stop if any classified cause is non-retryable. `ActivityFailure` accepts the
  original exception as `previous:` and any Avro value, including a scalar, as
  details. Exceptions with no classified cause still report their class name
  (#580).
- On Native servers that advertise local activity failure details v1, the
  worker can record an `ActivityFailure` with bounded Avro details. The
  workflow sees the same details in the first catch and on cold replay (#549).

### Changed

- When an activity result cannot be converted to a workflow's declared
  `resultKind`, the worker now fails the workflow task before the workflow
  receives the result. The fenced failure reports `payload_type_mismatch`
  and the history sequence, so a compatible worker can resume the original
  run. Workflows that omit `resultKind` keep their existing behavior (#592).

## [3.42.1] - 2026-12-02

### Fixed

- Activities fail without retrying when their arguments cannot bind to the
  handler. A TypeError thrown by the handler still follows its retry policy (#551).
- Laravel clients can start workflows by explicitly registered class or workflow
  type before a discovery cache is generated (#588).
- Laravel names the handler cache and its clear command when an existing cache
  hides a newly added workflow class (#589).

## [3.42.0] - 2026-12-02

### Laravel

- Connect to `dw server:start-dev` from Laravel's local environment with the
  default loopback URL and no credential setup. An authentication refusal
  names the credential variable for the client or worker (#575).
- Start the Artisan worker with `php artisan durable-workflow:work`. Set its
  ID and poll timeout through environment variables or command options. The
  previous `durable-workflow:worker` name remains an alias in this major (#573).
- Start workflows by their registered type, including workflows served by
  another language. Use a workflow ID to signal, query, update, or cancel
  through the Laravel client and facade (#572).
- Publish the configuration to discover handlers under `app/Workflows` and
  `app/Activities`. Use `php artisan optimize` to cache the registry for
  production. Explicit handler lists remain supported, and an optional
  startup warning names attributed classes outside the registry (#574, #556).

## [3.41.1] - 2026-12-02

### Fixed

- Invalid workflow command payloads raise a catchable `CodecException` at the
  workflow call before a command is recorded (#550).
- A worker keeps polling after the Server rejects a workflow-task completion
  with HTTP 422. It logs the workflow and rejection, then lets the task lease
  expire (#569).

## [3.41.0] - 2026-12-02

### Added

- Catch `ActivityTimedOut` in workflow code to handle an activity deadline.
  It extends `ActivityFailed` and exposes the recorded `ActivityTimeoutKind`
  for schedule to start, start to close, schedule to close, or heartbeat
  deadlines. Older histories without a recorded kind leave it unset (#552).

### Changed

- Laravel and Symfony use the shared `default` queue when no queue is
  configured. Set `DURABLE_WORKFLOW_TASK_QUEUE=php-workers` before updating
  an application that relies on the previous implicit queue. Explicit
  settings take precedence, and Symfony reports the queue and registered
  types on worker startup (#557).

## [3.40.0] - 2026-12-02

### Added

- Iterate, count and read offsets on decoded Avro maps. A worker passes a
  shallow PHP array to handlers with `array` parameters. Use `AvroMapValue`
  to keep an empty map or the original string keys when forwarding a map (#548).
- Throw `ActivityFailure` from PHP activities to report a portable failure type
  and mark it non-retryable. Remote failures can attach Avro details (#549).

### Changed

- Local activity retry policies match the exact reported type. If a policy
  lists a short PHP exception class name, use the fully qualified name.

## [3.39.0] - 2026-12-02

### Added

- The worker registers `condition_wait_resolution_clock`
  (durable-workflow/.github#525, server#1424). On a lease that allows it, a new
  root condition wait records the `task_start_v1` policy, and every reopen of
  the same occurrence keeps it. The task that first runs past a marked wait,
  whatever resumed it, confirms the exact physical wait
  (`condition_wait_resolution_clock_wait_id`) on its completion, or on the
  retained scope checkpoint when that commits first. It confirms even when it
  has no new commands. A wait whose continuation already committed is never
  confirmed late. `replayNow()` then returns the instant the task bound to that
  wait, on the first execution and on replay; without one it keeps its value.
  An ordered-input wait resolved as satisfied uses the instant bound to it.
  A Server that refuses the bare confirmation (`422 validation_failed` on
  `commands`) gets the earlier waiting-for-history report instead.
- Replay reads a valid v1 `condition_wait_resolution_clock` on
  `ConditionWaitSatisfied`. An absent value keeps the previous clock. A value
  that is not a v1 object, names another wait, follows a duplicated opening,
  predates its opening, comes from reused evidence, or belongs to an
  ordered-input wait without the policy makes the clock unavailable, as Core
  does.
- `Client::completeWorkflowTask()` accepts `conditionWaitResolutionClockWaitId`.
- A `condition_wait_resolution_clock_*` refusal no longer stops the Worker. It
  logs `worker.claim_aborted` with the reason, leaves the claim to its lease and
  keeps polling. When Core refuses a retained scope checkpoint or local
  activity preparation with `condition_wait_resolution_clock_requires_completion`,
  the Worker completes the task with its commands and the confirmation instead.
- A claim that confirmed a wait and has no commands yet completes with the
  bare confirmation instead of crossing a mid-claim boundary: a scope opening
  or delivery, a cooperative cancellation refresh (including one observed
  inside a local callback), prepared local admission or a root cancellation
  delivery at a later call. A cancellation delivered at the wait itself is not
  a satisfaction and carries no confirmation. The next claim replays the
  settled wait and reaches the boundary again.

## [3.38.0] - 2026-12-02

### Changed

- A worker that omits `enableActivityContinuation` uses activity workflow
  continuation v2 when the Server advertises it and the registration
  negotiated sticky history suffixes (server#1435). In every other case,
  including after the Server refuses version 2, it keeps the ordinary activity
  completion and never uses version 1. An explicit `true` keeps version 1 as
  the fallback, and an explicit `false` keeps the ordinary completion. The
  option is now `?bool` with a `null` default. Recorded history is unchanged,
  so runs replay across the upgrade in both directions. Pass `false` to keep
  the previous behavior. See the
  [worker guide](docs/portal/build/workers.md#activity-continuations).
- `Worker::create()` accepts `enableActivityContinuation`. Laravel and Symfony
  workers read it from `worker.activity_continuation`, which Laravel's
  published configuration fills from `DURABLE_WORKFLOW_ACTIVITY_CONTINUATION`.
- A worker with payload protection or without activities no longer asks for a
  continuation tail on workflow task completions.

## [3.37.0] - 2026-12-01

### Changed

- A scalar condition wait no longer reads the `ConditionWaitSatisfied` time,
  which the Server records only when the next workflow task completes. After
  `waitCondition()` returns `true`, `WorkflowContext::replayNow()` keeps the
  value it had before the wait on the first execution and on replay. An
  unavailable clock stays unavailable. This follows the portable replay clock
  contract (durable-workflow/.github#215).
- A condition timeout reads the recorded time of its fired condition-timeout
  timer, including Native Server histories that record only `TimerFired`.
  Ordered-input timeouts, zero timeouts and a Core `ConditionWaitTimedOut` at
  a different instant keep the value from before the wait. Missing,
  duplicated or mismatched timer evidence leaves the clock unavailable.

**Upgrading:** a run that is in flight when you upgrade and reads the clock
after a satisfied condition wait replays the value from before the wait, not
the `ConditionWaitSatisfied` time. If that read decided a durable command,
guard the code with a workflow version marker or drain those runs first.

## [3.36.0] - 2026-12-01

### Added

- The replay clock advances to the recorded selection decision when
  `WorkflowContext::select()` returns its validated winner. Later completions
  from other members leave that clock value unchanged (#539).
  Existing workflows that branch on the clock being unavailable at this
  step should pin the old branch with a workflow version marker.

## [3.35.3] - 2026-12-01

### Fixed

- Managed-worker payload downloads now negotiate gzip with servers that support it.
  The configured transfer deadline, decoded byte limit, and payload checksum
  verification still apply (#537).

## [3.35.2] - 2026-12-01

### Fixed

- A managed worker can retry the original task poll if a supervised external
  payload download times out after HTTP 200 and a partial response body. The
  worker discards incomplete bytes and keeps the configured transfer deadline
  (#535).

## [3.35.1] - 2026-12-01

### Fixed

- A managed worker can retry an admitted task when the connection drops before
  an external payload download returns response headers. The retry preserves the
  original poll identity and uses the configured payload transfer deadline (#532).

## [3.35.0]

### Added

- `PayloadProtection` enables opt-in ProtectedValue v1 Avro payloads with
  application-held namespace keys. Supported values stay encrypted through
  Native Server task delivery, durable histories and external storage.
  The developer portal includes a runnable key rotation guide.
  (durable-workflow/.github#217)

## [3.34.0] - 2026-11-29

### Added

- `all()` and `parallel()` accept explicit policies to cancel eligible siblings
  after the first failure or return every member's outcome. The worker
  negotiates the selected policies with Server before authoring or replaying
  those groups. (durable-workflow/.github#232)

## [3.33.0] - 2026-11-28

### Added

- `enableActivityContinuation` consumes activity workflow continuation v2
  (#500, server#1181) when a native Server advertises it. Version 2 is
  preferred over version 1, and version 1 stays the fallback. The worker seeds
  its sticky cache from the `continuation_tail` a workflow task completion
  returns. It then speculates the next workflow task from the cache plus its
  own activity result, with no history request. Each accepted answer's tail
  keeps the cache exact. The answer can carry the next activity, which runs in
  the same tick. A tail that does not continue the cache evicts the entry. An
  omitted tail keeps the old boundary, and the leased activity completes the
  ordinary way. An empty tail at the boundary keeps the entry, and each
  appended tail renews the entry's TTL. Declines process the carried workflow poll, and refusals send
  the ordinary completion with the same poll. An unknown outcome resends the
  identical v2 request. A malformed `v2` member disables version 2 only. The
  option stays off by default. Continuations are unqualified and may cost
  throughput until the server#1181 benchmark passes. See the
  [worker guide](docs/portal/build/workers.md#activity-continuation-version-2).

### Security

- Updated the Laravel example's locked Symfony packages for upstream advisories
  (#502).

## [3.32.0] - 2026-11-26

### Fixed

- A managed Worker no longer exits when the Server answers a generic HTTP 500,
  502, 503 or 504 (cloud#752). During a database failover native Server
  answered an activity poll with 500 `server_error`, which the Worker treated as
  fatal, so `run()` threw and the process exited. Such an answer, with no
  reason or only `server_error`, is now an outage, like a reset connection.
  Polls keep their poll request ID. Worker, workflow-task and activity
  heartbeats, completions, failure reports and query answers are repeated with
  the same task, attempt and lease, so the Server's lease fence decides any copy
  it already recorded. A repeated failure report or query answer refused with a
  409 for the same task is settled (`worker.outcome_already_settled`). Retries
  use the bounded, jittered schedule (0.25 s doubling to 4 s) and honour
  `Retry-After` as delta-seconds or an HTTP-date, capped at 60 s.
  `Psr18Transport` now keeps an error response's `Retry-After` header.
  `TransientFailure::retryAfterSeconds()` reads it. An explicit
  `retryable: false`, 4xx refusals, typed refusals, task-offer 409 refusals,
  storage admission and the completion size limits are unchanged. See
  "Worker resilience" in the SDK reference.
- With `enableCooperativeCancellation`, a supervised remote activity's
  `heartbeat()` now rides out the same transient Server errors (cloud#752,
  following sdk-php#492). A 500 `server_error`, a 503 or a reset connection
  previously abandoned the activity's claim. The heartbeat is now repeated with
  the same task, attempt, lease and details on the shared schedule, honouring
  `Retry-After`. Its reply must still match the original task, attempt and
  lease and allow the activity to continue. A definitive refusal, a fence
  mismatch, shutdown, a lost activity lease or the cooperative cleanup deadline
  still stops the activity.
- Cluster info retries during Worker startup now honour a `Retry-After` header,
  not only a `retry_after_seconds` body field.

### Added

- `WorkflowContext::logger()` returns a replay-aware PSR-3 logger. It writes
  through the Worker's configured logger only when workflow code runs past
  committed history, so each line is written once per step instead of once per
  workflow task, and adds `namespace`, `workflow_type`, `workflow_id` and
  `workflow_run_id` to its context. Lines are written after the Worker submits
  the workflow task that ran the code: superseded, speculative or refused
  replays write nothing, and code parked on a pending child or operation handle
  logs once, in the task that moves past it. `WorkflowContext::replayState()`
  returns `WorkflowReplayState::Replaying`, `Executing` or `Unavailable`, and
  `isReplaying()` is its boolean form. `Replayer::useWorkflowLogger()` routes
  the logger; the Worker writes the lines after a submitted task is accepted.
  Logger failures never affect the workflow.

- `WorkflowContext::replayNow()` is available at ordinary workflow entry,
  before any durable step. It returns the run's entry instant from the
  workflow task's `replay_clock` (`durable-workflow.worker-replay-clock/v1`,
  sent by Server 3.6.0 and later): the run's canonical start, or the original
  start a redrive replays from. The value is the same on every replay and every
  lease. The first consumed durable boundary replaces it as before. A task
  without a valid carrier for its own run, or whose `source` disagrees with
  whether the history is a redrive, keeps the clock unavailable at entry, and
  a redrive entry already proved from history is unchanged. The carrier must
  have exactly the four v1 keys. Step times still come from history; only the
  entry value comes from the task. An unhandled `ReplayClockUnavailable` fails
  the workflow, as before. Query handlers, update handlers and update
  validators read a history snapshot rather than re-running the workflow body,
  so they are unaffected and their `replayNow()` stays unavailable. An ordinary
  run whose `WorkflowStarted` names another run ignores the carrier. `WorkerTestHarness::runWorkflow()` accepts the carrier
  as `replay_clock` in its task argument; it applies only when the task has the
  matching `run_id` and its history has exactly one `WorkflowStarted`, so with
  the default empty history the clock stays unavailable at entry
  (durable-workflow/.github#215).
- Workers accept ordered `interceptors` around workflow tasks, activities and
  query tasks, with the task context the Python SDK exposes. The first
  interceptor is the outermost wrapper; extend `PassthroughWorkerInterceptor`
  to implement only some hooks. Workflow-task interceptors see whether the task
  replays a committed history prefix and cannot change the submitted commands,
  swap the task or hide a workflow-code failure. Class names resolve from the
  worker's PSR-11 container, and Laravel and Symfony service mode read them
  from `worker.interceptors`. With interceptors configured,
  `enableActivityContinuation` keeps the ordinary activity completion so every
  workflow task is wrapped. `WorkflowTaskInterceptorContext::replayState()`
  reports the task's replay state as a `WorkflowReplayState`.
  `executeUpdateValidation()` wraps update validation tasks; it observes the
  validator's decision through a read-only `UpdateValidationOutcome` and
  cannot change it, and an interceptor failure or `$next` violation answers
  the task with `update_validation_worker_failed`.
  ([Durable Workflow #226](https://github.com/durable-workflow/.github/issues/226))
- Update validators. `#[UpdateValidator('update-name')]`, or
  `Worker::registerUpdateValidator()`, declares a validator that the Server
  runs through the worker before an update is accepted. The worker advertises
  `update_validators` and `update_validation_tasks`, polls workflow and update
  validation tasks together, runs only the validator against committed
  history, and approves or rejects the update. Throwing or returning `false`
  rejects it with `update_validator_rejected` before anything is accepted. A
  validator that tries to schedule durable work is refused with
  `UpdateValidatorCommandRefused`. Registration is refused when the Server
  doesn't advertise synchronous update validation. `UpdateFailed` gains
  `rejectedByValidator()`, `validationFailed()` and `validationErrors()`.
  `Client::registerWorker()` accepts non-empty `update_validators` with the
  `update_validation_tasks` capability.

### Changed

- The timeout-cleanup marker `failure.interruption: "timeout_cleanup"` is sent
  only for the delivered interruption for the run's root request: the exact
  `WorkflowTimeoutCleanupRequested` the worker raised into workflow code, with
  `cause: timeout`, no parent request, no scope, and this run's ID. An
  exception built with `WorkflowCancelled::forContext()` or a copied context
  is no longer marked and records failed cleanup. This matches the portable
  contract and the Rust and Python workers.
  ([Server #1201](https://github.com/durable-workflow/server/issues/1201))

### Upgrade notes

- `replayNow()` now returns the run's start time when it is read at workflow
  entry, before any durable step, whenever the Server sends the task's
  `replay_clock` entry instant (Server 3.6.0 and later). Earlier SDK releases
  reported the clock as unavailable there. A running workflow whose code
  catches that unavailable error at entry and branches on it will take the
  other branch when it replays on the new SDK, which can change its next
  commands. The same happens during a rolling deploy that mixes SDK versions,
  or when the Server is upgraded to 3.6.0 under 3.32.0 workers. Before
  upgrading workers, put such code behind workflow versioning (a version
  marker or a new workflow type) or let those runs finish. Code that reads the
  clock only after a durable step, or never catches the error, is unaffected.
  PHP query handlers, update handlers and update validators don't re-run the
  workflow body, so their `replayNow()` stays unavailable on every Server and
  they don't need the clock that newer Servers also send on query and
  validation tasks ([Server #1338](https://github.com/durable-workflow/server/pull/1338)).
- Server admits a start with `timeout_cleanup_seconds` when at least one live
  worker on its task queue advertises `timeout_cleanup`. It doesn't check the
  other workers, and any of them can claim the cleanup turn. Server refuses the
  cleanup marker from a worker that didn't advertise the capability, so an
  escaped interruption there is recorded as `failed` or `expired`. But a worker
  without timeout-cleanup support may never see the interruption: if its
  workflow code returns, the run is recorded as cleanup `completed` although no
  cleanup ran. Before starting opted-in runs on a queue, upgrade every worker
  on it to a supporting SDK with cooperative cancellation enabled: PHP SDK
  3.31.0 or later (3.32.0 or later for the stricter marker rule under
  "Changed"), Rust SDK 4.25.0, Python SDK 2.24.0.
- A managed Worker no longer stops when the Server answers a plain HTTP 500, or
  a 500, 502, 503 or 504 that names only `server_error`: it retries the request
  as a transient outage (see "Fixed"). A supervisor that relied on the process
  exiting on such an answer should watch the `worker.retrying` warnings and the
  `worker.outage_persisting` error, logged once an outage has lasted 60 s and
  then every 5 minutes.

## [3.31.0] - 2026-11-25

### Added

- `ActivityContext::lastHeartbeatCheckpoint()` returns the last acknowledged
  heartbeat checkpoint that a retry attempt receives from earlier attempts of
  the same activity execution, with `lastHeartbeatDetails()`,
  `lastHeartbeatAt()` and `heartbeatResumeVersion()`. Workers register the
  `activity_heartbeat_resume` capability. A Server or claim without the
  version 1 contract, local activities and Server-free tests throw
  `ActivityHeartbeatResumeUnavailable` instead of reporting an empty
  checkpoint. Heartbeats sent by the running attempt never change the received
  snapshot. ([.github #218](https://github.com/durable-workflow/.github/issues/218))
- Workers with cooperative cancellation enabled advertise the `timeout_cleanup`
  capability, version 1. A native Server can then admit starts that reserve
  time for deadline-triggered timeout cleanup on their queue. When workflow
  code lets the delivered `WorkflowTimeoutCleanupRequested` escape, the
  `fail_workflow` command carries `failure.interruption: "timeout_cleanup"`,
  and the Server records the cleanup as completed. Other failures still record
  failed cleanup. Workers without cooperative cancellation are unchanged.
  ([Server #1201](https://github.com/durable-workflow/server/issues/1201))

## [3.30.0] - 2026-11-24

### Added

- Workers receive tasks through signed offers when Native Server 3.28.0 or
  later advertises `task_delivery_offers` at registration. A worker accepts an
  offer before running the task, and repeats the exact acceptance after a lost
  response instead of waiting for the lease to expire. A refusal for a task
  that another worker took, whose lease ended, or whose poll is bound to
  another offer releases the offer and starts a new poll. An unconfirmed
  acceptance is released after the offer's deadline. If the Server stops
  serving offers before a task is selected, the worker falls back to ordinary
  polling. Servers that do not advertise offers keep the existing poll path.
  ([Server #931](https://github.com/durable-workflow/server/issues/931))

## [3.29.0] - 2026-11-24

### Fixed

- On a compatible Native Server with ordered condition authoring enabled,
  timed conditions evaluate signal effects in durable receipt order before
  the original timer fires. Replay preserves the first satisfied prefix.
  In a selection, that prefix can win before a competing child completes
  or fails. Existing waits retain their recorded outcome.
  ([Durable Workflow #230](https://github.com/durable-workflow/.github/issues/230))

## [3.28.0] - 2026-11-23

### Added

- Workers can report a durable wait for a selected child workflow or a child-only
  `all()` member when the Server advertises `selection_child_await`. Cold replay
  reports when it consumes the original handle, so Server can recover a missing
  parent wake-up.

### Fixed

- A selected condition retains its original group member when it reopens at a
  later history position. Replay uses the original operation identity when that
  condition wins. (durable-workflow/workflow#1233)

## [3.27.0] - 2026-11-23

### Added

- A workflow can use `ContinueAsNewTargetBuild::Promoted` to put its successor
  on the queue's eligible promoted build. The worker checks the capability on
  its current registration. Plain continue-as-new keeps the predecessor's
  build. When no promotion is eligible, the worker reports the refusal through
  the normal workflow-task retry path. (durable-workflow/workflow#880)

## [3.26.0] - 2026-11-23

### Added

- Workers can replay reopened conditions inside `all()` when native Server
  advertises `grouped_condition_waits` at registration. A false wake can
  replace the physical wait while keeping its original group position.
  Upgrade every worker eligible for these workflows before authoring
  grouped conditions. (durable-workflow/server#1142)

## [3.25.0] - 2026-11-23

### Added

- PHP workers can pass `workflow_id` when starting a child on a runtime that
  advertises `child_workflow_explicit_id`. The requested instance ID is stable
  across child retries and continue-as-new. Replay verifies it against the
  scheduled child and preserves the separate run and call IDs. (#850)

## [3.24.2] - 2026-11-23

### Fixed

- Replay mismatches report the authored PHP function or method, filename and
  source line when the worker can identify the suspended call. Offline replay
  exposes the same location through `NonDeterministicWorkflow::workflowSource()`.

## [3.24.1] - 2026-11-21

### Fixed

- A worker handles a workflow lease already delivered with a task completion
  before making another query poll. Query polling still gets a turn under
  sustained activity (#460).

## [3.24.0] - 2026-11-21

### Added

- `listWorkflows()` and `iterateWorkflows()` accept an optional `taskAttention`
  filter on Servers that advertise `task_attention_workflow_list`. The SDK
  checks that the Server applied the selection on each page.

## [3.23.2] - 2026-11-21

### Fixed

- The client rejects request path identifiers with a `.` or `..` segment
  before sending them. Names such as `nightly.v2` and `...` still work (#444).

## [3.23.1] - 2026-11-21

### Fixed

- A Worker keeps its original poll request ID and retries with backoff when
  cURL times out while receiving a successful poll response (#453). The
  per-request deadline still applies even if progress bytes have arrived.

## [3.23.0] - 2026-11-21

### Fixed

- An outage of `GET /api/cluster/info` no longer stops a managed Worker.
  Previously a plain 500 from it, read before a workflow-task completion for
  the payload policy, ended `Worker::run()`. Cluster info is read-only, so a
  refused, reset or timed-out connection and any 5xx or 429 (unless
  `retryable: false`) are retried with the shared jittered schedule and
  reported as `worker.outage_persisting` when they last. Startup discovery
  waits like registration. The transport keeps the last discovered payload
  policy through an outage and tries discovery again later. Without one, the
  request that needed it is not sent and is retried. Authentication and
  authorization refusals still stop the Worker.
- A completion refused for its size (`413 payload_too_large`) no longer stops
  the Worker. The Server's inline limit can be lowered while the Worker holds
  an older payload policy. The Worker drops that policy, reads it again,
  encodes the same outcome under it (externalising what the new limit
  requires) and sends it once more, without recomputing the result. A
  discovery outage then is retried under the outage rules. An activity result
  that is still too large is reported as a non-retryable failure whose
  `failure.type` and `failure.class` are `ActivityResultTooLarge`, as in the
  other SDKs.
- A managed Worker no longer exits on a transient Server or network outage
  (#448). For example, native Server answers `503 storage_unavailable` while
  its database warms up. Polls retry untyped transients with the poll's
  identity kept, and `Worker::run()` absorbs a transient failure that escapes a
  tick (a completion, for example), using the shared jittered schedule (0.25 s
  doubling to a 4 s cap). Authentication, authorization, protocol refusals and
  explicit `retryable: false` still stop the Worker, after a
  `worker.fatal_failure` diagnostic.
- A Worker started while the Server is down or warming up waits for it.
  Registration retries refused or reset connections, empty replies, bodiless
  502/503/504 answers from a load balancer, and `503 storage_unavailable` /
  `backend_unavailable`. Registration is idempotent: Server 3.17.0 accepts the
  same worker ID registering again. An outage lasting 60 s is reported once as
  a `worker.outage_persisting` error, then every 5 minutes until a request
  succeeds.
- A completion that meets an untyped outage is retried with the same attempt
  fence, inside the claim's lease, instead of being reported as an activity
  failure. A duplicate of a completion the Server already committed (Server
  3.17.0: `409 stale_attempt`, `recorded: false`, attempt `completed`) counts as
  committed. A result that cannot be published in time is logged
  (`worker.outcome_unpublished`) and left to the Server's lease handling.

### Fixed

- An activity worker no longer drops a claimed task when the lease renewal at
  activity start is slow or fails transiently (#445). The worker keeps working
  under the poll's original lease, charged conservatively from the poll's own
  start, and retries renewal in the background inside that lease, using the
  schedule all SDKs share: 0.25 s doubling to a 4 s cap, with full random
  jitter. Previously one renewal over the
  5 s start deadline dropped the claim silently; the Server held the attempt
  for its full lease and then failed it.
- A claim that the Worker's lease maintenance cannot keep (the helper fails or
  times out, or renewal stays unavailable until only a reserve of
  min(10 s, a fifth of the grant) is left) is released explicitly through the
  Server, only after its execution has stopped and before the grant ends, as a
  retryable activity failure with type (reason code) `worker_lost`, the same in
  every SDK, and class `DurableWorkflow\Worker\ActivityWorkerLost`,
  never dropped silently. If execution can't be confirmed stopped in time,
  nothing is sent and the Server's lease expiry records `lease_expired`. When
  the Server itself refused the renewal (any 4xx, such as a cancelled run or
  activity), cancelled, expired or timed out the attempt, it already owns the
  outcome and nothing is sent.
- Lease renewals no longer read `/api/cluster/info` (about 44 KB on native
  Server) before every renewal; the Worker's registration already discovered
  `activity_lease_renewal`.

### Added

- `ActivityFailed::leaseLossReason()` returns `lease_expired` or
  `worker_deregistered` (settled by the Server), `worker_lost` (released by a
  Worker), or null. Retrying on these is the caller's choice: the default
  activity retry policy is unchanged, because retrying a non-idempotent
  activity by default could repeat its side effects.

### Changed

- The default transport asks for gzip on every request when it owns a Guzzle
  client with cURL and zlib, and decodes a gzip body a custom client left
  encoded. Servers that compress (PHP Server, and native Server with its
  response compression) then send several times fewer bytes.
- Worker requests send `X-Durable-Workflow-Server-Capabilities-Digest`. A
  Server that supports it replaces repeated `server_capabilities` objects
  (about 17 KB on native, sent on every worker answer and again inside
  carried polls) with their digest, and the transport restores the held object
  before any caller sees the answer. Older Servers ignore the header. An
  answer naming a digest the transport does not hold is recovered without
  repeating any request that may have changed state: that answer is kept as
  received (a completion's answer can carry the next leased task), the
  capabilities are read from `GET /api/cluster/info`, and the held pair is
  forgotten. Only a task poll is sent again without the header. A digest in
  an error body never replaces the HTTP error.
- A gzip response is inflated by the transport within a decoded-size limit
  (`Psr18Transport` `maxDecodedResponseBytes`; by default 32 MiB, or a quarter
  of `memory_limit` when that is lower). A larger body fails with
  `DurableWorkflow\Exception\ResponseTooLarge`, which reaches callers as
  itself.
- A `409 stale_attempt` that proves this Worker's own activity completion was
  already committed (`recorded: false`, its owner and attempt, every status
  `completed`) is accepted as committed on any answer: the first, after a
  transient failure, or a resend by the HTTP client.
- `result()` of a completed run reads the output from the terminal status
  read instead of downloading the run's whole history again. Failed,
  cancelled, terminated and timed-out runs, and Servers that omit
  `output_envelope`, still read the history.

In a lab DW Standard Workflow v1 run (native Server with compression and the
digest, 1 workflow/second), response bytes per workflow went from about
385 KB to about 18 KB.

## [3.22.0] - 2026-11-19

Signal-with-start and durable signal-external need native Server 3.15.0 or
later, the first published Server that advertises `signal_with_start` and
`signal_external_workflow`. The supported Server baseline is unchanged. On an
older Server both refuse before anything is sent.

### Added

- `WorkflowContext::signalExternalWorkflow($workflowId, $signalName, $arguments, runId: null)`
  signals another workflow in the namespace from workflow code as a durable
  `signal_external_workflow` command (durable-workflow/.github#223, Server
  #1134; native Server 3.15.0 or later). The runtime records the signal,
  delivers it and records the outcome, then gives the sender a new turn. The call returns an `ExternalSignalResult`
  whose `ExternalSignalOutcome` is `delivered`, `target_not_found`,
  `target_closed` or `rejected`, with the recorded `reason`, target run,
  target command and signal IDs. A failed outcome is a returned value, not an
  exception. `ChildWorkflowHandle::signal()` signals a started child's current
  run the same way. Replay matches `ExternalSignalRequested` at the command's
  sequence and returns the result from `ExternalSignalDelivered` or
  `ExternalSignalFailed` without sending the signal again; a changed target,
  run, signal name or arguments fails replay with `external_signal_mismatch`.
  The worker abandons the task with `signal_external_workflow_unavailable`
  before submitting a new signal when the runtime does not advertise
  `signal_external_workflow`. The call cannot run inside `all()`,
  `parallel()` or `select()` groups. A signal name the Server would refuse
  (blank, a control character, more than 191 characters or 255 bytes) throws
  the new `InvalidSignalName` in workflow code before any command is sent.

- `Client::signalWithStart()` starts a workflow or reuses its open run and records one
  signal on it in a single Server transaction, so the run cannot close between a separate
  start and signal (durable-workflow/.github#222, server#1133). It needs a Server that
  advertises `signal_with_start` (`ClusterInfo::supportsSignalWithStart()`, native Server
  3.15.0 or later) and throws `ServerCapabilityUnavailable` before sending otherwise. An open run, including
  the newest run after continue-as-new, is reused with its input and deadlines unchanged;
  the `fail` duplicate policy refuses it. A closed run is refused with `run_not_active`
  unless the closed run policy is `start_new_run`, which starts a fresh run after it. The
  request ID is the signal's command key (`sdk-php-signal-with-start-<hex>` when omitted):
  a retry returns the original receipt, even after the run closed. Every refusal throws the
  new `SignalWithStartFailed` with the Server's reason, and nothing was written.

## [3.21.0] - 2026-11-19

### Added

- `SignalFailed::isRequestIdAmbiguous()` and `UpdateFailed::isRequestIdAmbiguous()`
  detect the 409 `request_id_ambiguous` refusal native Server 3.9.2 and later
  return when a command key matches an ambiguous legacy retained identity
  (durable-workflow/.github#216). Nothing was written and no receipt was
  selected, so the refusal is never resent automatically.

### Fixed

- A workflow-task completion the Server refuses over its history-transaction
  budget (409 `history_transaction_limit_exceeded`, or
  `completion_budget_exceeded`) now raises `WorkflowTaskHistoryLimitExceeded`,
  a `ServerException` carrying the Server's `limit_kind`, measured
  `currentValue` and `configuredLimit` (native Server 3.13.0 names all three).
  The Worker never resends that completion: it fails the run once with a
  non-retryable `Structural limit exceeded:` `fail_workflow` command naming the
  limit kind and both values, and logs
  `worker.workflow_task_history_limit_exceeded`. Before, the Worker surfaced a
  generic `ServerException` and the task was retried into the same refusal, so
  the run never progressed. This happens only when a Server's
  `DW_V2_LIMIT_HISTORY_TRANSACTION_BYTES` (or the event/row budget) is set below
  what a completion records; native Server 3.13.0's default budget is four times
  the completion size limit. An activity continuation refused the same way
  falls back to an ordinary activity completion. Other 409 responses are
  unchanged (durable-workflow/.github#228).

- `WorkflowContext::signals()` returns only signals the Server has applied to
  the run (a `SignalApplied` event, or a `SignalReceived` carrying the
  `workflow_sequence` of the wait that consumed it), plus the signal the current
  workflow task delivers. It previously returned every received signal, so
  workflow code could act on a signal the Server had not applied yet and later
  rejected, for example closing the run before a queued update was applied.
  Signals now reach workflow code in message order with updates, as in embedded
  Workflow, Python and Rust. `SignalReceived` records that name neither a
  signal ID nor a command ID are still returned. Replay compatibility: the
  change is gated by the version marker
  `durable-workflow.sdk-php.signals-applied-only`. The worker records it the
  first time hiding an unapplied signal changes what `signals()` returns to a
  live decision (a call at the end of the recorded history, or the predicate of
  a condition wait whose outcome is not recorded). A history without the marker
  replays with every received signal visible; with it, live decisions and calls
  replayed at or after the marker's sequence use the applied-only view, and
  calls replayed before it keep the earlier view. Runs that never meet an
  unapplied signal record no marker (#434).

## [3.20.0] - 2026-11-18

### Added

- `Client::listWorkers()` takes optional `pageSize` and `nextPageToken`
  arguments for the paged worker list of native Server 3.13.0 and later, and
  `Client::listAllWorkers()` follows `next_page_token` for at most 50 requests
  by default, returning every registration read and any unread token. Servers
  that do not page the worker list are read with one request as before
  (server#553).

## [3.19.0] - 2026-11-17

### Added

- `Client::workflowVersionUsage()` reads typed live v1 open-run version usage,
  with all-state counts, explicit unknown reasons and opaque continuation cursors
  (.github#220). It requires the advertised `workflow_version_usage` capability
  and retains the control credential, namespace and request timeout policy.

## [3.18.3] - 2026-11-14

### Security

- Raise the optional Laravel bridge floors to 12.72.0 and 13.41.0 for
  the November concurrency and signed-URL advisories, reject affected installations before provider bindings,
  and update the current qualification matrix and HTTP example dependency
  graph. Historical qualification reports retain their original tuples (#421).

## [3.18.2] - 2026-11-13

### Fixed

- Query completion preserves valid Avro results containing nested binary bytes
  when the optional plain JSON display projection cannot be encoded. Ordinary
  JSON display values and query lease/payload bounds remain unchanged (#414).

## [3.18.1] - 2026-11-13

### Fixed

- Activity continuations honor the completion aggregate and command per-value
  limits. Commands stay inline; only the activity result may be offloaded.
  An aggregate that cannot fit through an authorized rewrite reaches the
  Server unchanged once, without partial uploads.
- Workflow completion planning honors the Server's advertised
  `limits.max_workflow_task_completion_bytes` without changing ordinary request
  or per-value limits (.github#228, server#1136). When external storage is
  explicitly unconfigured, disabled or unsupported, individually valid values
  can be submitted inline. An oversized aggregate is sent once so the Server's
  typed structural-limit refusal reaches the worker. Configured-storage
  failures keep their existing behavior; older producers retain the
  conservative ordinary-request fallback.

- Pending update guidance distinguishes admission waits, which retain the original
  request key, from GET-by-ID reads, where that key may be unavailable. Repeated
  reads preserve the update ID and never admit a second update (.github#212).
- Distribution archives exclude internal CI and container tooling. Runtime
  classes, resources, examples and public contracts remain included.

## [3.18.0] - 2026-11-13

### Added

- Timeout cleanup cause on the cancellation context (workflow#863,
  workflow#1129). `CancellationContext` reads the optional top-level `cause`
  of `durable-workflow.cancellation-context/v1` and `v2`: `timeout` for a
  deadline-triggered timeout cleanup request, absent or `cancellation` for an
  ordinary cancellation. Any other value is refused as invalid. `$cause` and
  `isTimeout()` read it, and `toArray()` writes it back as read; an ordinary context stays
  byte-identical. A timeout delivery raises the new experimental
  `WorkflowTimeoutCleanupRequested`, a subclass of `WorkflowCancelled`, so
  existing `catch (WorkflowCancelled)` handlers also run on timeout cleanup.
  `WorkflowCancelled::forContext()` picks the class for a delivered context.
  This prepares the experimental parser and exception surface only. Runtime
  timeout cleanup requires Core/native support and published-artifact qualification
  (server#1201); workers do not advertise that capability yet.

### Changed

- `WorkflowCancelled` is no longer `final`, so `WorkflowTimeoutCleanupRequested`
  can extend it.

## [3.17.0] - 2026-11-13

### Added

- Signal and update request ID conflicts from native Server 3.9.0 (server#934,
  server#1191). `SignalFailed` and `UpdateFailed` gain `conflict()`, the parts
  that differ (`name`, `arguments` or `target_or_arguments`), and
  `retainedCommandId()`, the command retained under the key, for a 409
  `request_id_conflict`. `isRequestIdConflict()` already detects it. A
  refused command is sent once and never resent automatically.
  `ClusterInfo::supportsCommandRequestKeys()` reads the `command_request_keys`
  capability. Older Servers are unaffected:
  a repeated signal key can still record a second signal there, and a changed
  update can still return the original receipt.

### Fixed

- Oversized workflow-task completions (durable-workflow/.github#228,
  server#1136). Server 3.6.0 refuses a completion over its aggregate limit
  (16 payload limits, 32 MiB by default) with 413 `payload_too_large` and
  `limit_kind: workflow_task_completion_bytes`. The SDK now raises
  `WorkflowTaskCompletionTooLarge`, a `ServerException` carrying the limit and
  the encoded size it sent. The Worker never resends that completion: it fails
  the run once with a `Structural limit exceeded:` `fail_workflow` command
  naming both sizes, with guidance to split the fan-out, use child workflows or
  continue as new. Before, the Worker surfaced a generic `ServerException` and
  the task returned when its lease expired, reaching the same refusal again. An
  oversized activity continuation falls back to an ordinary activity
  completion. Other 413 and 5xx responses are unchanged.
- Replay of a run that closed with work still open (workflow#1117, workflow#1121,
  server#1193). When a run completes, fails or continues as new, Workflow
  2.28.0 records `ActivityCancelled` with `cancellation_reason: run_closed` for
  each activity the workflow never awaited, such as a `select()` loser, before
  the terminal event. The workflow never saw these cancellations, so the
  Replayer now ignores them. They no longer resolve the activity, a selection
  member or an `all()` failure, and the activity stays open. Before this change,
  a caught `all()` failure lost its business replay time (`replayNow()` threw
  `ReplayClockUnavailable`) once the member it left open was cancelled at
  close, and a loser handle could resolve to that cancellation. The
  `abandoned_activities` key on `WorkflowCompleted`, `WorkflowFailed` and
  `WorkflowContinuedAsNew` is tolerated.
- The Worker now treats a `run_closed` refusal of an activity outcome or
  failure report (409, `recorded: false`) as final, as it already did for
  `run_cancelled` and `run_terminated`. It no longer reports the refused
  completion as a failure or raises it out of the worker loop. A heartbeat that
  answers `can_continue: false` with `run_closed` still stops the activity with
  `ActivityCancelled`. If an abandon-policy activity that its run left running
  closes with its own outcome (`activity_status` `completed` or `failed`), that
  refusal counts as success. The `worker.activity_run_closed` diagnostic
  reports both cases.

## [3.16.0] - 2026-11-13

### Added

- `Client::pauseTaskQueueActivityDispatch()`, `Client::resumeTaskQueueActivityDispatch()`
  and `Client::describeTaskQueueActivityDispatch()` pause, resume and read
  activity dispatch on one task queue of the client's namespace (native
  Server 3.8.0, server#577, waterline#299). They return the Server's answer,
  with `outcome` `paused`, `already_paused`, `resumed` or `not_paused` and the
  `activity_dispatch` state. Pause and resume are sent once and never retried.
  `ClusterInfo::supportsTaskQueueActivityDispatchPause()` reads the
  `task_queue_activity_dispatch_pause` capability. A Server without the routes
  answers 404, raised as the new `DurableWorkflow\Exception\ServerCapabilityUnavailable`
  (a `ServerException` with status 501 and reason `backend_capability_unavailable`).
  Other refusals, such as 403 for a worker credential or 422 for an invalid
  reason, stay `ServerException` with the Server's status, reason and details.

## [3.15.0] - 2026-11-12

### Added

- `Client::updateOutcome()` and `Client::updateOutcomeReceipt()` read an
  accepted update's outcome later by its update id (#380, server#1131), without
  submitting it again. They need a Server that advertises `update_outcome_reads`
  (native 3.6.0 and later) and refuse with a `LogicException` otherwise. A
  pending read throws `UpdateStillPending`, now with a hint to read again by
  update id. A failed update or `update_not_found` throws `UpdateFailed`.
- `Client::createSchedule()` raises `DurableWorkflow\Exception\ScheduleAlreadyExists`
  when the Server answers 409 `schedule_already_exists` (#389, workflow#876). The
  schedule id is taken, including by a deleted or exhausted schedule. The
  exception extends `ServerException`, keeps its status, reason and details, and
  carries `scheduleId`, so create-then-update tooling can catch it directly.
  Other 409 answers are unchanged.

## [3.14.0] - 2026-11-12

### Added

- Workers advertise `sticky_history_suffix` (#233, server#1017). On a Server
  that supports it, a sticky worker receives only the history after the
  sequence it already cached, instead of the full history on every workflow
  task. A suffix is used only if it continues the cached history exactly.
  Otherwise the worker refetches full history. Requires Server 3.5.0 or later.
  Against published Server 3.5.0, a 25-activity workflow received about
  0.23 MB of history instead of about 3.8 MB.

### Fixed

- A sticky-cache suffix whose sequences don't continue the cached history is
  refused and full history is refetched, instead of being merged into a wrong
  history.

## [3.13.1] - 2026-11-11

### Fixed

- On native Server, a new condition or signal wait inside `all()` or
  `parallel()` now fails the workflow task with
  `grouped_condition_wait_unsupported` and a message naming server#1142 and
  the Server version (#278). Before, native refused the completion with a
  422 and the worker process exited. Await the condition outside the group.
  The refusal lifts automatically once the Server advertises
  `grouped_condition_waits`. PHP Server keeps its existing behavior, and runs
  that already recorded such a group keep replaying.

## [3.13.0] - 2026-11-11

### Added

- `WorkflowContext::scheduleOrigin()` returns the schedule fire that started
  the run, or `null` for an ordinary start (#381,
  durable-workflow/.github#243). It reads the run's `ScheduleTriggered` event:
  the schedule id, the occurrence time the scheduler evaluated (the jittered
  tick or the backfilled occurrence) and the trigger number. It is available
  on the first workflow task and identical on replay.

### Changed

- `Worker::run()` now recovers from `stale_worker_registration` instead of
  stopping (#357). After a host pause, GC stall or partition longer than the
  Server's registration-freshness window, the worker drops every claim held
  by the fenced incarnation without completing it, registers again and keeps
  polling. Lease expiry redelivers the dropped work. Consecutive recoveries
  back off with jitter up to 60 seconds. Each recovery logs
  `worker.reregistered` and increments
  `durable_workflow_worker_reregistrations`. Pass
  `stopOnStaleRegistration: true` to keep the previous stop behavior.
  `Worker::tick()` is unchanged.

### Fixed

- A local activity with more attempts than `backoff_seconds` entries now
  repeats the final entry for the remaining retries, the same rule
  server-scheduled activities follow (durable-workflow/.github#219). Before,
  those retries ran with no delay. A policy without `backoff_seconds` still
  retries immediately, and recorded attempts replay unchanged.

- `Client::updateWorkflow()` and `WorkflowHandle::update()` no longer return
  the Server receipt as if it were the update's result when a
  `waitFor: 'completed'` wait ends before the update finishes (#380,
  durable-workflow/.github#212). They now throw
  `DurableWorkflow\Exception\UpdateStillPending`, which carries `updateId`,
  `requestId`, `workflowId`, `runId` and `updateStatus`. **Upgrade note:** code
  that inspected the returned array for `wait_timed_out` or `update_status`
  should catch `UpdateStillPending` instead, and call the update again with
  `$pending->requestId` to keep waiting. That doesn't admit a second update.
  `waitFor: 'accepted'` and `updateWorkflowReceipt()` are unchanged.

## [3.12.1] - 2026-11-11

### Fixed

- An opted-in worker no longer waits a full poll timeout between steps after
  an accepted activity continuation (server#1129). The accepted commands can
  already have scheduled the run's next activity, so the next tick now sweeps
  without holding a workflow poll first. Before, each continued step waited
  about 5 seconds (the default `run()` poll timeout).

## [3.12.0] - 2026-11-11

### Added

- The Worker constructor accepts `enableActivityContinuation`, defaulting to
  `false` (#341). On a runtime advertising `activity_workflow_continuation`, an
  opted-in worker can replay bounded history with its successful activity result
  and submit eligible workflow commands with the same completion. The native
  producer commits the result and commands atomically. Missing or older
  capability, unsupported replay state and business-clock reads at the
  speculative result retain ordinary completion and polling. A Server decline
  also retains the ordinary path. Backend errors and uncertain completion
  outcomes remain errors and use the existing completion recovery rules.
- Continuations initially support sequential remote activities, timers, workflow
  completion and version markers. Local activities, parallel groups, selections,
  cancellation scopes, message waits/cursors and update/cancellation state stay
  outside this opt-in. Drain or disable opted-in workers before introducing
  older serving nodes. See the [worker guide](docs/portal/build/workers.md#activity-continuations).
  No throughput or latency improvement is claimed.

## [3.11.0] - 2026-11-08

### Upgrade notes

- Do not let older and 3.11 workers consume the same task queue on a Server
  that advertises `condition_wait_occurrence_deadline` (native Server 3.3.0 or
  newer). On an older Server, upgrade every worker on the queue to 3.11 first,
  then upgrade the Server. On a Server that already advertises the capability,
  drain or stop every older worker for the queue, including standby and
  autoscaling pools, before any 3.11 worker starts consuming it, then start
  only 3.11 workers. After any anchored chain exists, do not roll that queue's
  workers below 3.11: an older worker's reopen of an anchored chain is refused
  by the Server, nothing is written, and that worker can exit; a 3.11 worker
  can resume the run. See the [upgrade guide](docs/portal/operate/upgrading.md).
- Without the capability, new and legacy chains keep sending legacy commands.
  If the Server stops advertising the capability while an existing anchored
  chain needs a reopen, the 3.11 worker leaves that task's claim without
  completing or failing it, and a 3.11 worker can resume the run once a capable
  Server is back. No retry interval is promised, an in-place SQLite rollback of
  the Server is not supported, and a chain already mixed by an older Server is
  not repaired automatically.
- The bare SDK keeps PHP `^8.1`; the Laravel bridge constraints, the worker
  protocol (1.20) and control plane (2) are unchanged.

### Added

- Condition waits can keep their first open's wall-clock deadline across false
  wakes (#269). When the Server advertises `condition_wait_occurrence_deadline`,
  a new top-level `waitCondition()` chain opts in: each physical open of that
  authored call sends `deadline_policy: "occurrence"` and
  `condition_wait_timeout_budget_seconds` (the original timeout), while
  `timeout_seconds` stays the remaining replay budget. The Server then keeps the
  first open's deadline instead of restarting the timer at each reopen. A
  recorded chain keeps its first open's policy, so a chain started without it
  never gains it. Replay refuses an unknown policy, a missing or mismatched
  budget, or a chain whose physical opens disagree. Grouped condition waits do
  not opt in yet (#278). Without the capability, legacy and new chains send
  unchanged commands. An already anchored chain reopens only while the current
  Server advertises the capability: otherwise, for example after a rollback to
  a Server that would record a legacy reopen inside the anchored chain, the
  worker leaves the task claim with `condition_wait_occurrence_deadline_unavailable`
  before sending the reopen, without completing or failing the task: the claim
  stays until its lease or another ordinary authority transition ends it, no
  retry task is created, and a capable Server resumes the run.

## [3.10.0] - 2026-11-07

### Upgrade notes

- The Laravel service-mode bridge now follows published Workflow 2.21.0:
  PHP `^8.2`, patched Laravel `^12.69.0|^13.30.0`, and the five supported
  framework/PHP qualification cells. SDK 3.10 removes Laravel 10 and 11 support;
  existing SDK 3.9.x and Workflow 2.20.x applications retain their contracts
  while upgrading their platform. Stable-v1 authority is unchanged (#239).
  Provider auto-discovery now refuses unsupported or unknown framework/PHP
  versions before registering bridge configuration, clients or workers.
- The bare HTTP SDK retains PHP `^8.1`; Symfony 6.4/7/8 support is unchanged.
  Upgrade the complete task queue before recording v2 condition fingerprints;
  legacy fingerprints still require their exact source-line match. Read the
  [upgrade guide](docs/portal/operate/upgrading.md) before deployment, including
  its rollback boundary and atomic-source/OPcache restart requirements.
- Static credential validation deliberately rejects malformed UTF-8, edge
  Unicode whitespace and embedded controls before fallback or role selection.
  Valid credential bytes remain exact. The [authentication guide](docs/portal/operate/authentication.md#static-credential-validation)
  covers application, framework and process-handoff settings.

### Added

- Completion-carried next-task polls use the runtime's matching advertised
  capability and a free Worker slot (#328, #329, #330). Workflow completions
  can request an activity or workflow task; activity completions can request
  a workflow task. An omitted `workflow_poll` delivers no lease and does not
  mean the queue is empty. Runtimes without support keep ordinary polling.
- A carried lease delivered in a completion answer enters the ordinary payload,
  history and lease-supervision path without another poll (#331). Lost answers
  retain the original poll request ID for recovery. Original completion transit
  and buffered lease age consume the grant's remaining margin; lease owner,
  attempt and fencing authority are preserved.
- `Worker::create()` and the Worker constructor accept the explicit
  `enableCompletionPipelining` option, defaulting to `false` (#332). Managed
  `run()` can overlap a completion response after successful local activity
  work with one already-leased workflow task. It joins the original response
  before publishing that task's completion or failure. Public `tick()`,
  activity scheduling, cancellation, local failures, cooperative mode, custom
  transports, telemetry and metrics retain synchronous behavior. Opting in
  changes when completion errors become visible. No throughput improvement or
  default change is claimed.

- A schedule-to-start histogram for workflow/activity dispatch uses
  the runtime's capability-gated `ready_age_ms` claim metadata (shared metrics
  revision 2, central #233). Valid zero is retained; missing, unsupported or
  malformed ages are omitted. Existing instruments keep their names and tags.

- `ActivityContext::activityExecutionId` exposes the received logical activity
  execution ID for downstream idempotency keys. Missing or invalid legacy
  metadata stays null; task and attempt IDs are never used as substitutes.
  Prepared local callbacks receive their validated Server execution identity;
  inline local and Server-free callbacks without one report null
  (durable-workflow/.github#211).

- `Client::iterateWorkflows()` and `iterateWorkflowHistory()` lazily read
  complete workflow listings and exact-run histories, retaining one page at a
  time. Existing one-page methods stay available. Iteration preserves opaque
  cursors, namespace and filters, propagates later-page errors, and refuses
  malformed continuations or token cycles instead of silently truncating or
  looping (#247 in durable-workflow/.github).

- `WorkflowContext::upsertSearchAttributes()` accepts an optional complete map
  of canonical type declarations (#244). Explicitly typed calls bind replay to
  both values and recorded type identity. Existing one-argument calls retain
  value-only replay, and histories without type metadata retain legacy
  compatibility. Malformed recorded type identities are refused.

- `WorkflowContext::startChildWorkflow()` starts a child and returns a
  `ChildWorkflowHandle` once the runtime has committed the start (#185). The
  handle's `identity()` gives the child call ID, the child workflow ID and the
  initial run ID from canonical history while the child keeps running, and
  `await()` returns its result or throws `ChildWorkflowFailed`, following the
  same call through child continue-as-new and retries. The start sends
  `start_child_workflow` with `await: "started"` and needs a runtime that
  advertises `child_workflow_start_turn`; without it the worker abandons the
  task before submitting anything. `childWorkflow()`, `deferChildWorkflow()`
  and group APIs are unchanged, and `childWorkflow()` refuses an `await`
  option.

### Changed

- New condition waits use versioned `dwphp2:sha256:` predicate fingerprints
  (#293). Callable tokens exclude whitespace, comments and neighboring call-site
  arguments, while preserving literals and operator boundaries. A predicate
  change still fails replay. Indistinguishable same-line closures share a
  combined fingerprint; put predicates on separate lines before starting runs
  when they need independent identities. Unsupported source shapes or a PHP
  build without the tokenizer retain the existing v1 computation.
  Replaying v2 waits requires the tokenizer in every worker.
- Replay accepts a recorded v1 fingerprint only when its original source-line
  hash matches exactly. Physical reopens preserve their first recorded
  fingerprint, including its absence. V2 formatting tolerance therefore applies
  to waits first opened with v2, not retroactively to legacy runs.
- Upgrade the queue's workers together before opening v2 waits. Older workers
  reject v2 fingerprints, so rolling back below this SDK after v2 waits exist
  can fail replay. Deploy sources atomically and restart workers, including
  workers using OPcache.

### Fixed

- Composer distribution archives no longer include the test tree, avoiding the
  `tests/Fixtures` and `tests/fixtures` directory collision when vendor files
  are copied to a case-insensitive filesystem. Source checkouts keep the
  complete test corpus; runtime code, `resources/`, `docs/` and `examples/`
  remain in the archive.

- Static shared, control and worker credentials are validated in their original
  form before role selection and fallback, including framework configuration
  and Laravel process handoffs (#307). Invalid UTF-8, leading/trailing Unicode
  White_Space and embedded C0/DEL/C1 controls now fail with a setting-only error
  instead of being trimmed or silently ignored. This deliberately rejects
  malformed UTF-8 bytes previously accepted by PHP. Valid opaque spelling and
  literal-empty optional fallback remain unchanged; dynamic authentication is
  outside this static-token policy.

- A legacy sequential condition wait can recover its own recorded opening and
  deadline after the previous authored call's result is consumed (#269).
  Repeated physical opens still share their first deadline. Missing or reused
  wait identities and an ambiguous consumed outcome produce an explicit replay
  conflict instead of assigning a guessed deadline to the next call.

## [3.9.5] - 2026-11-07

### Fixed

- Reuse a Worker's activity lease helper across sequential activities after a
  confirmed finish, instead of starting a process and rebuilding its Client for
  each callback (#326). Every claim retains its own lease, business deadline and
  heartbeat authority. Dead or unconfirmed helpers are replaced, forked callbacks
  cannot use their parent's helper, and shutdown closes the idle process.
  Poll transit consumes the fresh activity grant's margin; slow, unknown or short
  grants require confirmation before another callback starts.
- Skip the initial workflow-task renewal for a fresh, fully fenced poll grant
  with a valid Server clock and sufficient remaining lease (#327). Request time,
  payload loading and history paging consume that margin. Servers without a
  qualifying clock and stale or short grants retain the existing renewal path.
- Update the optional Laravel HTTP example's Symfony HTTP Client, HttpFoundation,
  HttpKernel, Routing and YAML lock entries to their accepted security patches.

## [3.9.4] - 2026-11-04

### Fixed

- Replay checks a recorded `condition_wait_occurrence_id` against the call
  being replayed (#281). If a history records this SDK's id for a different
  `waitCondition()` or `deferCondition()` call (`php:condition-wait:N` with
  another N), replay fails with `condition_wait_occurrence_mismatch` instead of
  resuming the wrong call. Two physical opens recorded for different
  occurrences are never merged into one wait. A logical wait keeps the id of
  its first open, so a run whose first open was written before 3.9.3 (with no
  id) keeps replaying as before. Ids in any other format are not compared.
  - **Code changes:** ids are ordinals of the condition calls in a run, so
    inserting or removing a `waitCondition()` call before an existing one in
    code that already has runs in flight now fails replay for runs recorded
    with ids, as other non-deterministic changes do. Use version markers for
    such changes.
- Prepared local activity checkpoint ids, cancellation-scope descriptor
  hashes and the workflow definition fingerprint no longer depend on the host's
  `serialize_precision` (#282). They hash JSON that can contain floats, such as
  search attribute values in a checkpointed command, and now use the same
  round-trip precision as request bodies (#248). Under the default setting the
  hashes are byte-identical to before.

## [3.9.3] - 2026-11-04

**Upgrade from 3.9.2 now.** 3.9.2 can fail existing runs on native Server 3.0.x
that contain a repeated condition-wait open (#283). Users of 3.9.1 should
upgrade too: 3.9.3 keeps 3.9.2's fix that stops unrelated signals from
restarting a `waitCondition()` timeout (#269).

### Added

- `open_condition_wait` commands carry `condition_wait_occurrence_id`
  (protocol 1.17), `php:condition-wait:N` for the Nth `waitCondition()` or
  `deferCondition()` call in the run (#269). Every replay and every physical
  reopen of one call sends the same id, so the Server can recognize a repeated
  open of a wait that is still open instead of recording a second one.

### Fixed

- 3.9.2 workers could fail runs that had a repeated condition-wait open once
  the orphaned first open's timer fired (#283). The Server records a second
  physical wait when a queued workflow task re-sends a still-open wait
  (#269 part 2), and the first wait's timer still fires later. 3.9.2 treated
  that timeout as finishing the first wait, split it from the rest of the
  chain, and replay then failed with a non-determinism error. Whether a later
  open continues an earlier same-key wait now depends on the earlier wait's
  state when the later one opened: still open or satisfied means the same
  wait, and a timeout before the later open still makes a separate call, such
  as a grace period. When the earlier wait's deadline has already passed, the
  worker re-sends the wait with `timeout_seconds: 0`, so the Server times it
  out at once and `waitCondition()` returns `false`.
  - **Known limitation:** a repeated open that the Server records after the
    earlier wait has already timed out is still refused by replay. Server
    3.1.1 is planned to stop recording repeated opens of a still-open wait
    (server#1015), which removes that case.
- Request bodies keep full float precision whatever the host's
  `serialize_precision` is (#248). With a non-default value such as 3, a float
  search attribute of 1.2345 was sent and recorded as 1.23, and replay then
  refused the history as `search_attribute_value_mismatch`. Request documents
  are now encoded with round-trip precision, and the host setting is restored
  after each encode.

## [3.9.2] - 2026-11-04

### Changed

- `WorkflowHandleInterface` documents the `workflowId` and `selectedRunId`
  read-only properties that the SDK's handles and the test fake's handle
  already expose (#251), and the Laravel guide shows reading a generated
  workflow ID from the handle `start()` returns. The interface gains no
  methods, so application classes that implement it keep loading.

### Fixed

- An empty workflow ID now fails when the handle is created (#252). Before,
  `workflowHandle('')`, and the Laravel bridge's `handle(Workflow::class, '')`,
  returned a handle whose calls built routes such as `GET /api/workflows/`,
  and Server 3 answered `rust_capability_not_implemented`, which read like a
  missing server feature. `WorkflowHandle` and the test fake's handle now throw
  `InvalidArgumentException` for an empty workflow ID or an empty selected run
  ID (pass `null` to follow the current run). Every `Client` call also refuses
  an empty identifier in its request path before sending anything.
- A `waitCondition()` timeout now runs from the first time the wait opens
  (#269). The Server wakes an open condition wait on any signal and records it
  satisfied; when the predicate was still false the worker reopened the wait
  with the full `timeout_seconds`, so each unrelated signal moved the deadline
  forward (a 5-minute wait timed out after 422 s in one run). The worker now
  reopens with the time remaining since the first `ConditionWaitOpened`,
  rounded up to whole seconds and never below zero, matching embedded
  `await($condition, $timeout)`. Histories whose reopens carry the full timeout
  still replay. This needs no Server change. A wait that timed out is never
  treated as reopened: a later wait with the same key and predicate, such as a
  grace period, is a separate call measured from its own open.
  - **Mixed fleets and rollback:** a history in which this release reopened a
    wait with a reduced timeout cannot be replayed by workers on 3.9.1 or
    earlier; they fail with "reached complete_workflow before consuming its
    recorded durable history". Upgrade every worker on a task queue together,
    and do not roll a queue back below this release once such a reopen exists.
  - **Equal-timeout waits after a timeout:** 3.9.1 and earlier merged a wait
    into the previous one whenever both had the same key, predicate and
    timeout, even when the first had timed out. A run that waits again with
    the same key, predicate and timeout after a timeout (for example a retry
    loop) now replays the two waits separately, as they were recorded. A run
    recorded by an older worker under the merged reading can fail replay with
    a non-determinism error. Give each logical wait its own key. Waits inside
    `all()`, `parallel()` and selections are never merged with each other.

## [3.9.1] - 2026-11-04

### Fixed

- Friendly durations whose calendar total wraps inside Carbon are now rejected
  (#257). In 3.9.0, a 12–15 digit part such as `'635428518853 years'` or
  `'213503982334602 days'` overflowed Carbon's integer arithmetic. It was
  accepted as a small positive duration (581632 s and 61440 s). The SDK now
  throws `InvalidArgumentException` ("it is too large") when any part, or the
  sum of the parts, reaches 2^53 seconds, measured as a float with Carbon's
  default factors. `DateInterval` and `CarbonInterval` fields get the same bound.
  Every value 3.9.0 accepted below that bound converts to the same seconds.
- Correction to the 3.9.0 notes: numeric strings such as `'30'` keep their
  earlier conversion only in files without `strict_types`. With
  `declare(strict_types=1)`, `sleep('30')` used to throw a `TypeError` and is
  now accepted, which is an intended widening.

## [3.9.0] - 2026-11-04

### Added

- Friendly durations for workflow timers and timeouts (#254).
  - **Where:** `WorkflowContext::sleep()`, `deferTimer()`, and the `timeout` of
    `waitCondition()` and `deferCondition()`. Also the remote and local
    activity timeout options, the child workflow `execution_timeout_seconds`
    and `run_timeout_seconds` options, and the service operation
    `wait_timeout_seconds` option.
  - **Forms:** besides int or float seconds, a string such as
    `'30 minutes'`, `'1h 30m'` or `'1.5 hours'`, or a `DateInterval` or
    `CarbonInterval`.
  - **Conversion:** each value converts once to whole seconds, rounding up as
    before. `'30 minutes'`, `1800`, `new DateInterval('PT30M')` and
    `CarbonInterval::minutes(30)` record identical commands and history.
    - Strings convert exactly as the embedded `durable-workflow/workflow`
      `timer()` and `await()` do:
      `ceil(CarbonInterval::fromString($string)->totalSeconds)`.
    - Intervals are measured by their fields with
      `CarbonInterval::instance()->totalSeconds`. A Carbon 3 `diff()`
      interval therefore uses its fields (a 4-week month), not its real date
      span.
    - Carbon's default cascade factors make the result independent of the
      current date and time zone.
    - **Correction (#265):** the original notes also claimed independence
      from PHP and Carbon major versions. Very large durations containing
      millisecond or microsecond parts retain the installed Carbon major's
      floating-point behavior. For example,
      `'5555555555555 seconds 32037 milliseconds'` converts to
      `5555555555588` seconds on Carbon 2 and `5555555555556` on Carbon 3.
      SDK/embedded parity on each major is preserved. The regression sample
      points do not establish a universal precision bound, and no conversion
      behavior changes with this documentation correction.
  - **Stricter than the embedded package.** These throw
    `InvalidArgumentException` naming the parameter and the accepted forms:
    - unknown units, extra words or commas;
    - negative parts;
    - parts with more than 15 integer digits;
    - fractions of calendar units such as `'0.5 months'`, which Carbon
      truncates;
    - ISO 8601 strings (pass a `DateInterval` instead);
    - negative or relative intervals.
  - Activity and child workflow timeouts must be at least one second.
  - **Unchanged:** int and float arguments, and numeric strings such as `'30'`
    in files without `strict_types`. Timers and condition timeouts still round
    numeric strings up. Activity and child options still pass them through.
- `nesbot/carbon` `^2.72.6|^3.8.4` is now a required dependency, so every
  worker converts durations with the same parser as the embedded package. The
  floors are Carbon's patched releases for CVE-2025-22145, and the range
  overlaps every supported Laravel line. The production dependency boundary
  allows Carbon's Symfony translation, clock and polyfill dependencies. CI runs
  the unit tests on Carbon 2 as well as Carbon 3.

- Replay evidence for Workflow 2.19 redrive reuse of `MemoUpserted` and
  `SearchAttributesUpserted`, and for Core's reused signal-wait events
  (`SignalWaitOpened`, `SignalReceived`, `SignalApplied`). Each fixture is a
  redrive successor checked by a shared test validator: `WorkflowStarted`
  carries the successor identity, link and redrive envelope, with
  `resume_step_sequence` one past the last reused step; the reused prefix
  follows it; successor rows come later and bind to the successor run. A
  cold worker replays them with the recorded values and does not upsert
  again or reopen the wait. The reused times are not a replay time source
  here: cooperative cancellation `remaining()` starts at a successor
  delivery after the prefix. No runtime change was needed. This does not
  qualify PHP service workers for Core signal waits, which this SDK cannot
  author.

### Fixed

- Correction to 3.8.3: its cancellation-clock fixture
  (`redrive-reused-cancellation-clock`) was not a valid Workflow 2.19 redrive
  successor history. It had no redrive `WorkflowStarted` and placed the
  cancellation before the reused prefix. The 3.8.3 claim that cleanup after a
  reused activity completion or fired timer no longer loses the redrive delay
  from its budget is incorrect. In valid redrive histories the reused prefix
  always precedes the successor's cancellation delivery, so `remaining()` is
  computed from that delivery and cannot observe a reused event's earlier
  `reused_recorded_at`. Preferring `reused_recorded_at` changes no observable
  result and restores no cleanup budget. The runtime code is unchanged.
  - Reused activity completions, fired timers, side effects and version
    markers, and a successor cancellation after them, are now qualified with
    valid successor histories built to Workflow 2.19 (`redrive-successor-*`).
  - The 3.8.3 markers and timer fixtures also lacked the redrive envelope.
    The three 3.8.3 fixtures stay in the immutable corpus, byte-identical, but
    are named as non-qualifying evidence. Every redrive fixture must pass the
    successor check or be one of those named exceptions.
  - The successor check accepts the `TimerScheduled` Core copies for a reused
    fired timer: no reuse keys, a new `timer_id`, and directly followed by the
    reused `TimerFired` of the same timer and step.
- Replay now checks the values of a recorded `SearchAttributesUpserted`
  against the workflow's `upsertSearchAttributes()` call, as it already did
  for memo upserts, including an upsert a redrive successor reused from the
  failed run.
  - A changed value, PHP value type or key set raises
    `NonDeterministicWorkflow` (`search_attribute_value_mismatch`) instead
    of being accepted.
  - Both sides are normalized as Core does (trimmed strings and list items,
    an empty string as a deletion, sorted keys) and compared structurally
    and type-strictly. Ints and floats differ, `-0.0` equals `0.0`, and the
    result does not depend on JSON formatting or `serialize_precision`.
  - Keys and values outside Core's portable set refuse replay with
    `search_attributes_unportable`: non-string or non-portable keys,
    objects, maps, nested or non-string lists, non-finite floats, strings
    over 2,048 characters and list items over 255.
  - A recorded upsert without its `attributes` refuses with
    `search_attribute_update_missing`, the reason sdk-rust uses.
  - A second `SearchAttributesUpserted` at one workflow sequence refuses
    with `duplicate_search_attribute_update`. A memo or search-attribute
    upsert sharing a sequence with any other durable command refuses with
    `durable_command_sequence_collision` in either order. An explicit claim
    map decides which rows claim a sequence, even when the command's opener
    is absent. It follows Core's `WorkflowStepHistory`: activity rows
    (retry, heartbeat and cancellation acknowledgement included, but not
    the payload-free `ActivityOutcomeRejected` audit row), timer, child,
    condition and signal-wait rows (including terminal, cancelled and
    internal timeout timer rows), service-call rows, side effects, version
    markers, authored cancellation scope openings and continue-as-new. A
    `CooperativeCancellationDelivered` or `CancellationScopeDelivered`
    claims every sequence in its `sequence_span`, inclusive. Before, the
    later event could silently replace the earlier one or be ignored.
  - A recorded upsert must carry its own positive integer `sequence`.
    Replay no longer synthesizes one: a missing sequence refuses with
    `durable_command_sequence_missing`, and an invalid one with
    `durable_command_sequence_invalid`, as in sdk-rust.
  - Recorded `attribute_types` are not compared: this SDK's command cannot
    declare types, so this is value-only hardening and does not qualify
    typed search-attribute reuse.

## [3.8.3] - 2026-11-03

### Fixed

- Cooperative cancellation `remaining()` now advances to a redrive-reused
  step's original `reused_recorded_at` time instead of the time the successor
  run copied it, matching Core. Cleanup after a reused activity completion or
  fired timer no longer loses the redrive delay from its budget.

## [3.8.2] - 2026-11-03

### Fixed

- Service-mode Laravel support now names the patched minimum releases for
  GHSA-f9x3-7vq9-cph6: Laravel 10.50.4, 11.56.1, 12.69.0 and 13.30.0, and later
  releases of each major (`^10.50.4|^11.56.1|^12.69.0|^13.30.0`). 3.8.1
  published major-only ranges (`^10.0|^11.0|^12.0|^13.0`), which included
  releases from before the TokenGuard fix. Earlier Laravel 10, 11, 12 and 13
  releases are outside the supported service-mode boundary. The Composer
  framework metadata and `suggest` text and the Laravel adoption contract and
  its schema now publish these floors, matching Workflow 2.17.1's embedded v2
  authority.
- Each CI framework-compat Laravel cell now installs exactly its major's
  minimum release (`laravel/framework` 10.50.4, 11.56.1, 12.69.0 or 13.30.0),
  never a later one. It checks the installed version, from Composer's metadata
  and Laravel's `Application::VERSION`, before and after installing the SDK and
  its test tooling. Every adoption contract cell records both its caret support
  range and the exact release it exercises.
- The embedded-v2 to service-mode transition check now compares the exact
  Laravel and PHP constraints as well as the Laravel/PHP cells, and that each
  cell names and exercises its major's floor, so a future floor drift between
  the SDK and Workflow fails CI.
- The SDK still only suggests `laravel/framework`. It adds no Composer
  `conflict` and does not change an application's Laravel resolution.

### Deprecated

- Laravel 10 and 11 are past their upstream end of life, and some published
  Laravel advisories have no fixed 10.x or 11.x release. They remain in the
  service-mode support boundary only for bounded 3.8.x transition
  compatibility, matching Workflow 2.17.1, and will be removed in the next SDK
  minor (#239). Move to a maintained Laravel release (12 or 13).

## [3.8.1] - 2026-11-02

### Changed

- Service-mode Laravel bridge support now starts at Laravel 10, matching
  Workflow 2.17.0 (GHSA-f9x3-7vq9-cph6). Laravel 9 has no fixed release for
  that advisory, so upgrade a Laravel 9 application before adopting service
  mode. The Composer framework metadata, the Laravel adoption contract and its
  qualification matrix, and the CI framework cells now list Laravel 10 through 13.

### Fixed

- Activities with a `heartbeat_timeout` run again on published PHP Server 2.11
  and native Server 3.0 when activity lease maintenance is active. SDK 3.8.0
  abandoned these claims. The first runtime renewal reports
  `last_heartbeat_at: null` until the first application heartbeat
  (`activity_maintenance_bootstrap_failed`). Accepted heartbeat replies omit
  `heartbeat_deadline_at` (`invalid_activity_heartbeat`).
- A renewal that reports no progress grants none. It never moves the recorded
  progress time, and a stated `heartbeat_deadline_at` can only shorten the
  claim's heartbeat bound. A heartbeat reply without a deadline advances
  progress by the original `heartbeat_timeout`, which is the deadline the
  Server records. Present timestamps must still be canonical UTC, a stated
  deadline must still match the original interval, and progress later than
  Server time is still refused.

## [3.8.0] - 2026-11-02

### Added

- Optional SDK metrics that follow the shared cross-SDK contract. Client
  requests, worker polls and worker tasks each record a counter and a duration
  histogram through a pluggable `MetricsRecorder`. Pass it as `Client(metrics:)`;
  a worker inherits it, or takes its own through `Worker::create(metrics:)`.
  The default `NoopMetricsRecorder` discards observations, and recorder failures
  never change results, retries, deadlines or task authority.
- Labels are bounded. Request routes are reviewed templates shared with the
  Python SDK, and any other path becomes `unknown`. Workflow, run, task,
  worker and session identifiers, query strings, payloads, credentials and
  exception messages never become labels. Worker task outcomes describe the
  worker's processing, separate from workflow terminal state. A forked
  cooperative child process does not record through the parent's recorder.
- `InMemoryMetricsRecorder` for tests and diagnostics, and
  `OpenTelemetryMetricsRecorder` for an application-owned OpenTelemetry meter
  provider (needs the optional `open-telemetry/api`; no new dependency). The new
  Metrics guide covers OpenTelemetry export and Prometheus scraping through an
  OpenTelemetry Collector. See `examples/metrics-opentelemetry.php`.

## [3.7.0] - 2026-11-02

### Added

- Worker requests other than long polls now have a finite, configurable deadline
  on SDK-owned transports. These are registration, worker and activity heartbeats,
  workflow and activity task completion and failure, and deregistration.
  `workerRequestTimeoutSeconds` (default 60 seconds) is separate from the control
  `requestTimeoutSeconds`, so neither shortens the other. Laravel and Symfony
  configure it with `worker_request_timeout_seconds`. Previously a default
  worker could wait indefinitely on a Server that accepted the connection but
  never answered. A timeout raises a typed `ServerException` with `reason`
  `request_timeout`. Task polls keep their own budget, cooperative workers keep
  their per-operation budgets, and injected transports keep their own policy.

## [3.6.2] - 2026-11-02

### Added

- Declare minimum stable Server releases separately for the PHP 2.x and native
  3.x Server lines. Preserve the existing 2.x metadata for older release readers;
  worker protocol and capability negotiation remain required.

## [3.6.0] - 2026-10-27

### Added

- Activity contexts retain an immutable received retry snapshot and original
  attempt number through ordinary and supervised callbacks. Bounded final-attempt
  checks preserve absent/legacy/invalid policies as unknown and distinguish an
  explicit unlimited policy without filling defaults or discarding future fields.
- Nullable owning `workflowId` and `runId` let activities signal their original
  run. Local activities retain known parent IDs; older claims and Server-free
  tests preserve unavailable identity. Guides show retry checks and a run-pinned
  self-signal with a stable application event identity.

## [3.5.1] - 2026-10-25

### Fixed

- Negotiate worker poll progress with supporting Servers, preserving terminal
  status, refusal details and retry headers. Ordinary JSON remains compatible.
  Progress bytes do not extend the complete cURL request deadline.
- Report early worker poll connection failures and gateway cutoffs at warning
  level with observed duration, configured wait and timeout remediation.
  Retries retain the original poll identity.

## [3.5.0] - 2026-10-23

### Added

- `Client::withFailureReportLimit()` narrows the complete encoded failure-report
  budget. Transports may expose a lower known limit. Activity and workflow-task
  reporting accept optional stack traces, and activity reporting accepts
  diagnostics, after all existing arguments.

### Fixed

- Bound failure messages to 62 KiB, stacks to 128 KiB, combined details and
  diagnostics to 64 KiB, and complete encoded reports to 1 MiB by default.
  Markers and JSON escaping count toward these limits. Oversized details remain
  whole valid Avro values or are omitted with original-size diagnostics.
- Preserve original failure types, retry decisions, authored delays and claim
  identities. Local durable failures normalize before workflow code observes
  them, so initial execution, persistence and cold replay agree. Cooperative
  failure IPC has its own diagnostic budget, separate from business payloads.
- Keep ordinary successful payload budgets unchanged. Mixed failure/result
  completions use the existing upload planner without changing or slicing the
  business payload. Unfit required report content refuses explicitly.

## [3.4.1] - 2026-10-23

### Fixed

- Preserve whole-float numeric kinds and the sign of zero in outbound HTTP
  JSON, including nested workflow/schedule memo and search attributes. Integer
  metadata and Avro business payloads retain their existing representation.
  Request-size planning counts the same preserved JSON bytes before uploading
  payloads or submitting an oversized request.

## [3.4.0] - 2026-10-23

### Added

- A configurable total HTTP request deadline for ordinary control calls, with a
  60-second default and typed `request_timeout` failures. Set
  `Client(requestTimeoutSeconds:)` or the framework `request_timeout_seconds`
  setting. A timed-out mutation is not automatically resubmitted.
- A mature socket-client adapter for control calls without cURL, preserving
  PHP 8.1, HTTP-only installations without OpenSSL, proxy routing, certificate
  and hostname verification, and authentication. Incomplete HTTP transfers fail
  before their JSON can be accepted. Injected clients retain their own policies;
  worker polling, lease/heartbeat and payload-transfer budgets stay separate.

## [3.3.0] - 2026-10-23

### Added

- Typed `ServiceOperationOptions::targetNamespace` selection for durable
  workflow service calls, equivalent to the existing `namespace` array option.
  Constructor arguments, caller authority, waiting defaults and replay identity
  remain compatible. Direct service clients select their namespace with
  `Client::withNamespace()` and explicitly refuse this workflow option.

## [3.2.1] - 2026-10-23

### Fixed

- Keep workers running after temporary proxy or connection failures during a
  claimed workflow lease renewal, workflow completion or activity completion.
  Retries retain the original task fence and computed commands or result, so
  an uncertain completion does not invoke the handler again.

## [3.2.0] - 2026-10-21

### Added

- Optional, bounded metadata-only activity lease renewal against runtimes that
  explicitly advertise it, without a new worker protocol floor.
- Automatic lease and Worker-presence maintenance in an independent PHP CLI
  helper while ordinary activity callbacks retain their inline execution and
  application-owned service identities. Custom HTTP/authentication setups can
  provide an explicit fresh-process Client bootstrap.

### Fixed

- Fence late activity outcomes after original lease, business, progress or
  required session authority is lost. Maintenance cannot fabricate application
  heartbeats, restore an expired attempt or reset an original session TTL.

## [3.1.0] - 2026-10-21

### Added

- Optional execution spans and Monolog correlation for workflow/query tasks
  and real activity attempts. Applications own providers, exporters, sampling
  and bounded shutdown. Default installations do not require OpenTelemetry.
- Bounded W3C caller propagation when Server discovery advertises the optional
  observability capability. Run origins parent tasks; real dispatch, command
  and outcome contexts become links after existing authority checks. Baggage
  defaults empty and is excluded from links.
- Fiber scope restoration and fresh child-provider configuration for
  supervised callbacks. Replay does not emit activity attempts for recorded
  results. Existing request IDs and business arguments remain unchanged.

## [3.0.0] - 2026-10-20

### Changed

- Construct a fresh attributed workflow handler for every execution, replay,
  query and update. Register workflow classes or an explicit `WorkflowFactory`
  instead of prebuilt workflow objects. PSR-11 workflow bindings must be
  transient; Laravel and Symfony retain shared injected collaborator identities.
- Run workflow constructors and factories during replay. Keep external side
  effects in activities. Activity services and low-level callable lifetimes
  retain their application-owned behavior.

### Fixed

- Isolate constructor-created nested mutable state across workflow IDs, runs
  and replay attempts. Reject reused or changing factory results before polling
  and report later construction failures as recoverable replay errors.
- Retry expired idle worker I/O budgets with backoff and restore registration
  before acquiring more work. Task and cancellation authority deadlines retain
  their original bounds.

## [2.5.0] - 2026-10-18

### Added

- Replay cooperative cancellation at an original completion-waiting Nexus
  service call. Cooperative workers advertise support for the owned
  `workflow_run` binding. Delivery requires a compatible runtime and preserves
  the original cancellation request and cleanup deadline.

## [2.4.2] - 2026-10-15

### Fixed

- Preserve original query deadlines through loading, preparation and result
  submission. Observe advertised protocol 1.20 authority without renewing it,
  and abandon expired claims without stopping the Worker or invoking a late
  handler. Already-entered synchronous handlers remain non-interruptible.

### Added

- Optional `requireQueryTaskAuthority` pre-registration requirement, with
  explicit transport, legacy and protocol 1.19 compatibility limits.

## [2.4.1] - 2026-10-14

### Fixed

- Include actual lifetime history-cache counters in the worker's shutdown
  diagnostic. Logs and Laravel/Symfony events preserve those counters after
  retained history is cleared.

## [2.4.0] - 2026-10-14

### Added

- Read one workflow activity result with `Client::workflowActivityResult()` on
  Servers that advertise activity-result inspection. Existing payload decoding
  verifies and hydrates only the selected result.

## [2.3.9] - 2026-10-13

### Fixed

- Preserve computed workflow completions through explicitly fenced backend lock
  pressure. Retry identical content with bounded backoff under the original
  task, attempt and owner; reconcile a known committed completion without
  running its handler again. Shutdown and cancellation retain their bounds.
- Use the managed worker lifecycle in worker and shutdown guides. `run()` owns
  registration, heartbeat state and deregistration; a `tick()` loop alone does
  not establish that lifecycle.

## [2.2.7] - 2026-10-11

### Fixed

- Recover orderly worker shutdown from temporary backend pressure when Server
  advertises fenced deregistration. Requests and retries share one bounded
  shutdown budget and preserve the original registration identity. A replayed
  receipt cannot remove a replacement registration. Persistent shutdown
  failures remain visible without replacing an earlier worker error.
- Keep the existing single-attempt shutdown on older Servers. Custom transports
  without bounded I/O make one fenced attempt and report why retry is unavailable.

## [2.2.6] - 2026-10-08

### Fixed

- Keep workers alive when an external payload download temporarily fails
  during a workflow, activity or query poll. Recovery preserves the admitted
  poll request identity and uses the existing observable backoff and worker
  health checks. Authentication, expired references and payload integrity
  failures remain errors.

## [2.1.6] - 2026-09-29

### Fixed

- Request bounded workflow history pages in managed PHP worker polls. Long
  valid histories no longer require an unbounded Server poll response. Direct
  low-level Client polls keep their existing default request behavior.

## [2.1.5] - 2026-09-27

### Fixed

- Preserve an activity's computed result when payload-policy discovery fails
  before its completion request is sent. With Server 2.4.15 or later, the worker
  retries the same fenced completion after the typed backend-loss response,
  without rerunning the activity handler. Other discovery failures remain errors.

## [2.1.4] - 2026-09-26

### Fixed

- Retry an activity completion after a compatible Server reports temporary
  backend loss with an unknown outcome, preserving the original result and
  activity lease. If the first completion committed, recognize the matching
  completed-attempt conflict without rerunning the activity handler. Server
  2.4.13 adds the response; older Servers retain their existing behavior.

## [2.1.3] - 2026-09-26

### Fixed

- Retry a workflow-task completion after a compatible Server reports temporary
  database loss with an unknown outcome, checking the exact task, lease owner,
  and attempt before resending the same completion. If the first completion
  committed, discard the completed-task conflict without rerunning the handler.
  Server 2.4.12 adds the response; older Servers retain their existing behavior.

## [2.1.2] - 2026-09-26

### Fixed

- Retry a workflow-task heartbeat after a compatible Server reports temporary
  database loss with an unknown outcome, checking the exact task, lease owner,
  and attempt before resending the same heartbeat. Server 2.4.11 adds this
  response; older Servers retain their existing behavior.

## [2.1.1] - 2026-09-25

### Fixed

- Wake an idle PHP worker to check other task kinds when a compatible Server
  queues work on the same namespace and task queue. Server 2.4.7 adds the
  optional wake signal; older Servers keep their previous polling behavior.

## [2.1.0] - 2026-09-23

### Added

- Expose failed-run redrive and per-run activity provenance through the client.
  Redrive requires a Server with the run-targeted redrive endpoint; the
  published quickstart is qualified against Server 2.4.0.
- Let workers advertise a source-backed workflow-definition fingerprint so
  redrive can refuse changed or uninspectable workflow code.

### Fixed

- Replay completed activity results copied into a redrive successor without
  scheduling those activities again. Uncaught activity failures carry their
  recorded boundary; handled failures do not claim a resumable step.

## [2.0.11] - 2026-09-21

### Fixed

- Preserve HTTP status when an upstream proxy returns HTML, an empty body, or
  another non-object response. Diagnostics omit the unstructured response body.
- Managed polling and worker heartbeats recover from supported temporary
  upstream failures with capped backoff and responsive shutdown. Uncertain
  polls reuse their identity; already leased tasks are not delayed by heartbeat
  backoff. Ambiguous registration/completion and explicit refusals remain errors.

## [2.0.10] - 2026-09-11

### Fixed

- A repeated long-poll capacity refusal no longer prevents the managed worker
  from polling other task kinds. Explicit empty-task refusals honor backoff,
  heartbeats and shutdown before yielding to activity or query polling.
- Ambiguous transport, database and storage-admission failures retain their
  existing retry and poll-identity behavior; lease fencing is unchanged.

## [2.0.9] - 2026-09-08

### Fixed

- On supporting Servers, retry a draining refusal for a completion payload
  with its exact activity, workflow, or query lease and immutable payload slot.
  Client uploads, unknown capabilities, and hard storage fences remain blocked.
- Preserve computed outcomes during late upload pressure instead of executing
  the handler again. The Server's bounded allowance and namespace quotas still
  apply; stale leases remain errors.

## [2.0.7] - 2026-09-08

### Fixed

- Workers retry explicit storage-admission refusals while preserving poll,
  task and attempt identities. A rejected acknowledgement retains the computed
  result or failure rather than executing its handler again.
- Registration and heartbeat recovery remain interruptible. Shutdown does not
  turn a storage refusal into an activity failure or a successful completion;
  authentication failures, stale leases and ambiguous acknowledgements remain
  explicit errors.

## [2.0.6] - 2026-09-07

### Fixed

- Managed workers retry typed temporary database-unavailable responses during
  registration, heartbeat, and polling. Polls retain the original request ID
  when a task claim's outcome is unknown. Authentication failures, malformed
  responses, and stale-registration fences remain terminal.

## [2.0.5] - 2026-09-06

### Fixed

- Discarding suspended replay Fibers no longer raises a force-close error when
  `finally` contains durable calls. Activity, timer, memo, and operation-handle
  cleanup still follows normal replay, without retaining discarded executions.

## [2.0.4] - 2026-09-06

### Fixed

- Persisted workflow execution and run deadlines raise `WorkflowTimedOut`
  instead of `WorkflowFailed`. Selected-run results and caller wait timeouts
  retain their existing behavior.
- Managed workers continue polling after a completion is rejected because the
  selected run timed out. Task, attempt, and run identity must match; unrelated
  conflicts remain errors and low-level completion calls still expose HTTP 409.

## [2.0.3] - 2026-09-06

### Fixed

- Client reads and worker replay resolve runtime-owned external Avro payloads
  through the authenticated runtime instead of failing on a missing inline blob.
  Downloads retain the namespace and credential role and never use provider URLs
  or storage credentials.
- External payload reads verify reference shape, codec, response metadata, length
  and SHA-256. Downloads are bounded per response, do not follow redirects, and
  surface typed transport/integrity failures instead of lossy JSON fallbacks.
- Custom transports can implement `PayloadTransport`; the built-in PSR-18
  transport supports it. Inline payloads and existing JSON-only custom transports
  retain their previous behavior. `maxExternalPayloadBytes` configures the
  per-response wire-byte limit, which defaults to 64 MiB.

## [2.0.2] - 2026-09-06

### Fixed

- Managed workers recover from classified temporary connection failures during
  polling and worker heartbeats, with capped backoff and interruptible waits.
  Poll identities survive reconnects so Server can reconcile lost responses.
- Guzzle 7 and 8 transport classification keeps TLS/configuration errors,
  malformed responses, and authentication failures explicit. Custom transports
  may identify connection loss with `TransportException`'s
  `transientConnectionFailure` flag; opaque errors are not silently retried.
- Heartbeat retry handling does not recursively wait or repeat activity effects.
  Ambiguous registration and task-completion failures remain surfaced to the
  supervisor; existing lease fencing and terminal worker states are unchanged.

## [2.0.1] - 2026-09-03

### Added

- A task-oriented Message Streams guide and shipped PHP examples now show
  client-role appends with stable message identities alongside deterministic
  single-message and bounded-batch worker consumption.

### Changed

- Qualified the stable PHP SDK against the additive Server `2.1.0` release,
  which preserves worker protocol `1.19` while adding tenant-scoped runtime
  credential management to the Server control plane.

## [2.0.0] - 2026-09-01

### Added

- Service workers can execute deterministically recorded local activities,
  manage typed leased worker sessions, and use bounded sticky workflow caches.
  Replayed local activities never repeat recorded side effects, while expired,
  evicted, replaced, or build-mismatched cache entries force full durable replay.
- `WorkflowContext::upsertMemo()` now authors validated memo patches, replays
  `MemoUpserted` identities, carries opaque payload envelopes, and fails before
  completion when the connected runtime does not advertise memo updates.
- Fiber-backed service workflows can create a package-owned `Saga`, register
  ordinary activity compensations after forward success, and replay them in
  deterministic reverse order. Typed compensation failures retain both the
  failed forward step and failed compensation, while completed compensations
  are not rescheduled after restart or redelivery.
- `WorkflowContext::messageStream()` now consumes named repeated input in
  ordered bounded batches. Runtime-owned cursor and wait metadata survives
  replay, worker replacement, server restart, duplicates, and continue-as-new
  without exposing the reserved transport signal to workflow declarations.
- Fiber-backed service workflows can fan out deferred activities, child
  workflows, and timers with `WorkflowContext::all()` or `parallel()`, including
  mixed and nested groups. Replay preserves declaration-order results, validates
  the language-neutral group/path identity, and resumes partial groups without
  scheduling completed members again.
- Fiber-backed service workflows can use `WorkflowContext::getVersion()` to
  record one durable code-change decision and replay it across worker upgrades.
  `patched()` and `deprecatePatch()` provide the standard boolean patch
  lifecycle, with typed nondeterminism diagnostics for invalid calls or marker
  history.
- Fiber-backed service workflows can use `WorkflowContext::waitCondition()` to
  wait on deterministic state with a stable replay identity and optional
  timeout. The worker emits the Server's `open_condition_wait` command,
  re-evaluates the predicate after signals and updates, and reports a dedicated
  condition-wait diagnostic.
- Run-scoped Workflow Streams now expose typed lifecycle, resumable
  at-least-once consumption, append, close, and errored operations through the
  application-facing client contract. Workflow commands derive append
  idempotency from durable command identity so replay cannot duplicate stream
  records.
- Class-oriented worker authoring with attributes for workflow, activity,
  query, signal, and update contracts; registration validates definitions and
  supports PSR-11 dependency resolution, PSR-3 logging, lifecycle diagnostics,
  and graceful deregistration.
- Framework-independent workflow client fakes and worker handler harnesses with
  assertions for workflow interactions and registered handler behavior.
- A framework-neutral first-run guide and shipped plain-PHP example for Cloud
  and self-hosted Server, including role-scoped credentials, attributed handler
  registration, and Composer autoload discovery across supported layouts.
- A source-free published-package smoke workflow that installs and executes the
  shipped quickstart against a real Server or Cloud-compatible endpoint.
- Optional first-party bridges for Laravel 9-13 and Symfony 6.4-8, including
  native container registration, console workers, configuration validation,
  framework logging and events, and test-client replacement helpers.
- A Laravel-native injectable workflow client that derives the public type from
  a configured attributed service class and uses the configured task queue,
  with explicit ID and start-option overrides when application code needs them.
  Its facade fake records and asserts the same service-class call shape.
- A machine-readable Laravel adoption contract and ownership-first migration
  guide for v1 to v2 embedded, v1 to v2 service mode, and embedded v2 to
  service mode.

### Changed

- Published Laravel qualification now runs a PHP-authored saga with Python
  forward and compensation activities against exact standalone Server and
  managed Cloud targets, restarting the PHP worker during compensation and
  rejecting reordered or duplicate compensation history.
- Published Laravel qualification now cold-replays a partially completed mixed
  and nested group, then exercises activity-only, child-only, and fail-fast
  groups against exact standalone Server and managed Cloud artifacts. Symfony
  qualification retains its ordered activity-group coverage.
- Published Laravel bridge qualification now runs the container-injected
  workflow and activity through Artisan against separately credentialed
  standalone Server and managed Cloud targets, and proves the Laravel fake
  without either runtime.
- Laravel service mode now uses the same runtime URL, namespace, task queue,
  client-token, and worker-token vocabulary as the package quickstart. Worker
  startup reports an explicit registered-and-polling record, and clean
  transition jobs preserve stable-v1 or embedded-v2 history while exercising a
  new service-mode start with the same injected application dependency.
- Replaced prerelease generator-based workflow authoring with Fiber-backed
  straight-line execution. Durable operations now return recorded values or
  throw recorded failures directly at their call sites, while replay retains
  strict command-order, history-shape, and command-detail validation.
- Published the stable PHP SDK `2.0.0`, qualified with Server `2.0.0`.
  Worker registration explicitly advertises memo upserts and
  typed search attributes, with worker protocol `1.19` and explicit floors for
  portable worker affinity (`1.18`) and durable selection (`1.19`). During the
  worker-session lifecycle, session identifiers are canonicalized once so
  create, routing, renewal, explicit close, and shutdown target one identity.
  Package metadata names the exact SDK artifact and exact qualified Server
  artifact. The prereleases remain historical and receive no compatibility
  shim. Avro is the sole public
  Durable Workflow 2.0 payload codec, and non-Avro configuration fails before
  transmission. Managed registration emits an explicit empty validator list,
  while low-level registration documents and preserves that declaration and
  rejects malformed or non-empty claims before transport.
- Replaced the prerelease JSON wrapper with the fixed recursive
  `durable_workflow.protocol.Value` schema and Avro single-object framing.
  `AvroBinaryValue` makes the bytes branch explicit while PHP strings remain
  UTF-8 text. `AvroMapValue` preserves empty maps and numeric-looking string
  keys that native PHP arrays cannot represent, and the reader resolves
  recursive named branches without warning suppression.
- Added golden cross-language fixtures and a repeatable production-path size
  and latency benchmark over the shared checked-in corpus, with an enforced
  regression budget calibrated with explicit headroom.

- Release-plan recovery now consumes immutable, exact-version release-note
  preparation authority before publishing a newly recorded plan.

### Fixed

- Laravel can resolve and constructor-inject both documented application client
  interfaces while an Artisan worker is running with only a worker credential.
  Client credentials remain process-scoped and are validated when an injected
  interface performs its first operation; direct `Client` injection remains an
  explicit eager boundary.
- Workers now reject workflow, update, activity, and query tasks whose root
  `payload_codec` is missing or is not exactly `avro`, before payload decoding
  or user-handler execution, and report `unsupported_payload_codec` through the
  task failure path. Unsupported activity-task codecs are non-retryable so the
  Server terminates the incompatible task instead of redelivering it.
- Workflows can select the first durably committed activity, child workflow,
  timer, or condition result without cancelling siblings. Stable handles allow
  remaining operations to continue, be awaited later, or be cancelled explicitly.
- Laravel role processes can use `DURABLE_WORKFLOW_PROCESS_ROLE` with
  `DURABLE_WORKFLOW_PROCESS_TOKEN` as an explicit single-credential handoff.
  It rejects ambient, incomplete, invalid, and opposite-role authentication
  state. Published qualification uses the handoff after configuration caching
  so its worker and application children never inherit both scoped credentials.
- Laravel role clients now read scoped credentials from the operating-system
  process environment after configuration caching, avoiding stale framework
  environment repositories while preserving worker/client isolation.
- SDK installation now accepts Guzzle 8 as well as Guzzle 7, preserving clean
  installation in Laravel 13 applications while existing Guzzle 7 locks remain
  valid.
- Low-level schedule updates and workflow-task completions now validate only
  their schema-defined durable payload fields as fixed-schema Avro before any
  transport request, while preserving codec-looking memo, search-attribute,
  and failure metadata as user-owned data. Caller-supplied payload arrays must
  use an exact inline Avro envelope or a structurally valid external-storage
  reference, which is preserved for server-side resolution.
- Laravel now resolves shared or role-scoped credentials when each client is
  constructed, keeping secrets out of cached configuration while preserving
  the control/worker privilege boundary.
- Laravel and Symfony now bind separate control-only and worker-only clients for
  scoped Cloud credentials. Missing role credentials fail before transport,
  while the shared self-hosted token remains valid for both roles.
- Graceful worker shutdown now uses the worker-plane registration lifecycle
  route; operator-initiated worker removal remains on the control plane.

- Attribute-discovered workflow entry points, queries, and updates now start
  from clean handler object state for every replay or invocation, without
  losing constructor-injected collaborators. Activity services and explicit
  low-level callables retain their application-owned lifetimes.

- The generated API reference omits its responsive header-menu control when
  the top navigation has no destinations, leaving search and sidebar
  navigation as the useful narrow-viewport interactions.

- The generated API reference constrains and, when needed, wraps its SDK title
  at narrow viewport widths so the shared header controls remain usable without
  document-level horizontal overflow.

- The generated API reference reserves a clear reading lane beside its fixed
  back-to-top utility and removes that utility while mobile navigation or search
  overlays are open.

- The generated API reference now uses Cloudflare Web Analytics with its
  supported cookie-free module loader and token-only configuration, and no
  longer presents analytics consent or preference controls.

- Client construction rejects base URIs ending in the SDK-owned `/api` path
  segment before they can produce duplicated request paths.

- Explicit release recovery rejects terminally superseded plans before and
  after publication preflight while keeping completed-plan verification
  idempotent.

- Managed workers retry the server's fenced registration lock-pressure
  response with bounded backoff before entering the poll loop, while other
  registration failures remain terminal.

## [0.1.12] - 2026-07-19

### Fixed

- Managed workers recognize cancelled workflow tasks reported as no longer
  leased as terminal task races, while requiring the refusal to identify the
  task being acknowledged.

## [0.1.11] - 2026-07-18

### Changed

- Managed workers retry explicitly transient workflow, activity, and query
  poll refusals with observable capped backoff while preserving heartbeats and
  responsive shutdown; workflow-task execution also waits for a successful
  typed lease renewal after transient backend pressure. Unrelated server
  failures and invalid fencing outcomes remain fatal.

## [0.1.10] - 2026-07-17

### Changed

- Managed workers discard workflow, activity, and query tasks whose typed
  acknowledgements report that the leased task became terminal concurrently,
  then continue polling for unrelated work.
- Release recovery creates or verifies the exact planned source tag before
  publishing its GitHub Release, and public workflows qualify every supported
  target branch.

## [0.1.9] - 2026-07-16

### Added

- Automated recovery of the exact PHP SDK release selected by an immutable
  cross-repository release plan.

## [0.1.8] - 2026-07-16

### Added

- Replay-consumed workflow signal declarations and their parameter contracts
  in managed worker registration metadata.

## [0.1.7] - 2026-07-16

### Fixed

- Managed workers resolve their advertised SDK version from the installed
  Composer package instead of a source constant.

## [0.1.6] - 2026-07-15

### Added

- Reflected parameter contracts for declared workflow query and update
  handlers in managed worker registrations.

## [0.1.5] - 2026-07-14

### Added

- Per-workflow query and update command names in managed worker registrations
  so the server can address declared handlers on new runs.

## [0.1.4] - 2026-07-14

### Changed

- Managed workers adopt the server-advertised heartbeat cadence and refresh
  their registration between heartbeat-bounded workflow, activity, and query
  long polls.

## [0.1.3] - 2026-07-14

### Added

- Full workflow, activity, and query poll-response methods that preserve typed
  refusal and protocol metadata.

### Changed

- Managed workers stop polling after stale-registration, drain, and stop
  outcomes while ordinary empty polls remain idle.

## [0.1.2] - 2026-07-14

### Added

- Server-side schedule visibility filters and opaque continuation-token paging.

## [0.1.1] - 2026-07-14

### Added

- Immutable namespace selection and typed global workflow visibility pages.
- Search-attribute administration and namespace external-storage policy updates.
- Avro-backed service-operation start, execute, describe, and cancel APIs.
- Typed cluster discovery plus schedule page, continuation, and history route coverage.

## [0.1.0] - 2026-07-13

### Added

- Framework-neutral control-plane client with current-run and selected-run handles.
- Schedule and namespace management.
- PSR-18 transport and control/worker bearer-token authentication.
- Apache Avro generic-wrapper and typed-schema payload support.
- Remote PHP worker execution, heartbeats, history replay, query/update tasks,
  cancellation, and graceful shutdown.
- Generated API reference and supported PHP-version CI.

[Unreleased]: https://github.com/durable-workflow/sdk-php/compare/3.69.1...HEAD
[3.69.1]: https://github.com/durable-workflow/sdk-php/compare/3.69.0...3.69.1
[3.69.0]: https://github.com/durable-workflow/sdk-php/compare/3.68.0...3.69.0
[3.68.0]: https://github.com/durable-workflow/sdk-php/compare/3.67.1...3.68.0
[3.67.1]: https://github.com/durable-workflow/sdk-php/compare/3.67.0...3.67.1
[3.67.0]: https://github.com/durable-workflow/sdk-php/compare/3.66.1...3.67.0
[3.66.1]: https://github.com/durable-workflow/sdk-php/compare/3.66.0...3.66.1
[3.66.0]: https://github.com/durable-workflow/sdk-php/compare/3.65.2...3.66.0
[3.65.2]: https://github.com/durable-workflow/sdk-php/compare/3.65.1...3.65.2
[3.65.1]: https://github.com/durable-workflow/sdk-php/compare/3.65.0...3.65.1
[3.65.0]: https://github.com/durable-workflow/sdk-php/compare/3.64.2...3.65.0
[3.64.2]: https://github.com/durable-workflow/sdk-php/compare/3.64.1...3.64.2
[3.64.1]: https://github.com/durable-workflow/sdk-php/compare/3.64.0...3.64.1
[3.64.0]: https://github.com/durable-workflow/sdk-php/compare/3.63.3...3.64.0
[3.63.3]: https://github.com/durable-workflow/sdk-php/compare/3.63.2...3.63.3
[3.63.2]: https://github.com/durable-workflow/sdk-php/compare/3.63.1...3.63.2
[3.63.1]: https://github.com/durable-workflow/sdk-php/compare/3.63.0...3.63.1
[3.63.0]: https://github.com/durable-workflow/sdk-php/compare/3.62.1...3.63.0
[3.62.1]: https://github.com/durable-workflow/sdk-php/compare/3.62.0...3.62.1
[3.62.0]: https://github.com/durable-workflow/sdk-php/compare/3.61.1...3.62.0
[3.61.1]: https://github.com/durable-workflow/sdk-php/compare/3.61.0...3.61.1
[3.61.0]: https://github.com/durable-workflow/sdk-php/compare/3.60.0...3.61.0
[3.60.0]: https://github.com/durable-workflow/sdk-php/compare/3.59.0...3.60.0
[3.59.0]: https://github.com/durable-workflow/sdk-php/compare/3.58.1...3.59.0
[3.58.1]: https://github.com/durable-workflow/sdk-php/compare/3.58.0...3.58.1
[3.58.0]: https://github.com/durable-workflow/sdk-php/compare/3.57.0...3.58.0
[3.57.0]: https://github.com/durable-workflow/sdk-php/compare/3.56.0...3.57.0
[3.56.0]: https://github.com/durable-workflow/sdk-php/compare/3.55.1...3.56.0
[3.55.1]: https://github.com/durable-workflow/sdk-php/compare/3.55.0...3.55.1
[3.55.0]: https://github.com/durable-workflow/sdk-php/compare/3.54.0...3.55.0
[3.54.0]: https://github.com/durable-workflow/sdk-php/compare/3.53.1...3.54.0
[3.53.1]: https://github.com/durable-workflow/sdk-php/compare/3.53.0...3.53.1
[3.53.0]: https://github.com/durable-workflow/sdk-php/compare/3.52.1...3.53.0
[3.52.1]: https://github.com/durable-workflow/sdk-php/compare/3.52.0...3.52.1
[3.52.0]: https://github.com/durable-workflow/sdk-php/compare/3.51.0...3.52.0
[3.51.0]: https://github.com/durable-workflow/sdk-php/compare/3.50.0...3.51.0
[3.50.0]: https://github.com/durable-workflow/sdk-php/compare/3.49.0...3.50.0
[3.49.0]: https://github.com/durable-workflow/sdk-php/compare/3.48.1...3.49.0
[3.48.1]: https://github.com/durable-workflow/sdk-php/compare/3.48.0...3.48.1
[3.48.0]: https://github.com/durable-workflow/sdk-php/compare/3.47.1...3.48.0
[3.47.1]: https://github.com/durable-workflow/sdk-php/compare/3.47.0...3.47.1
[3.47.0]: https://github.com/durable-workflow/sdk-php/compare/3.46.1...3.47.0
[3.46.1]: https://github.com/durable-workflow/sdk-php/compare/3.46.0...3.46.1
[3.46.0]: https://github.com/durable-workflow/sdk-php/compare/3.45.1...3.46.0
[3.45.1]: https://github.com/durable-workflow/sdk-php/compare/3.45.0...3.45.1
[3.45.0]: https://github.com/durable-workflow/sdk-php/compare/3.44.0...3.45.0
[3.44.0]: https://github.com/durable-workflow/sdk-php/compare/3.43.0...3.44.0
[3.43.0]: https://github.com/durable-workflow/sdk-php/compare/3.42.1...3.43.0
[3.42.1]: https://github.com/durable-workflow/sdk-php/compare/3.42.0...3.42.1
[3.42.0]: https://github.com/durable-workflow/sdk-php/compare/3.41.1...3.42.0
[3.41.1]: https://github.com/durable-workflow/sdk-php/compare/3.41.0...3.41.1
[3.41.0]: https://github.com/durable-workflow/sdk-php/compare/3.40.0...3.41.0
[3.40.0]: https://github.com/durable-workflow/sdk-php/compare/3.39.0...3.40.0
[3.39.0]: https://github.com/durable-workflow/sdk-php/compare/3.38.0...3.39.0
[3.34.0]: https://github.com/durable-workflow/sdk-php/compare/3.33.0...3.34.0
[3.3.0]: https://github.com/durable-workflow/sdk-php/compare/3.2.1...3.3.0
[3.2.1]: https://github.com/durable-workflow/sdk-php/compare/3.2.0...3.2.1
[3.2.0]: https://github.com/durable-workflow/sdk-php/compare/3.1.0...3.2.0
[0.1.12]: https://github.com/durable-workflow/sdk-php/compare/0.1.11...0.1.12
[0.1.11]: https://github.com/durable-workflow/sdk-php/compare/0.1.10...0.1.11
[0.1.10]: https://github.com/durable-workflow/sdk-php/compare/0.1.9...0.1.10
[0.1.9]: https://github.com/durable-workflow/sdk-php/compare/0.1.8...0.1.9
[0.1.8]: https://github.com/durable-workflow/sdk-php/compare/0.1.7...0.1.8
[0.1.7]: https://github.com/durable-workflow/sdk-php/compare/0.1.6...0.1.7
[0.1.6]: https://github.com/durable-workflow/sdk-php/compare/0.1.5...0.1.6
[0.1.5]: https://github.com/durable-workflow/sdk-php/compare/0.1.4...0.1.5
[0.1.4]: https://github.com/durable-workflow/sdk-php/compare/0.1.3...0.1.4
[0.1.3]: https://github.com/durable-workflow/sdk-php/compare/0.1.2...0.1.3
[0.1.2]: https://github.com/durable-workflow/sdk-php/compare/0.1.1...0.1.2
[0.1.1]: https://github.com/durable-workflow/sdk-php/compare/0.1.0...0.1.1
[0.1.0]: https://github.com/durable-workflow/sdk-php/releases/tag/0.1.0
