# PHP payload decode recovery

Runs the five cases of the shared
[payload decode-recovery corpus](https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json)
with the published PHP SDK that `composer.json` here requires, installed from
Packagist into a fresh consumer from the committed `composer.lock`, and a
published Native image on SQLite:

```sh
scripts/conformance/decode_recovery/run.sh ghcr.io/durable-workflow/server:3.53.0 /tmp/decode-recovery
```

Set `DR_CASES` to run a subset, `DR_CONTAINER_PREFIX` to name the containers
and network (removed on exit), and `DR_PHP_IMAGE` to change the PHP runtime. After changing the SDK version or
the platform PHP in `composer.json`, refresh the lock with `composer update`.
The result directory receives one JSON report per case, the Native image
digest, the Composer version and the consumer's `composer.lock`.

A case passes when:

- the incompatible worker (or the tampered external object) produces two
  recoverable workflow-task faults with reason `payload_type_mismatch`,
  `failure.sequence` equal to the history position of the undecodable event
  and a normalized `failure.codec_error`;
- each fault is fenced: Native records it on the claimed task and attempt,
  refuses the same report again with 409 `task_not_leased` and
  `recorded: false`, and moves `workflow_task_retry` to a new task with
  `consecutive_fault_count` 1 then 2, the first retry at least 1 s away;
- the second task is not claimed before the first retry's `available_at`;
- the run stays open and its committed history is unchanged by both faults;
- a compatible worker (or the restored object) completes the same run without
  repeating the settled activity, child or update; and
- the completed run's export replays offline with the compatible workflow.

| Case | Undecodable event | Incompatible binding | Repair |
| --- | --- | --- | --- |
| `activity_result` | `ActivityCompleted` | `long` for a map result | compatible worker |
| `signal_input` | `SignalReceived` | `long` for a map signal argument | compatible worker |
| `update_input` | `UpdateAccepted` of an update already accepted and completed | `['Value' => map]` for a long | compatible worker |
| `child_result` | `ChildRunCompleted` | `long` for a map result | compatible worker |
| `external_payload` | `ActivityCompleted` whose external object was altered | none | restore the object |

## PHP-specific notes

- Each phase uses a fresh registered worker. The activity and the child leaf
  run on workers without the parent workflow, so no worker reads the recorded
  result before the fault phase (or before the external object is altered).
- PHP waits for a signal with `waitCondition()` over `signals()`, and reads a
  committed update through `updates()`; update handlers do not run on replay,
  so the update case faults on the timer-resume task after its checkpoint.
- The external case stores activity results above 16 bytes in a dedicated
  namespace's local external storage. PHP verifies the object's SHA-256 and
  reports `external_payload_sha256_mismatch`.
- The offline replay uses the SDK client's export, which resolves and verifies
  external references, and `Replayer::replay()`.
