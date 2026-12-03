# Payload decode recovery corpus

`payload-decode-recovery-v1.json` is byte-identical to durable-workflow/.github
commit `37ad3ee60b2be001adeae8cb07f0ff7c11df7a2f`, path
`conformance/payloads/payload-decode-recovery-v1.json`:

- Git blob: `ef4e5503b30d371b603011d48a523efe4a6207ca`
- SHA-256: `14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852`
- Size: 10,188 bytes; five cases: `activity_result`, `signal_input`,
  `update_input`, `child_result` and `external_payload`.

`PayloadDecodeRecoveryTest` checks this identity and runs every case through a
real PHP `Worker`, `Client` and `Psr18Transport` against an in-memory runtime.
For each case it asserts the fenced workflow-task fault (`payload_type_mismatch`,
the event's `failure.sequence` and `failure.codec_error`), that workflow code
cannot catch it, two fenced attempts with no workflow command, fixed fault text
with and without payload protection, and that a compatible worker or the
restored external object completes the same run with the recorded payload bytes.

The PHP adapter keeps every history sequence and the failing event type:

- PHP authors no signal waits. The signal case's `SignalWaitOpened` and
  `SignalApplied` are replayed as the `ConditionWaitOpened` and
  `ConditionWaitSatisfied` that a PHP `waitCondition()` on the signal records.
- PHP update handlers never run during replay, so the committed update is bound
  where workflow code reads it: `updates('record', ['Value' => kind])`. That case
  faults on the timer-resume task after its checkpoint, as in the source
  update-argument fixture.
- The external object is served through PHP's runtime external payload
  reference (`durable-workflow.v2.runtime-external-payload-reference.v1`) with the
  fixture's `sha256` and `size_bytes`. The fixture `uri` has no PHP equivalent.

The Native describe fields for repeated-fault backoff
(`workflow_task_retry.available_at` and `consecutive_fault_count`) and live
stale-attempt rejection need a released Server with server#1501 (Native 3.35.1).
These tests do not run a Server. `tests/Integration/ExternalPayloadDecodeRecoveryTest`
runs the external case against an installed Native Server.
