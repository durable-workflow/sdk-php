#!/usr/bin/env python3
"""Record and compare exact Composer consumers on disposable Native."""

import argparse
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import subprocess
import tempfile
import time
from urllib.request import urlopen
from uuid import uuid4

NATIVE = "ghcr.io/durable-workflow/server@sha256:"
REORDER = "reorder-after-restart"
CHECKPOINT = "cross-release-resume"
FIXTURE = Path(__file__).with_name("fixture.php").resolve()
FAMILY_TRIGGER = {
    "signal-wait": ("signal", "input", "until-input"),
    "update-wait": ("update", "record", "until-update"),
}
ACTIVITY_OPTIONS = (
    "queue", "local_activity", "retry_policy", "cancellation_policy", "start_to_close_timeout",
    "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
)


@dataclass(frozen=True)
class Consumer:
    autoload: Path
    image: str


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def docker(*args, check=True):
    return subprocess.run(
        ["docker", *args], text=True, capture_output=True, check=check, timeout=25,
    ).stdout.strip()


@contextmanager
def native(image):
    if not re.fullmatch(re.escape(NATIVE) + "[a-f0-9]{64}", image):
        raise ValueError("expected an immutable published Native image index")
    name = "sdk-rust-release-replay-" + uuid4().hex[:12]
    with tempfile.TemporaryDirectory(prefix=name + "-") as directory:
        token_file = Path(directory) / "token"
        token_file.write_text("fixture-" + secrets.token_hex(24))
        token_file.chmod(0o600)
        user = f"{os.getuid()}:{os.getgid()}"
        try:
            docker(
                "run", "-d", "--rm", "--init", "--name", name, "--user", user,
                "--cpus", "1.5", "--memory", "1g", "--pids-limit", "256",
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "-p", "127.0.0.1::8080",
                "--tmpfs", f"/fixture:rw,size=100m,uid={os.getuid()},gid={os.getgid()},mode=0700",
                "--mount", f"type=bind,src={token_file},dst=/fixture-token,readonly",
                "-e", "DB_CONNECTION=sqlite", "-e", "DB_DATABASE=/fixture/server.sqlite",
                "--entrypoint", "/bin/sh", image, "-ec",
                'DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; '
                'exec /usr/local/bin/durable-workflow-server',
            )
            address = docker("port", name, "8080/tcp")
            if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", address):
                raise RuntimeError("Native must be published to an isolated loopback port")
            endpoint = f"http://{address}"
            deadline = time.monotonic() + 30
            while True:
                try:
                    with urlopen(endpoint + "/api/ready", timeout=1):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("disposable Native failed to become ready") from None
                    time.sleep(0.2)
            yield {
                "DURABLE_WORKFLOW_RUNTIME_URL": endpoint,
                "DW_REPLAY_TOKEN_FILE": str(token_file),
            }
        finally:
            docker("stop", "-t", "4", name, check=False)
            deadline = time.monotonic() + 8
            while docker("ps", "-aq", "--filter", f"name=^{name}$"):
                if time.monotonic() >= deadline:
                    raise RuntimeError("disposable Native container was not removed")
                time.sleep(0.2)


def command(consumer, name, env, operation, arguments):
    # Failure stack traces are retained verbatim. Always use neutral paths
    # for both worker code and installed SDK files.
    mounts = [
        (FIXTURE.parent, "/app/fixture"),
        (consumer.autoload.parent.parent, "/app/consumer"),
    ]
    argv = ["php", "/app/fixture/fixture.php", "/app/consumer/vendor/autoload.php", operation]
    network = "none"
    runtime = []
    if operation == "replay":
        mounts.append((Path(arguments[0]).resolve(), "/app/history.json"))
        argv.append("/app/history.json")
    else:
        network = "host"
        endpoint = env["DURABLE_WORKFLOW_RUNTIME_URL"]
        if not re.fullmatch(r"http://127\.0\.0\.1:[0-9]+", endpoint):
            raise RuntimeError("fixture endpoint must be disposable loopback Native")
        runtime = ["--env", f"DURABLE_WORKFLOW_RUNTIME_URL={endpoint}"]
        mounts.append((Path(env["DW_REPLAY_TOKEN_FILE"]), "/app/fixture-token"))
        argv.append("/app/fixture-token")
        if operation == "worker" and len(arguments) == 2:
            mounts.append((Path(arguments[1]).resolve(), "/app/control.json"))
            arguments = (arguments[0], "/app/control.json")
        argv.extend(arguments)
    return [
        "docker", "run", "--rm", "--init", "--pull", "never", "--name", name, "--network", network,
        "--user", f"{os.getuid()}:{os.getgid()}", "--cpus", "1", "--memory", "512m",
        "--pids-limit", "128", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--read-only", "--tmpfs", "/tmp:rw,size=64m", "--workdir", "/app",
        *runtime, *(arg for mount, target in mounts for arg in ("--mount", f"type=bind,src={mount},dst={target},readonly")),
        consumer.image, *argv,
    ]


def invoke(consumer, env, *args):
    name = f"sdk-rust-php-replay-cli-{uuid4().hex[:12]}"
    try:
        response = subprocess.run(command(consumer, name, env, args[0], args[1:]), text=True, capture_output=True, timeout=25)
    except subprocess.TimeoutExpired:
        docker("stop", "-t", "3", name, check=False)
        raise RuntimeError(f"fixture {args[0]} timed out") from None
    if response.returncode:
        message = response.stderr.strip()
        if token := env.get("DW_REPLAY_TOKEN_FILE"):
            message = message.replace(Path(token).read_text(), "[redacted]")
        raise RuntimeError(f"fixture {args[0]} returned {response.returncode}: {message}")
    return json.loads(response.stdout)


def read_worker_line(stream):
    with selectors.DefaultSelector() as ready:
        ready.register(stream, selectors.EVENT_READ)
        if not ready.select(timeout=20):
            raise RuntimeError("fixture worker did not return its expected observation")
        return stream.readline()


@contextmanager
def worker(consumer, env, control=None):
    worker_id = "php-replay-" + uuid4().hex[:12]
    name = "sdk-rust-" + worker_id
    arguments = [worker_id, str(control)] if control else [worker_id]
    with subprocess.Popen(
        command(consumer, name, env, "worker", arguments),
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    ) as process:
        try:
            if read_worker_line(process.stdout) != b"registered\n":
                raise RuntimeError(f"{worker_id} did not register the fixture workflows")
            yield worker_id, process.stdout
            if process.poll() is not None:
                raise RuntimeError(f"{worker_id} exited before the handoff")
        finally:
            if process.poll() is None:
                docker("stop", "-t", "5", name, check=False)
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
            if docker("ps", "-aq", "--filter", f"name=^{name}$"):
                raise RuntimeError("disposable PHP worker container was not removed")


def wait_export(binary, env, run, predicate):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        export = invoke(binary, env, "export", run["workflow_id"], run["run_id"])
        if export["workflow"]["run_id"] != run["run_id"]:
            raise RuntimeError("history export changed the run identity")
        events = export["history_events"]
        if predicate(events):
            return export
        if any(event_kind(event) == "WorkflowFailed" for event in events):
            raise RuntimeError(f"{run['workflow_id']} failed before the expected replay checkpoint")
        time.sleep(0.2)
    raise RuntimeError(
        f"{run['workflow_id']} timed out waiting for the expected history: "
        f"{[event_kind(event) for event in events]}"
    )


def event_kind(event):
    return event.get("event_type") or event["type"]


def event_is(event, event_type, name=None):
    return event_kind(event) == event_type and (
        name is None or event["payload"].get("condition_key") == name
    )


def prepare(binary, env, family):
    run = invoke(binary, env, "start", family, f"{family}-{uuid4().hex[:10]}")
    if family in FAMILY_TRIGGER:
        command, name, checkpoint = FAMILY_TRIGGER[family]
        wait_export(binary, env, run, lambda events: any(event_is(event, "ConditionWaitOpened", checkpoint) for event in events))
        if command == "signal":
            invoke(binary, env, command, run["workflow_id"], run["run_id"], name)
        else:
            invoke(binary, env, command, run["workflow_id"], run["run_id"])
            # An update can settle on its dedicated task. A signal makes the
            # workflow evaluate the condition, which reads the committed update.
            invoke(binary, env, "signal", run["workflow_id"], run["run_id"], "drive")
    prefix = wait_export(binary, env, run, lambda events: any(
        event_is(event, "ConditionWaitOpened", CHECKPOINT) for event in events
    ))
    return run, prefix


def finish(binary, env, run):
    invoke(binary, env, "signal", run["workflow_id"], run["run_id"], "resume")
    return wait_export(binary, env, run, lambda events: any(
        event_is(event, "WorkflowCompleted") for event in events
    ))


def options(payload, names):
    return {name: payload[name] for name in names if name in payload}


def authored_command(kind, payload, children):
    if kind == "ActivityScheduled":
        activity = payload["activity"]
        return "schedule_activity", {
            "activity_type": payload["activity_type"],
            "arguments": activity["arguments"],
            "options": options(activity, ACTIVITY_OPTIONS),
        }
    if kind == "TimerScheduled" and payload.get("timer_kind") != "condition_timeout":
        return "start_timer", {"delay_seconds": payload["delay_seconds"]}
    if kind == "SignalWaitOpened":
        return "open_signal_wait", {
            "name": payload["signal_name"], "options": options(payload, ("timeout_seconds",)),
        }
    if kind == "ConditionWaitOpened":
        return "open_condition_wait", {
            "name": payload["condition_key"],
            "predicate": payload["condition_definition_fingerprint"],
            "options": options(payload, ("timeout_seconds", "condition_wait_occurrence_id",
                                        "condition_wait_resolution_clock_policy")),
        }
    if kind == "VersionMarkerRecorded":
        return "record_version_marker", {
            "marker_id": payload["change_id"], "version": payload["version"],
            "options": options(payload, ("min_supported", "max_supported")),
        }
    if kind == "ChildWorkflowScheduled":
        child = children[payload["child_workflow_run_id"]]
        arguments = child["payloads"]["arguments"]["data"]
        return "start_child_workflow", {
            "workflow_type": payload["child_workflow_type"], "arguments": {
                "codec": child["payloads"]["codec"], "blob": arguments,
            } if isinstance(arguments, str) else arguments,
            "options": {"queue": child["workflow"]["queue"], **options(
                payload, ("retry_policy", "parent_close_policy", "cancellation_policy", "timeout_policy"),
            )},
        }
    if kind == "UpdateCompleted" and "result" in payload:
        return "complete_update", {"name": payload["update_name"], "result": payload["result"]}
    if kind == "ConditionWaitSatisfied" and payload.get("task", {}).get("type") == "workflow":
        return "resolve_condition_wait", {"satisfied": True, "options": {}}
    if kind == "WorkflowCompleted":
        return "complete_workflow", {"result": payload["output"]}
    return None


def decision_record(export, binary, env):
    boundaries = {}
    decisions = {}
    children = {}
    checkpoint = None
    terminal = None
    for event in export["history_events"]:
        payload = event["payload"]
        history_sequence = event["sequence"]
        task_id = payload.get("task", {}).get("id")
        boundary = boundaries.setdefault(task_id, history_sequence - 1) if task_id else history_sequence - 1
        kind = event_kind(event)
        if kind == "ChildWorkflowScheduled":
            run_id = payload["child_workflow_run_id"]
            children[run_id] = invoke(binary, env, "export", payload["child_workflow_instance_id"], run_id)
        if command := authored_command(kind, payload, children):
            command_type, authored = command
            decisions.setdefault(boundary, []).append({
                "sequence": payload.get("sequence"), "command_type": command_type, "authored": authored,
            })
        if event_is(event, "ConditionWaitOpened", CHECKPOINT):
            checkpoint = history_sequence
        if kind == "WorkflowCompleted":
            terminal = {"status": "completed", "result": payload["output"]}
    if checkpoint is None or terminal is None or not any(boundary >= checkpoint for boundary in decisions):
        raise RuntimeError("the recorded run needs a persisted checkpoint, later decisions and terminal result")
    return {
        "checkpoint_history_sequence": checkpoint,
        "decisions": [
            {"index": index, "history_sequence": boundary, "commands": commands}
            for index, (boundary, commands) in enumerate(decisions.items(), start=1)
        ],
        "terminal": terminal,
    }


def assert_replay(binary, history, expected):
    report = invoke(binary, {}, "replay", str(history))
    commands = [{"type": "complete_workflow", "result": expected["terminal"]["result"]}]
    after_checkpoint = [
        command for decision in expected["decisions"]
        if decision["history_sequence"] >= expected["checkpoint_history_sequence"]
        for command in decision["commands"]
    ]
    if [command["command_type"] for command in after_checkpoint] != [
        "resolve_condition_wait", "schedule_activity", "complete_workflow",
    ]:
        raise RuntimeError(f"unexpected post-checkpoint commands in {history.name}")
    activity = options(after_checkpoint[1]["authored"], ("activity_type", "arguments"))
    if not report.get("completed") or report["commands"] != commands or report["after_checkpoint_activity"] != activity:
        raise RuntimeError(f"offline replay changed post-checkpoint decisions in {history.name}")


def checked_history(directory, filename, digest):
    path = directory / filename
    if sha256(path.read_bytes()).hexdigest() != digest:
        raise RuntimeError(f"retained replay checksum differs for {filename}")
    return path


def assert_retained_replay(binary, directory, retained, families):
    for family in families:
        expected = retained["cases"][family]
        history = checked_history(directory, f"{family}.json", expected["sha256"])
        assert_replay(binary, history, expected)
    control = retained["controls"][REORDER]
    path = checked_history(directory, f"controls/{REORDER}.json", control["sha256"])
    history = json.loads(path.read_text())
    actual = reorder_mismatch(history, invoke(binary, {}, "replay", str(path)).get("failure"))
    if actual != control["expected"]:
        raise RuntimeError("offline refusal differs from the retained diagnostic")


def reorder_control(history):
    events = deepcopy(history["history_events"])
    completed = [event for event in events if event_is(event, "ActivityCompleted")][:2]
    first, second = completed
    if first["payload"]["sequence"] != 1 or second["payload"]["sequence"] != 2:
        raise RuntimeError("reorder control requires the fixed sequential activity pair")
    replacement = second["payload"]["result"]
    if replacement == first["payload"]["result"]:
        raise RuntimeError("the reorder control needs distinguishable activity results")
    first["payload"]["result"] = replacement
    scheduled = next(event for event in events if (
        event_is(event, "ActivityScheduled") and event["payload"]["sequence"] == 2
    ))
    control = {
        "schema": "durable-workflow.cross-release-replay-control.v1",
        "history_events": events,
    }
    expected = {
        "type": "workflow_history_shape_mismatch",
        "history_sequence": scheduled["sequence"],
        "recorded": "schedule_activity",
        "replayed": "start_timer",
    }
    return control, expected, replacement


def reorder_mismatch(history, failure):
    expected = {
        "reason": "workflow_nondeterministic", "sequence": 2,
        "expected": "activity", "actual": "timer",
    }
    if failure != expected:
        raise RuntimeError(f"reorder control did not refuse the recorded activity: {failure}")
    scheduled = next(event for event in history["history_events"] if (
        event_is(event, "ActivityScheduled") and event["payload"]["sequence"] == failure["sequence"]
    ))
    command = {"activity": "schedule_activity", "timer": "start_timer"}
    return {
        "type": "workflow_history_shape_mismatch",
        "history_sequence": scheduled["sequence"],
        "recorded": command[failure["expected"]],
        "replayed": command[failure["actual"]],
    }


def run_reorder(producer, consumer, env, directory, retained=None):
    with worker(producer, env) as (first_worker, _):
        run, prefix = prepare(producer, env, REORDER)
    control, expected, replacement = reorder_control(prefix)
    if retained is not None and retained["controls"][REORDER]["expected"] != expected:
        raise RuntimeError("the reordered delivery disagrees with the retained diagnostic")
    control_directory = directory / "controls"
    control_directory.mkdir()
    path = control_directory / f"{REORDER}.json"
    write_json(path, control)
    offline = reorder_mismatch(control, invoke(consumer, {}, "replay", str(path)).get("failure"))
    with tempfile.TemporaryDirectory(prefix="sdk-rust-reorder-value-") as temporary:
        value = Path(temporary) / "result.json"
        write_json(value, replacement)
        with worker(consumer, env, value) as (replacement_worker, stream):
            if first_worker == replacement_worker:
                raise RuntimeError("reorder control did not replace the original worker")
            invoke(consumer, env, "signal", run["workflow_id"], run["run_id"], "resume")
            line = read_worker_line(stream)
            if not line.startswith(b"control "):
                raise RuntimeError("restarted worker produced no reorder refusal")
            live = reorder_mismatch(prefix, json.loads(line.removeprefix(b"control ")))
            observed = invoke(consumer, env, "export", run["workflow_id"], run["run_id"])
            if observed["history_events"][:len(prefix["history_events"])] != prefix["history_events"]:
                raise RuntimeError("reorder control changed the recorded history prefix")
            if any(event_is(event, "WorkflowCompleted") for event in observed["history_events"]):
                raise RuntimeError("reorder control allowed the run to complete")
    if offline != expected or live != expected:
        raise RuntimeError("offline and live reorder reports must match the expected protocol fields")
    write_json(directory / f"{REORDER}.expected.json", expected)
    write_json(directory / f"{REORDER}.receipt.json", {
        "run_id": run["run_id"], "producer_worker": first_worker,
        "replacement_worker": replacement_worker,
        "expected": expected, "offline": offline, "live": live,
    })
    print(f"{directory.name} {REORDER}: offline and restarted worker refused", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--php-image", required=True)
    parser.add_argument("--contract", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--first", type=Path, required=True)
    parser.add_argument("--second", type=Path, required=True)
    parser.add_argument("--retained", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", args.php_image):
        parser.error("expected the immutable PHP fixture image config ID")
    families = json.loads(args.contract.read_text())["families"]
    binaries = [Consumer(path.resolve(), args.php_image) for path in (args.first, args.second)]
    retained = None
    if args.retained:
        retained = json.loads((args.retained / "manifest.json").read_text())
        assert_retained_replay(binaries[1], args.retained, retained, families)
    args.out.mkdir(parents=True, exist_ok=True)
    with native(args.image) as env:
        for index, binary in enumerate(binaries):
            peer = binaries[1 - index]
            directory = args.out / ("first" if index == 0 else "second")
            directory.mkdir()
            baseline = {}
            with worker(binary, env) as (producer, _):
                for family in families:
                    run, _ = prepare(binary, env, family)
                    export = finish(binary, env, run)
                    history = directory / f"{family}.json"
                    write_json(history, export)
                    baseline[family] = decision_record(export, binary, env)
                    if retained and any(
                        baseline[family][field] != retained["cases"][family][field]
                        for field in ("checkpoint_history_sequence", "decisions", "terminal")
                    ):
                        raise RuntimeError(f"{directory.name} {family} differs from the retained predecessor decisions")
                    write_json(directory / f"{family}.decisions.json", baseline[family])
                    assert_replay(peer, history, baseline[family])
                pending = {family: prepare(binary, env, family) for family in families}
            with worker(peer, env) as (replacement, _):
                if producer == replacement:
                    raise RuntimeError("worker identity did not change at restart")
                for family, (run, prefix) in pending.items():
                    resumed = finish(peer, env, run)
                    if resumed["history_events"][:len(prefix["history_events"])] != prefix["history_events"]:
                        raise RuntimeError(f"{family} changed the persisted checkpoint prefix")
                    later = resumed["history_events"][len(prefix["history_events"]):]
                    authored = [
                        event for event in later
                        if event_kind(event) in ("ActivityScheduled", "WorkflowCompleted")
                    ]
                    if [event_kind(event) for event in authored] != ["ActivityScheduled", "WorkflowCompleted"] or any(
                        event["payload"]["task"]["lease_owner"] != replacement for event in authored
                    ):
                        raise RuntimeError(f"{family} has no activity and completion from the replacement worker")
                    record = decision_record(resumed, peer, env)
                    if record != baseline[family]:
                        write_json(directory / f"{family}.resumed-decisions.json", record)
                        raise RuntimeError(f"{family} changed authored decisions under replacement")
                    write_json(directory / f"{family}.receipt.json", {
                        "run_id": run["run_id"], "producer_worker": producer,
                        "replacement_worker": replacement,
                        "checkpoint_history_sequence": record["checkpoint_history_sequence"],
                    })
                    print(f"{directory.name} {family}: offline and restarted worker passed", flush=True)
            run_reorder(binary, peer, env, directory, retained)


if __name__ == "__main__":
    main()
