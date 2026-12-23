#!/usr/bin/env python3
"""Record and compare exact Composer consumers on disposable Native."""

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
import shutil
import subprocess
import tempfile
import time
from urllib.request import urlopen
from urllib.parse import urlsplit, urlunsplit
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
# What Server 3.77.0 records for an activity that names no retry policy. Older Servers record nothing.
DEFAULT_RETRY_POLICY = {
    "snapshot_version": 1, "max_attempts": None, "backoff_seconds": [1, 2, 4, 8, 16, 32, 64, 100],
    "non_retryable_error_types": [], "start_to_close_timeout": None, "schedule_to_start_timeout": None,
    "schedule_to_close_timeout": None, "heartbeat_timeout": None,
}


@dataclass(frozen=True)
class Consumer:
    autoload: Path
    image: str

    def __post_init__(self):
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", self.image):
            raise ValueError("expected the immutable PHP fixture image config ID")


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def docker(*args, check=True):
    return subprocess.run(
        ["docker", *args], text=True, capture_output=True, check=check, timeout=25,
    ).stdout.strip()


def published(image):
    return re.fullmatch(re.escape(NATIVE) + "[a-f0-9]{64}", image) is not None


class Native:
    """A disposable Server whose database outlives a change to another release."""

    def __init__(self, directory):
        self.name = "sdk-rust-release-replay-" + uuid4().hex[:12]
        self.image = None
        self.token_file = directory / "token"
        self.token_file.write_text("fixture-" + secrets.token_hex(24))
        self.token_file.chmod(0o600)
        self.database = directory / "database"
        self.database.mkdir(mode=0o700)
        self.env = {"DW_REPLAY_TOKEN_FILE": str(self.token_file)}

    def start(self, image):
        if not published(image):
            raise ValueError("expected an immutable published Native image index")
        if image == self.image:
            return
        self.stop()
        docker(
            "run", "-d", "--rm", "--init", "--name", self.name, "--user", f"{os.getuid()}:{os.getgid()}",
            "--cpus", "1.5", "--memory", "1g", "--pids-limit", "256",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "-p", "127.0.0.1::8080",
            "--mount", f"type=bind,src={self.database},dst=/fixture",
            "--mount", f"type=bind,src={self.token_file},dst=/fixture-token,readonly",
            "-e", "DB_CONNECTION=sqlite", "-e", "DB_DATABASE=/fixture/server.sqlite",
            "--entrypoint", "/bin/sh", image, "-ec",
            'DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; '
            'exec /usr/local/bin/durable-workflow-server',
        )
        self.image = image
        address = docker("port", self.name, "8080/tcp")
        if not re.fullmatch(r"127\.0\.0\.1:\d+", address, re.ASCII):
            raise RuntimeError("Native must be published to an isolated loopback port")
        endpoint = urlunsplit(("http", address, "", "", ""))
        deadline = time.monotonic() + 30
        while True:
            try:
                with urlopen(endpoint + "/api/ready", timeout=1):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("disposable Native failed to become ready") from None
                time.sleep(0.2)
        self.env["DURABLE_WORKFLOW_RUNTIME_URL"] = endpoint

    def stop(self):
        docker("stop", "-t", "4", self.name, check=False)
        deadline = time.monotonic() + 8
        while docker("ps", "-aq", "--filter", f"name=^{self.name}$"):
            if time.monotonic() >= deadline:
                raise RuntimeError("disposable Native container was not removed")
            time.sleep(0.2)


@contextmanager
def native(image):
    with tempfile.TemporaryDirectory(prefix="sdk-rust-release-replay-") as directory:
        server = Native(Path(directory))
        try:
            server.start(image)
            yield server
        finally:
            server.stop()


def command(consumer, name, env, operation, arguments, *, data=None):
    # Failure stack traces are retained verbatim. Always use neutral paths
    # for both worker code and installed SDK files.
    mounts = [
        (FIXTURE.parent, "/app/fixture"),
        (consumer.autoload.parent.parent, "/app/consumer"),
    ]
    argv = ["php", "/app/fixture/fixture.php", "/app/consumer/vendor/autoload.php", operation]
    network = "none"
    runtime = []
    if data is not None:
        mounts.append((data, "/app/replay-data"))
    if operation == "replay":
        argv.append("/app/replay-data/history.json")
    else:
        network = "host"
        endpoint = env["DURABLE_WORKFLOW_RUNTIME_URL"]
        address = urlsplit(endpoint)
        if address.scheme != "http" or not re.fullmatch(r"127\.0\.0\.1:\d+", address.netloc, re.ASCII):
            raise RuntimeError("fixture endpoint must be disposable loopback Native")
        runtime = ["--env", f"DURABLE_WORKFLOW_RUNTIME_URL={endpoint}"]
        mounts.append((Path(env["DW_REPLAY_TOKEN_FILE"]), "/app/fixture-token"))
        argv.append("/app/fixture-token")
        argv.extend(arguments)
        if operation == "worker" and data is not None:
            argv.append("/app/replay-data/control.json")
    return [
        "docker", "run", "--rm", "--init", "--pull", "never", "--name", name, "--network", network,
        "--user", f"{os.getuid()}:{os.getgid()}", "--cpus", "1", "--memory", "512m",
        "--pids-limit", "128", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--read-only", "--tmpfs", "/tmp:rw,size=64m", "--workdir", "/app",
        *runtime, *(arg for mount, target in mounts for arg in ("--mount", f"type=bind,src={mount},dst={target},readonly")),
        consumer.image, *argv,
    ]


def invoke(consumer, env, *args, data=None):
    name = f"sdk-rust-php-replay-cli-{uuid4().hex[:12]}"
    try:
        response = subprocess.run(
            command(consumer, name, env, args[0], args[1:], data=data),
            text=True, capture_output=True, timeout=25,
        )
    except subprocess.TimeoutExpired:
        docker("stop", "-t", "3", name, check=False)
        raise RuntimeError(f"fixture {args[0]} timed out") from None
    if response.returncode:
        message = response.stderr.strip()
        if token := env.get("DW_REPLAY_TOKEN_FILE"):
            message = message.replace(Path(token).read_text(), "[redacted]")
        raise RuntimeError(f"fixture {args[0]} returned {response.returncode}: {message}")
    return json.loads(response.stdout)


def replay(consumer, history):
    with tempfile.TemporaryDirectory(prefix="sdk-rust-replay-history-") as temporary:
        data = Path(temporary)
        shutil.copyfile(history, data / "history.json")
        return invoke(consumer, {}, "replay", data=data)


def read_worker_line(stream):
    with selectors.DefaultSelector() as ready:
        ready.register(stream, selectors.EVENT_READ)
        if not ready.select(timeout=20):
            raise RuntimeError("fixture worker did not return its expected observation")
        return stream.readline()


@contextmanager
def worker(consumer, env, data=None):
    worker_id = "php-replay-" + uuid4().hex[:12]
    name = "sdk-rust-" + worker_id
    with subprocess.Popen(
        command(consumer, name, env, "worker", (worker_id,), data=data),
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


def finish(binary, env, run, resume=True):
    if resume:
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
            "options": options(payload, ("timeout_seconds",)),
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


def authored(record):
    """What the workflow decided, in its order, without what depends on the Server: the decisions' place in history,
    a wait's own fields and the default retry policy."""
    def decided(command):
        chosen = command["authored"].get("options", {})
        if command["command_type"] == "open_condition_wait":
            chosen = options(chosen, ("timeout_seconds",))
        # Server 3.77.0 writes down its default retry policy where 3.76.0 wrote nothing. The workflow decided nothing else.
        elif command["command_type"] == "schedule_activity" and chosen.get("retry_policy") == DEFAULT_RETRY_POLICY:
            chosen = {name: value for name, value in chosen.items() if name != "retry_policy"}
        return {**command, "authored": {**command["authored"], "options": chosen}}

    return {
        "commands": [decided(command) for decision in record["decisions"] for command in decision["commands"]],
        "terminal": record["terminal"],
    }


def assert_replay(binary, history, expected):
    report = replay(binary, history)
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
    actual = reorder_mismatch(history, replay(binary, path).get("failure"))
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


def run_reorder(consumer, server, directory, producing_worker, run, prefix, retained):
    env = server.env
    control, expected, replacement = reorder_control(prefix)
    if {**expected, "history_sequence": 0} != {**retained["controls"][REORDER]["expected"], "history_sequence": 0}:
        raise RuntimeError("the reordered delivery disagrees with the retained diagnostic")
    control_directory = directory / "controls"
    control_directory.mkdir()
    path = control_directory / f"{REORDER}.json"
    write_json(path, control)
    offline = reorder_mismatch(control, replay(consumer, path).get("failure"))
    with tempfile.TemporaryDirectory(prefix="sdk-rust-reorder-value-") as temporary:
        data = Path(temporary)
        write_json(data / "control.json", replacement)
        with worker(consumer, env, data) as (replacement_worker, stream):
            if producing_worker == replacement_worker:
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
        "run_id": run["run_id"], "producer_worker": producing_worker,
        "replacement_worker": replacement_worker,
        "expected": expected, "offline": offline, "live": live,
    })
    print(f"{directory.name} {REORDER}: offline and restarted worker refused", flush=True)


def record_cases(producer, consumer, env, directory, families, retained):
    baseline = {}
    for family in families:
        run, _ = prepare(producer, env, family)
        export = finish(producer, env, run)
        history = directory / f"{family}.json"
        write_json(history, export)
        record = decision_record(export, producer, env)
        if authored(record) != authored(retained["cases"][family]):
            raise RuntimeError(f"{directory.name} {family} differs from the retained predecessor decisions")
        baseline[family] = record
        write_json(directory / f"{family}.decisions.json", record)
        assert_replay(consumer, history, record)
    return baseline


def verify_handoff(resumed, prefix, replacement, family):
    events = resumed["history_events"]
    previous = prefix["history_events"]
    if events[:len(previous)] != previous:
        raise RuntimeError(f"{family} changed the persisted checkpoint prefix")
    authored = [
        event for event in events[len(previous):]
        if event_kind(event) in ("ActivityScheduled", "WorkflowCompleted")
    ]
    if [event_kind(event) for event in authored] != ["ActivityScheduled", "WorkflowCompleted"] or any(
        event["payload"]["task"]["lease_owner"] != replacement for event in authored
    ):
        raise RuntimeError(f"{family} has no activity and completion from the replacement worker")


def capture_direction(producer, consumer, server, image, directory, families, retained):
    """The producer's worker leaves runs behind. The Server becomes `image`, and the consumer's worker ends them."""
    env = server.env
    directory.mkdir()
    with worker(producer, env) as (producing_worker, _):
        baseline = record_cases(producer, consumer, env, directory, families, retained)
        pending = [(family, *prepare(producer, env, family), True) for family in families]
        signalled = [(family, *prepare(producer, env, family), False) for family in families[:1]]
        reorder = prepare(producer, env, REORDER)
    # This signal arrives while no worker runs. The next worker finds it.
    for family, run, _, _ in signalled:
        invoke(producer, env, "signal", run["workflow_id"], run["run_id"], "resume")
    server.start(image)
    with worker(consumer, env) as (replacement, _):
        if producing_worker == replacement:
            raise RuntimeError("worker identity did not change at restart")
        for family, run, prefix, resume in pending + signalled:
            resumed = finish(consumer, env, run, resume)
            verify_handoff(resumed, prefix, replacement, family)
            record = decision_record(resumed, consumer, env)
            if authored(record) != authored(baseline[family]):
                write_json(directory / f"{family}.resumed-decisions.json", record)
                raise RuntimeError(f"{family} changed authored decisions under replacement")
            name = family if resume else f"{family}.signalled"
            write_json(directory / f"{name}.receipt.json", {
                "run_id": run["run_id"], "producer_worker": producing_worker,
                "replacement_worker": replacement,
                "checkpoint_history_sequence": record["checkpoint_history_sequence"],
            })
            print(f"{directory.name} {name}: offline and restarted worker passed", flush=True)
    run_reorder(consumer, server, directory, producing_worker, *reorder, retained)


def capture_pair(old, new, images, families, output, retained_path, retained):
    """`images` are the Server that the old release runs with and the one that the new release runs with.

    The second direction records the new release's own set. It goes back to the old release if both run with the
    same Server. Otherwise nobody can go back: the newer Server gives the old release's workers no tasks.
    """
    previous, current = images
    assert_retained_replay(new, retained_path, retained, families)
    output.mkdir(parents=True)
    with native(previous) as server:
        capture_direction(old, new, server, current, output / "first", families, retained)
        capture_direction(new, old if previous == current else new, server, current, output / "second", families, retained)
