#!/usr/bin/env python3
"""Run the shared worker lifecycle cases (.github#536) against an installed PHP SDK.

One process observes every cell: it owns a loopback HTTP proxy between the
PHP workers and the published runtime, starts each PHP role in its own
container, and stamps every observation with its own monotonic clock.
"""

import argparse
from datetime import datetime
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
import fcntl

HERE = Path(__file__).resolve().parent
POLL = re.compile(r"^/api/worker/(workflow|activity|query|update-validation)-tasks/poll$")
ACTIVITY_TASK = re.compile(r"^/api/worker/activity-tasks/([^/]+)/([a-z-]+)$")
# Declared before any case runs and recorded with each receipt.
CANCELLATION_BUDGET_MS = {
    "observation_interval_ms": 1000,
    "observation_request_timeout_ms": 5000,
    "callback_cleanup_timeout_ms": 4000,
}
DELIVERY_CAPABILITY = "activity_delivery_release_v1"
# A worker that negotiates provisional delivery (server#1598) never starts an attempt for a
# held delivery, so the shared contract (.github#668) replaces the two v1 delivery cells.
V1_DELIVERY_CASES = ("shutdown_deregistration", "shutdown_expiry")
PROVISIONAL_CASES = ("shutdown_provisional_delivery", "shutdown_provisional_expiry")
HOP = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade", "proxy-connection",
       "host", "content-length", "accept-encoding"}


class Clock:
    def __init__(self):
        self.origin = time.monotonic_ns()

    def now(self):
        return (time.monotonic_ns() - self.origin) // 1_000_000

    def recorded(self, *events):
        """When the Server recorded these events. It runs on this machine, so it has the same wall clock."""
        offset = self.now() - time.time_ns() // 1_000_000
        return [offset + round(datetime.fromisoformat(event["timestamp"]).timestamp() * 1000) for event in events]


CLOCK = Clock()


class Failure(Exception):
    pass


def until(predicate, timeout, what, interval=0.02):
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise Failure(f"timed out waiting for {what}")
        time.sleep(interval)


class Rule:
    """Hold or refuse matching requests. phase=request holds before forwarding, response holds the reply."""

    def __init__(self, name, phase, match, action="hold"):
        self.name, self.phase, self.match, self.action = name, phase, match, action
        self.release = threading.Event()
        self.hits = []
        self.active = True


class Proxy:
    def __init__(self, upstream_port):
        self.upstream_port = upstream_port
        self.lock = threading.Lock()
        self.log = []
        self.rules = []
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                # The receipt records sanitized request timing separately.
                pass

            def handle_one(self):
                proxy.forward(self)

            do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = handle_one

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def add(self, rule):
        with self.lock:
            self.rules.append(rule)
        return rule

    def clear(self):
        with self.lock:
            for rule in self.rules:
                rule.active = False
                rule.release.set()
            self.rules = []

    def entries(self, predicate=lambda entry: True):
        with self.lock:
            return [entry for entry in self.log if predicate(entry)]

    def _rule(self, phase, entry):
        with self.lock:
            for rule in self.rules:
                if rule.active and rule.phase == phase and rule.match(entry):
                    rule.hits.append(entry)
                    return rule
        return None

    def forward(self, handler):
        length = int(handler.headers.get("Content-Length") or 0)
        raw = handler.rfile.read(length) if length else b""
        try:
            body = json.loads(raw) if raw else None
        except ValueError:
            body = None
        path = handler.path.split("?", 1)[0]
        actor = None
        if isinstance(body, dict):
            actor = body.get("worker_id") or body.get("lease_owner")
        if actor is None and "/worker/registrations/" in path:
            actor = path.split("/worker/registrations/", 1)[1].split("/", 1)[0]
        entry = {"t": CLOCK.now(), "method": handler.command, "path": path, "actor": actor, "body": body}
        with self.lock:
            self.log.append(entry)
        rule = self._rule("request", entry)
        if rule is not None and rule.action == "refuse":
            entry.update(status=503, t_reply=CLOCK.now(), refused=rule.name)
            return self._reply(handler, 503, {"Content-Type": "application/json"},
                               json.dumps({"message": "Lifecycle proxy made this request unavailable."}).encode())
        if rule is not None:
            entry["held"] = rule.name
            rule.release.wait()
            entry["t_released"] = CLOCK.now()
        headers = {k: v for k, v in handler.headers.items() if k.lower() not in HOP}
        connection = http.client.HTTPConnection("127.0.0.1", self.upstream_port, timeout=150)
        try:
            connection.request(handler.command, handler.path, body=raw if raw else None, headers=headers)
            response = connection.getresponse()
            payload = response.read()
            status, reply_headers = response.status, response.getheaders()
        except OSError as error:
            entry.update(status=502, t_reply=CLOCK.now(), upstream_error=type(error).__name__)
            return self._reply(handler, 502, {"Content-Type": "application/json"}, b'{"message":"upstream failed"}')
        finally:
            connection.close()
        entry["status"] = status
        entry["t_upstream"] = CLOCK.now()
        try:
            entry["response"] = json.loads(payload) if payload else None
        except ValueError:
            entry["response"] = None
        rule = self._rule("response", entry)
        if rule is not None:
            entry["held"] = rule.name
            rule.release.wait()
            entry["t_released"] = CLOCK.now()
        entry["t_reply"] = CLOCK.now()
        self._reply(handler, status, {k: v for k, v in reply_headers if k.lower() not in HOP}, payload)

    @staticmethod
    def _reply(handler, status, headers, payload):
        try:
            handler.send_response(status)
            for key, value in headers.items():
                handler.send_header(key, value)
            handler.send_header("Content-Length", str(len(payload)))
            handler.end_headers()
            handler.wfile.write(payload)
            handler.wfile.flush()
        except OSError:
            handler.close_connection = True


class Container:
    """One PHP role in its own container. Lines are stamped by the observer on arrival."""

    def __init__(self, harness, label, args, stdin=False):
        self.harness = harness
        self.name = f"{harness.prefix}-{label}-{secrets.token_hex(3)}"
        self.lines = []
        self.cond = threading.Condition()
        self.exit_status = None
        self.t_exit = None
        self.label = label
        harness.containers.append(self)
        command = ["docker", "run", "--rm", "--init", "--name", self.name, "--pull", "never",
                   "--network", "host", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                   "--user", f"{os.getuid()}:{os.getgid()}", "--cpus", "1", "--memory", "512m",
                   "--pids-limit", "128", "--tmpfs", "/tmp:size=16m",
                   "--mount", f"type=bind,src={harness.consumer},dst=/app/consumer,readonly",
                   "--mount", f"type=bind,src={HERE},dst=/app/fixture,readonly",
                   "--mount", f"type=bind,src={harness.control},dst=/app/control",
                   "--env", "LIFECYCLE_ENDPOINT", "--env", "LIFECYCLE_TOKEN", "--env", "LIFECYCLE_CONTROL=/app/control"]
        if stdin:
            command.append("--interactive")
        command += ["--entrypoint", "php", harness.image, "/app/fixture/lifecycle-worker.php",
                    "/app/consumer/vendor/autoload.php", *args]
        environment = dict(os.environ, LIFECYCLE_ENDPOINT=args and harness.endpoint_for(args[0]),
                           LIFECYCLE_TOKEN=harness.token)
        self.stderr = open(harness.output / f"{label}.stderr.log", "ab")
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE if stdin else subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=self.stderr, env=environment)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for raw in self.process.stdout:
            stamp = CLOCK.now()
            try:
                line = json.loads(raw)
            except ValueError:
                line = {"event": "unparsed", "text": raw.decode(errors="replace")[:500]}
            line["t"] = stamp
            with self.cond:
                self.lines.append(line)
                self.cond.notify_all()
        status = self.process.wait()
        with self.cond:
            self.exit_status = status
            self.t_exit = CLOCK.now()
            self.cond.notify_all()

    def events(self, name):
        with self.cond:
            return [line for line in self.lines if line.get("event") == name]

    def wait(self, name, timeout=60, count=1):
        deadline = time.monotonic() + timeout
        with self.cond:
            while True:
                found = [line for line in self.lines if line.get("event") == name]
                if len(found) >= count:
                    return found[count - 1]
                if self.exit_status is not None:
                    raise Failure(f"{self.name} exited {self.exit_status} before {name}")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Failure(f"{self.name} did not report {name}")
                self.cond.wait(remaining)

    def wait_exit(self, timeout=60):
        deadline = time.monotonic() + timeout
        with self.cond:
            while self.exit_status is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Failure(f"{self.name} did not exit")
                self.cond.wait(remaining)
        return self.exit_status

    def signal(self, signum):
        # --sig-proxy forwards SIGTERM to the container's init, which forwards it to PHP.
        self.process.send_signal(signum)
        return CLOCK.now()

    def kill(self):
        subprocess.run(["docker", "kill", "--signal", "KILL", self.name], check=False,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return CLOCK.now()

    def request(self, payload, timeout=60):
        before = len(self.lines)
        self.process.stdin.write((json.dumps(payload) + "\n").encode())
        self.process.stdin.flush()
        deadline = time.monotonic() + timeout
        with self.cond:
            while len(self.lines) <= before:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or self.exit_status is not None:
                    raise Failure(f"control request {payload['op']} did not answer")
                self.cond.wait(remaining)
            answer = self.lines[before]
        if not answer.get("ok"):
            raise Failure(f"control request {payload['op']} failed: {answer}")
        answer["result_t"] = answer["t"]
        return answer


class Harness:
    def __init__(self, options):
        self.image = options.image
        self.consumer = Path(options.consumer).resolve()
        self.output = Path(options.output).resolve()
        self.output.mkdir(parents=True, exist_ok=True)
        self.prefix = options.container_prefix
        self.token = options.token
        self.runtime_port = options.runtime_port
        self.containers = []
        self.control = self.output / "control"
        self.proxy = Proxy(self.runtime_port)
        self.control_process = None

    def endpoint_for(self, role):
        # Workers reach the runtime only through the observing proxy; observations go direct.
        port = self.runtime_port if role == "control" else self.proxy.port
        return f"http://127.0.0.1:{port}"

    def reset_control(self):
        if self.control.exists():
            shutil.rmtree(self.control)
        self.control.mkdir(mode=0o700)

    def release(self, name):
        (self.control / name).write_text("released\n")
        return CLOCK.now()

    def ctl(self, **payload):
        return self.control_process.request(payload)["result"]

    def history(self, run):
        return self.ctl(op="history", workflow_id=run["workflow_id"], run_id=run["run_id"])

    def cleanup(self):
        self.proxy.clear()
        for container in self.containers:
            subprocess.run(["docker", "rm", "--force", container.name], check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if container.label == "control":
                continue  # Its answers carry run history, including encoded payloads.
            with container.cond:
                lines = list(container.lines)
            (self.output / f"{container.label}.lines.json").write_text(json.dumps(
                {"exit_status": container.exit_status, "t_exit": container.t_exit, "lines": lines}, default=str))




ACTIVITY_OUTCOMES = {"ActivityCompleted": "completed", "ActivityFailed": "failed", "ActivityCancelled": "cancelled"}


def is_poll(entry):
    return POLL.match(entry["path"]) is not None


def activity_call(entry, action):
    match = ACTIVITY_TASK.match(entry["path"])
    return match is not None and match.group(2) == action


def claimed(entry):
    response = entry.get("response")
    return isinstance(response, dict) and isinstance(response.get("task"), dict)


def provisional(entry):
    return claimed(entry) and entry["response"]["task"].get("admission_required") is True


class Cell:
    """One fresh run on fresh queues, with its own timeline origin."""

    def __init__(self, harness, name, mode="quick", cooperative=False):
        self.harness, self.name = harness, name
        self.origin = CLOCK.now()
        suffix = secrets.token_hex(4)
        label = name.replace("_", "-")
        self.queue = f"lifecycle-{label}-{suffix}"
        self.activity_queue = f"{self.queue}-activities"
        self.cooperative = "1" if cooperative else "0"
        harness.reset_control()
        self.driver = Container(harness, f"{label}-workflows",
                                ["workflows", self.queue, f"{self.queue}-workflows", self.cooperative])
        self.original = Container(harness, f"{label}-original",
                                  ["activity", self.activity_queue, f"{self.queue}-original", mode, self.cooperative])
        self.original_id = f"{self.queue}-original"
        self.original.label_id = self.original_id
        self.replacement = None
        for container in (self.driver, self.original):
            registered(container)
        self.run = None

    def ms(self, stamp):
        return stamp - self.origin

    def start(self):
        self.run = self.harness.ctl(op="start", workflow_id=self.queue, queue=self.queue,
                                    activity_queue=self.activity_queue, case=self.name)
        return self.run

    def start_replacement(self):
        self.replacement = Container(self.harness, f"{self.name.replace('_', '-')}-replacement",
                                     ["activity", self.activity_queue, f"{self.queue}-replacement", "quick",
                                      self.cooperative])
        self.replacement.label_id = f"{self.queue}-replacement"
        registered(self.replacement)
        return self.replacement

    def history(self):
        return self.harness.history(self.run)

    def await_history(self, predicate, timeout, what):
        found = {}

        def probe():
            events = self.history()
            stamp = CLOCK.now()
            hit = [event for event in events if predicate(event)]
            if hit:
                found.update(events=events, hit=hit[0], t=stamp)
                return True
            return False

        until(probe, timeout, what, interval=0.05)
        return found

    def await_closed(self, timeout=60):
        return until(lambda: self.harness.ctl(op="describe", **self.run)["status"] in
                     ("completed", "failed", "cancelled"), timeout, f"{self.name} run to close", interval=0.1)

    def stop(self, *containers):
        for container in containers:
            if container is not None and container.exit_status is None:
                container.signal(signal.SIGTERM)
        for container in containers:
            if container is not None:
                container.wait_exit(40)

    def callbacks(self, container, attempt_id):
        return sum(1 for line in container.events("callback_started") if line.get("attempt_id") == attempt_id)


def registered(container, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        if any(line.get("name") == "worker.registered" for line in container.events("diagnostic")):
            return
        if container.exit_status is not None or time.monotonic() >= deadline:
            raise Failure(f"{container.name} did not register")
        time.sleep(0.02)


def activity_records(events, run):
    """Attempts and terminal outcomes for the run's single activity, from the runtime history."""
    scheduled = [event for event in events if event["event_type"] == "ActivityScheduled"]
    if len(scheduled) != 1:
        raise Failure("expected exactly one scheduled activity")
    activity_id = scheduled[0]["payload"]["activity_execution_id"]
    mine = [event for event in events if event.get("payload", {}).get("activity_execution_id") == activity_id]
    attempts = {}
    for event in mine:
        if event["event_type"] == "ActivityStarted":
            payload = event["payload"]
            attempts[payload["attempt_number"]] = {"id": payload["activity_attempt_id"],
                                                  "owner": payload["task"]["lease_owner"],
                                                  "number": payload["attempt_number"]}
    outcomes = []
    for event in mine:
        kind = ACTIVITY_OUTCOMES.get(event["event_type"])
        if kind is None:
            continue
        payload = event["payload"]
        outcome = {"run_id": run["run_id"], "activity_id": activity_id,
                   "attempt_id": payload.get("activity_attempt_id") or payload.get("activity", {}).get("attempt_id"),
                   "kind": kind}
        if kind == "failed":
            outcome["exception_type"] = payload.get("exception_type")
            outcome["non_retryable"] = payload.get("non_retryable")
        outcomes.append(outcome)
    retries = [event for event in mine if event["event_type"] == "ActivityRetryScheduled"]
    return activity_id, attempts, outcomes, retries, scheduled[0]["payload"]["activity"]["retry_policy"]


def attempt(record, callbacks):
    return {"id": record["id"], "owner": record["owner"], "number": record["number"], "callbacks": callbacks}


def retry_record(event, activity_id):
    payload = event["payload"]
    # The runtime names its own lease recovery in retry_reason (lease_expired, worker_deregistered).
    # A Worker release is an ordinary failure report, so its reason is the reported failure type.
    return {"attempt_id": payload.get("retry_after_attempt_id") or payload.get("activity_attempt_id"),
            "activity_id": activity_id, "reason": payload.get("retry_reason") or payload.get("exception_type")}


def sigterm_drain(harness):
    cell = Cell(harness, "sigterm_drain", mode="hold")
    run = cell.start()
    started = cell.original.wait("callback_started")
    sigterm = cell.original.signal(signal.SIGTERM)
    drain = cell.original.wait("drain_started")["t"]
    # Keep the callback running while the worker drains, so a stray poll would be observed.
    time.sleep(1.5)
    harness.release("release-1")
    exit_status = cell.original.wait_exit(40)
    completions = harness.proxy.entries(lambda e: e["actor"] == cell.original_id and activity_call(e, "complete"))
    if len(completions) != 1 or completions[0].get("status") != 200:
        raise Failure("the drained attempt did not report its original result exactly once")
    cell.await_closed()
    cell.stop(cell.driver)
    activity_id, attempts, outcomes, _, _ = activity_records(cell.history(), run)
    polls = harness.proxy.entries(lambda e: e["actor"] == cell.original_id and is_poll(e) and e["t"] >= drain)
    return {"run_id": run["run_id"], "activity_id": activity_id,
            "original_attempt": attempt(attempts[1], cell.callbacks(cell.original, attempts[1]["id"])),
            "terminal_outcomes": outcomes, "exit_status": exit_status,
            "new_polls_after_drain_starts": len(polls),
            "timeline_ms": {"callback_started": cell.ms(started["t"]), "sigterm": cell.ms(sigterm),
                            "drain_started": cell.ms(drain), "outcome_recorded": cell.ms(completions[0]["t_upstream"]),
                            "exit": cell.ms(cell.original.t_exit)}}


def hold_claim(harness, cell):
    """Hold the original worker's activity poll reply after the runtime has assigned its attempt."""
    return harness.proxy.add(Rule("held-claim", "response", lambda e: e["actor"] == cell.original_id
                                  and e["path"] == "/api/worker/activity-tasks/poll" and claimed(e)))


def recovered(cell, run):
    """Start the replacement once the retry is recorded, then read the single durable outcome."""
    # Either the runtime records the retry, or (a failure) the original attempt settles instead.
    found = cell.await_history(lambda event: event["event_type"] == "ActivityRetryScheduled"
                               or event["event_type"] in ACTIVITY_OUTCOMES, 90, f"{cell.name} retry")
    replacement = None
    if found["hit"]["event_type"] == "ActivityRetryScheduled":
        replacement = cell.start_replacement()
    cell.await_closed()
    cell.stop(cell.original, replacement, cell.driver)
    activity_id, attempts, outcomes, retries, _ = activity_records(cell.history(), run)
    receipt = {"run_id": run["run_id"], "activity_id": activity_id,
               "original_attempt": attempt(attempts[1], cell.callbacks(cell.original, attempts[1]["id"])),
               "replacement_attempt": None, "terminal_outcomes": outcomes, "retry": None}
    if replacement is not None and len(retries) == 1 and 2 in attempts:
        receipt["replacement_attempt"] = attempt(attempts[2], cell.callbacks(replacement, attempts[2]["id"]))
        receipt["retry"] = retry_record(retries[0], activity_id)
    return receipt, found["t"]


def shutdown_deregistration(harness):
    cell = Cell(harness, "shutdown_deregistration")
    held = hold_claim(harness, cell)
    run = cell.start()
    claim = until(lambda: held.hits, 30, "held claim")[0]
    sigterm = cell.original.signal(signal.SIGTERM)
    # PHP runs its handler when the blocked poll returns, so the signal stays pending
    # until the held reply is released (well inside the client's poll budget).
    time.sleep(0.5)
    held.release.set()
    released = CLOCK.now()
    cell.original.wait("drain_started")
    deregistered = until(lambda: harness.proxy.entries(lambda e: e["actor"] == cell.original_id
                                                       and e["path"].endswith("/deregister") and e.get("status") == 200),
                         40, "fenced deregistration")[0]
    receipt, retry = recovered(cell, run)
    receipt["timeline_ms"] = {"claim": cell.ms(claim["t_upstream"]), "sigterm": cell.ms(sigterm),
                              "reply_released": cell.ms(released), "deregistered": cell.ms(deregistered["t_upstream"]),
                              "retry": cell.ms(retry)}
    receipt["exit_status"] = cell.original.exit_status
    return receipt


def shutdown_expiry(harness):
    cell = Cell(harness, "shutdown_expiry")
    held = hold_claim(harness, cell)
    run = cell.start()
    claim = until(lambda: held.hits, 30, "held claim")[0]
    cell.original.kill()
    cell.original.wait_exit(30)
    stopped = cell.original.t_exit
    held.release.set()
    task = claim["response"]["task"]
    fence = {"task_id": task["task_id"], "attempt_id": task.get("activity_attempt_id") or task.get("attempt_id"),
             "owner": task["lease_owner"]}
    expired = {}

    def lease_gone():
        status = harness.control_process.request(dict(op="status", **fence), timeout=30)
        if status["result"].get("can_continue") is not True:
            expired.update(t=status["t"], status=status["result"])
            return True
        return False

    until(lease_gone, 90, "original lease expiry", interval=0.1)
    receipt, retry = recovered(cell, run)
    receipt["timeline_ms"] = {"claim": cell.ms(claim["t_upstream"]), "process_stopped": cell.ms(stopped),
                              "lease_expired": cell.ms(expired["t"]), "retry": cell.ms(retry)}
    receipt["_expiry_observation"] = {key: expired["status"].get(key) for key in
                                      ("can_continue", "reason", "attempt_status", "task_status")}
    return receipt


def fenced_worker_release(harness):
    """Renewals are made unavailable, so the SDK gives up its claim and releases it as worker_lost."""
    cell = Cell(harness, "fenced_worker_release", mode="hold")
    proxy = harness.proxy
    proxy.add(Rule("renewal-unavailable", "request", lambda e: e["actor"] == cell.original_id
                   and activity_call(e, "renew-lease"), action="refuse"))
    run = cell.start()
    started = cell.original.wait("callback_started")
    task_id = started["task_id"]
    claim = proxy.entries(lambda e: e["actor"] == cell.original_id and claimed(e))[0]
    # Unavailable renewals are retried no later than a third of the remaining grant, and the
    # first failure inside the reserve (min(10 s, a fifth of the grant)) gives the claim up.
    # So maintenance has given up once two thirds of the reserve remain. Stop the callback
    # after that, with the original fence still valid: the SDK must release the stopped
    # execution before its grant (measured from the poll's start) ends.
    # A provisional delivery's lease starts at admission (server#1598).
    admit = None
    if provisional(claim):
        admit = until(lambda: [e for e in proxy.entries(lambda e: e["actor"] == cell.original_id
                                                        and activity_call(e, "admit")) if e.get("status") == 200],
                      30, "admission")[0]
    grant = lease_seconds(claim, admit)
    reserve = min(10.0, grant / 5)
    stop_at = (admit or claim)["t"] / 1000 + grant - min(reserve * 2 / 3, 3.0)
    until(lambda: CLOCK.now() / 1000 >= stop_at, grant + 5, "maintenance to give up", interval=0.02)
    released_at = CLOCK.now()
    # The original worker must not claim the retry itself: hold its later polls unforwarded.
    later_polls = proxy.add(Rule("original-later-polls", "request", lambda e: e["actor"] == cell.original_id
                                 and is_poll(e) and e["t"] >= released_at))
    harness.release("release-1")
    report = until(lambda: [e for e in proxy.entries(lambda e: e["actor"] == cell.original_id
                                                     and activity_call(e, "fail")) if "status" in e], 30,
                   "worker_lost release")[0]
    failure = (report.get("body") or {}).get("failure") or {}
    receipt, retry = recovered(cell, run)
    later_polls.release.set()
    if receipt["retry"] is not None:
        receipt["retry"]["recorded"] = report["status"] == 200 and (report.get("response") or {}).get("recorded", True) is True
    receipt["_release"] = {"status": report["status"], "failure_type": failure.get("type"), "task_id": task_id,
                           "lease_seconds": grant}
    return receipt


def lease_seconds(claim, admit=None):
    """The grant as the SDK charges it: from the poll's request, through the admission grant if any."""
    task = claim["response"]["task"]
    observed = parse_time(claim["response"].get("server_time") or task.get("leased_at"))
    if admit is None:
        return parse_time(task["lease_expires_at"]) - observed
    return parse_time(admit["response"]["lease_expires_at"]) - observed - (admit["t"] - claim["t"]) / 1000


def parse_time(text):
    from datetime import datetime
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def stale_report(harness):
    """Hold the original completion until its lease expires, then let the old report reach the runtime."""
    cell = Cell(harness, "stale_report")
    proxy = harness.proxy
    held = proxy.add(Rule("held-completion", "request", lambda e: e["actor"] == cell.original_id
                          and activity_call(e, "complete")))
    # While the old report is held the original worker stays frozen: no renewal, no new claim.
    proxy.add(Rule("renewal-unavailable", "request", lambda e: bool(held.hits) and e["actor"] == cell.original_id
                   and activity_call(e, "renew-lease"), action="refuse"))
    frozen = proxy.add(Rule("original-frozen", "request", lambda e: bool(held.hits) and e["actor"] == cell.original_id
                            and not activity_call(e, "complete") and not activity_call(e, "renew-lease")))
    run = cell.start()
    cell.original.wait("callback_started")
    until(lambda: held.hits, 30, "held original completion")
    retry = cell.await_history(lambda event: event["event_type"] == "ActivityRetryScheduled", 120,
                               "lease expiry retry")
    replacement = cell.start_replacement()
    cell.await_closed()
    held.release.set()
    report = until(lambda: [e for e in held.hits if "status" in e], 30, "stale report answer")[0]
    frozen.release.set()
    cell.stop(cell.original, replacement, cell.driver)
    activity_id, attempts, outcomes, retries, _ = activity_records(cell.history(), run)
    if len(retries) != 1 or 2 not in attempts:
        raise Failure("stale_report expected one retry and a second attempt")
    original = attempts[1]
    reported = (report.get("body") or {}).get("activity_attempt_id")
    return {"run_id": run["run_id"], "activity_id": activity_id,
            "original_attempt": attempt(original, cell.callbacks(cell.original, original["id"])),
            "replacement_attempt": attempt(attempts[2], cell.callbacks(replacement, attempts[2]["id"])),
            "terminal_outcomes": outcomes, "retry": retry_record(retries[0], activity_id),
            "stale_report": {"attempt_id": reported,
                             "recorded": report["status"] == 200 and (report.get("response") or {}).get("recorded") is True},
            "_stale_answer": {"status": report["status"], "reason": (report.get("response") or {}).get("reason")}}


def terminal_report(harness):
    cell = Cell(harness, "terminal_report", mode="fail")
    proxy = harness.proxy
    held = proxy.add(Rule("held-failure", "request", lambda e: e["actor"] == cell.original_id
                          and activity_call(e, "fail")))
    run = cell.start()
    selected = cell.original.wait("outcome_selected")
    until(lambda: held.hits, 30, "held failure report")
    sigterm = cell.original.signal(signal.SIGTERM)
    # The handler runs once the held report returns; release it while the fence is still current.
    time.sleep(0.5)
    held.release.set()
    released = CLOCK.now()
    cell.original.wait("drain_started")
    report = until(lambda: [e for e in held.hits if "status" in e], 30, "failure report answer")[0]
    if report["status"] != 200:
        raise Failure(f"terminal report was refused: {report['status']}")
    exit_status = cell.original.wait_exit(40)
    cell.await_closed()
    cell.stop(cell.driver)
    events = cell.history()
    activity_id, attempts, outcomes, retries, policy = activity_records(events, run)
    cancellations = [e for e in events if "Cancel" in e["event_type"]]
    return {"run_id": run["run_id"], "activity_id": activity_id,
            "original_attempt": attempt(attempts[1], cell.callbacks(cell.original, attempts[1]["id"])),
            "terminal_outcomes": outcomes,
            "retry_policy": {"max_attempts": policy["max_attempts"],
                             "non_retryable_error_types": policy["non_retryable_error_types"]},
            "scheduled_retries": len(retries), "durable_cancellations": len(cancellations),
            "exit_status": exit_status,
            "timeline_ms": {"outcome_selected": cell.ms(selected["t"]), "sigterm": cell.ms(sigterm),
                            "report_released": cell.ms(released), "outcome_recorded": cell.ms(report["t_upstream"])}}


def cancellation_latency(harness):
    cell = Cell(harness, "cancellation_latency", mode="cancel", cooperative=True)
    run = cell.start()
    started = cell.original.wait("callback_started")
    lock_path = harness.control / "callback.lock"
    stopped = {}

    def watch():
        with open(lock_path, "rb") as lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    stopped["t"] = CLOCK.now()
                    return
                except BlockingIOError:
                    time.sleep(0.002)

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    # Let the owner make at least one ordinary observation of its running claim first.
    time.sleep(1.5)
    harness.control_process.request(dict(op="cancel", **run))
    # The Server delivers it where the workflow said that it waits, or the workflow's worker asks for it.
    # Either way the history has the time. Reading it from there keeps this loop's own delay out of the result.
    delivery = cell.await_history(lambda e: e["event_type"] == "CooperativeCancellationDelivered",
                                  30, "canonical cancellation delivery")
    request = next(e for e in delivery["events"] if e["event_type"] == "CooperativeCancellationRequested")
    accepted, delivered = CLOCK.recorded(request, delivery["hit"])
    fence = {"task_id": started["task_id"], "attempt_id": started["attempt_id"], "owner": started["owner"]}
    observation = harness.ctl(op="status", **fence)
    watcher.join(30)
    if "t" not in stopped:
        raise Failure("the running callback did not stop")
    cell.await_closed()
    cell.stop(cell.original, cell.driver)
    activity_id, attempts, outcomes, _, _ = activity_records(cell.history(), run)
    return {"run_id": run["run_id"], "activity_id": activity_id,
            "original_attempt": attempt(attempts[1], cell.callbacks(cell.original, attempts[1]["id"])),
            "terminal_outcomes": outcomes,
            "observation": {"cancel_requested": observation.get("cancel_requested"),
                            "can_continue": observation.get("can_continue")},
            "budget_ms": dict(CANCELLATION_BUDGET_MS),
            "timeline_ms": {"callback_started": cell.ms(started["t"]), "request_accepted": cell.ms(accepted),
                            "canonical_delivery": cell.ms(delivered),
                            "callback_stopped": cell.ms(stopped["t"])}}


def held_provisional_claim(harness, cell):
    held = hold_claim(harness, cell)
    run = cell.start()
    claim = until(lambda: held.hits, 30, "held claim")[0]
    if not provisional(claim):
        raise Failure("the worker did not negotiate provisional delivery")
    task = claim["response"]["task"]
    original = {"id": task["activity_attempt_id"], "owner": task["lease_owner"], "number": task["attempt_number"]}
    return held, run, claim, original


def provisional_outcome(cell, run, original, replacement):
    """Close the run on the replacement and read the single admitted attempt from history."""
    cell.await_closed(120)
    completion = until(lambda: [e for e in cell.harness.proxy.entries(lambda e: e["actor"] == replacement.label_id
                                                                    and activity_call(e, "complete"))
                                if e.get("status") == 200], 30, "replacement completion")[0]
    cell.stop(replacement, cell.driver)
    events = cell.history()
    activity_id, attempts, outcomes, retries, policy = activity_records(events, run)
    starts = [event for event in events if event["event_type"] == "ActivityStarted"
              and event["payload"].get("activity_execution_id") == activity_id]
    if 1 not in attempts:
        raise Failure("the replacement did not start attempt one")
    receipt = {"run_id": run["run_id"], "activity_id": activity_id,
               "original_attempt": dict(original, callbacks=cell.callbacks(cell.original, original["id"])),
               "replacement_attempt": attempt(attempts[1], cell.callbacks(replacement, attempts[1]["id"])),
               "terminal_outcomes": outcomes, "max_attempts": policy["max_attempts"],
               "activity_starts": len(starts), "scheduled_retries": len(retries)}
    return receipt, completion["t_upstream"]


def shutdown_provisional_delivery(harness):
    """SIGTERM while the original's reservation reply is held: it releases instead of admitting."""
    cell = Cell(harness, "shutdown_provisional_delivery")
    held, run, claim, original = held_provisional_claim(harness, cell)
    sigterm = cell.original.signal(signal.SIGTERM)
    drain = cell.original.wait("drain_started", timeout=30)["t"]
    held.release.set()
    released = CLOCK.now()
    release = until(lambda: [e for e in harness.proxy.entries(lambda e: e["actor"] == cell.original_id
                                                              and activity_call(e, "release")) if "status" in e],
                    30, "provisional release")[0]
    if release["status"] != 200:
        raise Failure(f"the runtime refused the provisional release with status {release['status']}")
    exit_status = cell.original.wait_exit(40)
    if harness.proxy.entries(lambda e: e["actor"] == cell.original_id and activity_call(e, "admit")):
        raise Failure("the draining worker admitted its reservation")
    replacement_started = CLOCK.now()
    replacement = cell.start_replacement()
    receipt, recorded = provisional_outcome(cell, run, original, replacement)
    answer = release["response"]
    receipt.update(release={"attempt_id": answer["activity_attempt_id"], "owner": answer["lease_owner"],
                            "outcome": answer["outcome"]}, exit_status=exit_status)
    receipt["timeline_ms"] = {"claim": cell.ms(claim["t_upstream"]), "sigterm": cell.ms(sigterm),
                              "drain_started": cell.ms(drain), "reply_released": cell.ms(released),
                              "release_acknowledged": cell.ms(release["t_upstream"]),
                              "exit": cell.ms(cell.original.t_exit),
                              "replacement_started": cell.ms(replacement_started),
                              "outcome_recorded": cell.ms(recorded)}
    return receipt


def shutdown_provisional_expiry(harness):
    """Kill the holder of an unadmitted reservation; the reservation expires without a retry."""
    cell = Cell(harness, "shutdown_provisional_expiry")
    held, run, claim, original = held_provisional_claim(harness, cell)
    cell.original.kill()
    cell.original.wait_exit(30)
    stopped = cell.original.t_exit
    held.release.set()
    if harness.proxy.entries(lambda e: e["actor"] == cell.original_id
                             and (activity_call(e, "release") or activity_call(e, "admit"))):
        raise Failure("the killed worker settled its reservation")
    replacement_started = CLOCK.now()
    replacement = cell.start_replacement()
    receipt, recorded = provisional_outcome(cell, run, original, replacement)
    receipt["timeline_ms"] = {"claim": cell.ms(claim["t_upstream"]), "process_stopped": cell.ms(stopped),
                              "replacement_started": cell.ms(replacement_started),
                              "outcome_recorded": cell.ms(recorded)}
    receipt["_reservation"] = {"lease_seconds": lease_seconds(claim)}
    return receipt


CELLS = {"sigterm_drain": sigterm_drain, "shutdown_deregistration": shutdown_deregistration,
         "shutdown_expiry": shutdown_expiry, "fenced_worker_release": fenced_worker_release,
         "stale_report": stale_report, "terminal_report": terminal_report,
         "cancellation_latency": cancellation_latency,
         "shutdown_provisional_delivery": shutdown_provisional_delivery,
         "shutdown_provisional_expiry": shutdown_provisional_expiry}
V1_MATRIX = ("sigterm_drain", "shutdown_deregistration", "shutdown_expiry", "fenced_worker_release",
             "stale_report", "terminal_report", "cancellation_latency")
PROVISIONAL_MATRIX = ("sigterm_drain", "shutdown_provisional_delivery", "shutdown_provisional_expiry",
                      "fenced_worker_release", "stale_report", "terminal_report", "cancellation_latency")


def negotiates_delivery_admission(harness):
    """Whether an activity worker offered provisional delivery and the runtime acknowledged it."""
    harness.reset_control()
    worker_id = f"lifecycle-negotiation-{secrets.token_hex(4)}"
    probe = Container(harness, "negotiation", ["activity", f"{worker_id}-activities", worker_id, "quick", "0"])
    try:
        registered(probe)
        registration = [e for e in harness.proxy.entries(lambda e: e["actor"] == worker_id
                                                         and e["path"] == "/api/worker/register")
                        if 200 <= (e.get("status") or 0) < 300]
        if not registration:
            raise Failure("the negotiation probe's registration was not observed")
        registration = registration[-1]
    finally:
        if probe.exit_status is None:
            probe.signal(signal.SIGTERM)
        probe.wait_exit(40)
    offered = DELIVERY_CAPABILITY in ((registration.get("body") or {}).get("capabilities") or [])
    descriptor = ((registration.get("response") or {}).get("server_capabilities") or {}).get(DELIVERY_CAPABILITY)
    accepted = isinstance(descriptor, dict) and descriptor.get("supported") is True and descriptor.get("version") == 1
    return offered and accepted


def sdk_artifact(consumer):
    """Bind the exact dist in the isolated consumer to the installed package."""
    import zipfile
    archive = consumer / "sdk-dist.zip"
    if archive.is_symlink() or not archive.is_file():
        raise Failure("the consumer must contain its regular SDK dist archive")
    root = (consumer / "vendor" / "durable-workflow" / "sdk").resolve()
    if not root.is_relative_to(consumer):
        raise Failure("the installed SDK must be inside the consumer")
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    compared = 0
    with zipfile.ZipFile(archive) as package:
        for item in package.infolist():
            if item.is_dir():
                continue
            member = PurePosixPath(item.filename)
            if member.is_absolute() or len(member.parts) < 2 or ".." in member.parts or "\\" in item.filename:
                raise Failure("the SDK dist contains an invalid archive path")
            relative = Path(*member.parts[1:])
            installed = root / relative
            if installed.is_symlink() or not installed.resolve().is_relative_to(root) or not installed.is_file():
                raise Failure(f"installed package lacks archive file {relative}")
            if hashlib.sha256(package.read(item)).digest() != hashlib.sha256(installed.read_bytes()).digest():
                raise Failure(f"installed package differs from the archive at {relative}")
            compared += 1
    if compared == 0:
        raise Failure("the SDK archive is empty")
    return digest, compared


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="PHP CLI image (with pcntl) that runs every role")
    parser.add_argument("--consumer", required=True, help="Composer project with the installed SDK")
    parser.add_argument("--runtime-image", required=True, help="ghcr.io/durable-workflow/server@sha256:<digest>")
    parser.add_argument("--runtime-port", type=int, required=True)
    parser.add_argument("--token", default=os.environ.get("LIFECYCLE_TOKEN", ""))
    parser.add_argument("--output", required=True)
    parser.add_argument("--container-prefix", default="lifecycle")
    parser.add_argument("--case", action="append", choices=sorted(CELLS))
    options = parser.parse_args()
    runtime = re.fullmatch(r"(ghcr\.io/durable-workflow/server)@sha256:([0-9a-f]{64})", options.runtime_image)
    if runtime is None or not options.token:
        parser.error("select an immutable runtime digest and a disposable token")
    harness = Harness(options)
    digest, compared = sdk_artifact(harness.consumer)
    cases, details, failures = {}, {}, {}
    delivery_admission = None
    try:
        harness.reset_control()
        harness.control_process = Container(harness, "control", ["control"], stdin=True)
        identity = harness.ctl(op="identity")
        if not identity["installed_package"] or not identity["pcntl"] or identity["implementation"] != "rust":
            raise Failure(f"unexpected installed tuple: {identity}")
        print(json.dumps(identity), flush=True)
        delivery_admission = negotiates_delivery_admission(harness)
        print(json.dumps({"activity_delivery_admission": delivery_admission}), flush=True)
        selected = options.case or (PROVISIONAL_MATRIX if delivery_admission else V1_MATRIX)
        mismatched = set(selected).intersection(V1_DELIVERY_CASES if delivery_admission else PROVISIONAL_CASES)
        if mismatched:
            raise Failure(f"{', '.join(sorted(mismatched))} cannot run: the worker "
                          + ("negotiates" if delivery_admission else "does not negotiate")
                          + " provisional activity delivery")
        for name in selected:
            print(f"running {name}", flush=True)
            harness.proxy.clear()
            try:
                receipt = CELLS[name](harness)
            except Failure as error:
                failures[name] = str(error)
                print(f"{name} failed: {error}", flush=True)
                continue
            details[name] = {key: receipt.pop(key) for key in list(receipt) if key.startswith("_")}
            cases[name] = receipt
            print(json.dumps(receipt), flush=True)
    finally:
        (harness.output / "proxy-log.json").write_text(json.dumps(sanitized_log(harness.proxy.entries())) + "\n")
        if harness.control_process is not None:
            harness.control_process.process.stdin.close()
        harness.cleanup()
    candidate = os.environ.get("CANDIDATE_SOURCE")
    document = {
        "schema": "durable-workflow.worker-lifecycle-receipts/v1",
        "sdk": {"name": "durable-workflow/sdk", "version": identity["version"], "sha256": digest},
        "runtime": {"name": runtime.group(1), "version": identity["server_version"], "sha256": runtime.group(2)},
        "cases": cases,
        "provenance": {
            "harness": "scripts/ci/worker-lifecycle/run.py",
            "sdk_build": f"test build of commit {candidate}, not the published {identity['version']}" if candidate
                         else f"published {identity['version']} from Packagist",
            "source_revision": os.environ.get("GITHUB_SHA") or source_revision(),
            "sdk_reference": identity["reference"], "sdk_archive_files_verified": compared,
            "php": identity["php"], "worker_protocol": identity["worker_protocol"],
            "runtime_configuration": {"DB_CONNECTION": "sqlite", "DW_AUTH_DRIVER": "token",
                                      "DW_ACTIVITY_TASK_TIMEOUT": os.environ.get("LIFECYCLE_ACTIVITY_LEASE_SECONDS", "30")},
            "worker_poll_timeout_seconds": 2,
            "activity_delivery_admission": delivery_admission,
            "cancellation_budget_sources": BUDGET_SOURCES,
            "observations": details, "harness_failures": failures,
        },
    }
    (harness.output / "worker-lifecycle-receipt.json").write_text(json.dumps(document, indent=2) + "\n")
    if failures:
        sys.exit(f"cells did not produce receipts: {sorted(failures)}")


BUDGET_SOURCES = {
    "observation_interval_ms": "src/Worker.php: a cooperative remote activity checks its claim once per second "
                               "($nextObservation = hrtime(true) / 1e9 + 1)",
    "observation_request_timeout_ms": "src/Client.php: a bounded worker request without its own budget gets "
                                      "new RequestBudget($pollSeconds + 5), 5 s for the status observation",
    "callback_cleanup_timeout_ms": "src/Worker/CooperativeActivityExecutor.php reap(): two 2-second phases to "
                                   "join the stopped callback process, the second after SIGKILL",
}


def sanitized_log(entries):
    """Request timing and routing only: no bodies, credentials or payloads."""
    keep = ("t", "t_released", "t_upstream", "t_reply", "method", "path", "actor", "status", "held", "refused")
    return [{key: entry[key] for key in keep if key in entry} for entry in entries]


def source_revision():
    try:
        return subprocess.run(["git", "-C", str(HERE), "rev-parse", "HEAD"], check=True,
                              capture_output=True, text=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


if __name__ == "__main__":
    main()
