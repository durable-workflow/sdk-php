#!/usr/bin/env python3
"""Run the Native test fixture on the host for the isolated PHP test process."""

import json
import os
from pathlib import Path
import re
import socketserver
import subprocess
import sys


def native_scope_request(raw: bytes) -> bytes:
    if len(raw) > 4096:
        raise ValueError("Scope request is too large")
    request = json.loads(raw)
    if (
        not isinstance(request, dict)
        or request.keys() != {"run_id", "workflow_id", "scope_id"}
        or any(not isinstance(value, str) or not value for value in request.values())
        or not re.fullmatch(r"php-cooperative-scope-boundary-[a-f0-9]{8}", request["workflow_id"])
        or request["scope_id"] == "root"
    ):
        raise ValueError("Expected the synthetic connected scope request")
    command = [
        "timeout", "--kill-after=1", "12", "docker", "compose", "--env-file", "/dev/null",
        "exec", "-T", "--user", "1000:1000", "--env", "DURABLE_WORKFLOW_NATIVE_SCOPE_FIXTURE=1",
        "server", "timeout", "--kill-after=1", "5", "php", "/app/sdk-source-fixtures/native-scope-request.php",
    ]
    result = subprocess.run(command, input=raw, capture_output=True, timeout=14, check=False)
    if result.returncode:
        raise ValueError(f"Native scope fixture exited with status {result.returncode}")
    if len(result.stdout) > 65536:
        raise ValueError("Native scope receipt is too large")
    return result.stdout


class ScopeRequest(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        self.connection.settimeout(15)
        try:
            result = native_scope_request(self.rfile.readline(4097))
        except (OSError, ValueError, subprocess.TimeoutExpired) as error:
            result = json.dumps({"error": str(error)}).encode()
        self.wfile.write(result)


def main() -> None:
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"(?:php-cooperative|general)-[a-z0-9-]+", project):
        raise ValueError("The fixture requires an isolated source qualification project")
    if os.environ.get("DURABLE_WORKFLOW_CHILD_POLICY_QUALIFICATION") != "1":
        raise ValueError("The fixture requires the exact Native source overlay")
    source = Path(os.environ["GITHUB_WORKSPACE"]) / "sdk-php"
    overlay = "docker-compose.test.yml:docker-compose.composer-trust.yml:docker-compose.child-policy.yml"
    if Path.cwd() != source or os.environ.get("COMPOSE_FILE") != overlay:
        raise ValueError("The fixture requires the reviewed source Compose overlay")
    directory = Path(os.environ["CONNECTED_PHP_STATE"]) / "scope"
    socket = directory / "native.sock"
    if Path(sys.argv[1]) != socket or directory.resolve(strict=True) != directory:
        raise ValueError("The socket must use its private runtime state")
    os.umask(0o077)
    with socketserver.UnixStreamServer(str(socket), ScopeRequest) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
