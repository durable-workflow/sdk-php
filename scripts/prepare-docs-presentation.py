#!/usr/bin/env python3
"""Stage accepted presentation files over published docs without changing SDK code."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys

REVISION = re.compile(r"[0-9a-f]{40}")
PRESENTATION_FILES = frozenset({
    "docs/portal/index.md", "docs/portal/_includes/layout.njk",
    ".phpdoc/template/layout.html.twig",
    ".phpdoc/template/components/identity-header.html.twig",
    ".phpdoc/template/components/identity-footer.html.twig",
})
OPTIONAL_PRESENTATION_FILES = frozenset({
    ".phpdoc/template/components/header.html.twig",
    ".phpdoc/template/analytics/analytics.js",
    "docs/examples/order.php",
})
PACKET_FILE = "presentation.json"
TEMPLATE_DIRECTORY = ".phpdoc/template"
PRESENTATION_TREES = ("docs/portal/assets/", ".phpdoc/template/assets/")


class PresentationError(ValueError):
    """The proposed presentation cannot be bound to accepted source."""


def git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(root), *args], timeout=30, stderr=subprocess.PIPE)


def copy_regular_tree(source: Path, target: Path) -> None:
    if source.is_symlink():
        raise PresentationError("Documentation input roots must be real directories.")
    for path in source.rglob("*"):
        if path.is_symlink() or not (path.is_dir() or path.is_file()):
            raise PresentationError("Documentation inputs must be regular files or directories.")
    shutil.copytree(source, target)


def presentation_blobs(root: Path, revision: str) -> list[tuple[str, bytes]]:
    entries = git(root, "ls-tree", "-rz", revision).split(b"\0")
    overlays = []
    total = 0
    for entry in filter(None, entries):
        metadata, name_bytes = entry.split(b"\t", 1)
        name = name_bytes.decode("utf-8")
        if name not in PRESENTATION_FILES | OPTIONAL_PRESENTATION_FILES and not name.startswith(PRESENTATION_TREES):
            continue
        mode, kind, blob = metadata.split(b" ")
        if mode != b"100644" or kind != b"blob" or ".." in PurePosixPath(name).parts:
            raise PresentationError("Presentation files must be regular non-executable blobs.")
        content = git(root, "cat-file", "blob", blob.decode("ascii"))
        total += len(content)
        if len(content) > 5_242_880 or total > 20_971_520:
            raise PresentationError("The presentation exceeds its source-only size bound.")
        overlays.append((name, content))
    if not PRESENTATION_FILES.issubset({name for name, _ in overlays}):
        raise PresentationError("The selected presentation is incomplete.")
    return overlays


def retire_managed_guide_sections(portal: Path) -> None:
    # Preserve SDK-specific examples and local link targets.
    replacements = {
        "index.md": (("Symfony, Cloud, and self-hosted Server", "Symfony, and self-hosted Server"),),
        "build/message-streams.md": (
            ("For managed Cloud, use the complete provisioned runtime URL and its separate\n"
             "client and worker credentials; Cloud operates the runtime storage and service.\n", ""),
            ("For self-hosted Server, your team also owns", "Your team owns"),
            ("durability, authentication, backups, and upgrades. In both cases the PHP",
             "durability, authentication, backups, and upgrades. The PHP"),
        ),
        "build/workers.md": (("Use Server or Cloud visibility", "Use Server visibility"),),
        "frameworks/laravel.md": (
            ("Cloud or Server", "Self-hosted Server"),
            ("Server or Cloud", "Server"),
            ("must use published SDK artifacts against both the current standalone Server and\n"
             "managed Cloud; source-only or standalone-script execution is not bridge\nevidence.",
             "uses published SDK artifacts against the current standalone Server in a Laravel application."),
        ),
        "frameworks/symfony.md": (
            ("with Cloud or Server", "with self-hosted Server"),
            (" or the complete provisioned Cloud namespace runtime URI", ""),
        ),
        "getting-started/client-setup.md": (
            ("local Server, Cloud namespaces", "self-hosted Server"),
            ("Pass a Server origin or the complete Cloud runtime base URI. Do not add a terminal `/api`.",
             "Pass the Server base URL. The SDK appends its own `/api` paths."),
            ("Production Cloud provisioning normally gives client and worker principals separate credentials.",
             "For production, issue separate credentials for client and worker processes."),
            ("Keep the Cloud path prefix exactly as provisioned, but remove a trailing slash.",
             "Keep any path prefix added by your reverse proxy."),
        ),
        "getting-started/first-workflow.md": (
            ("against Cloud or a self-hosted Server", "against a self-hosted Server"),
            ("Docker for the local Server route, or a provisioned Cloud namespace runtime.",
             "Docker for the local Server route."),
        ),
        "operate/authentication.md": (("Server or Cloud bearer token", "Server bearer token"),),
        "operate/deployment.md": (
            ("to Cloud or self-hosted Server", "to self-hosted Server"),
            ("Server/Cloud readiness", "Server readiness"),
        ),
        "operate/troubleshooting.md": (
            ("Remove a manually appended `/api`; retain a Cloud path prefix.",
             "Use the Server base URL, including any reverse-proxy prefix."),
            ("bearer tokens, Cloud secrets", "bearer tokens, infrastructure secrets"),
        ),
        "operate/upgrading.md": (("to Server or Cloud", "to Server"),),
    }
    retired_headings = {
        "getting-started/first-workflow.md": "### Durable Workflow Cloud",
        "operate/deployment.md": "## Cloud",
    }
    for name, changes in replacements.items():
        guide = portal / name
        if not guide.is_file():
            continue
        content = guide.read_text()
        for old, new in changes:
            content = content.replace(old, new)
        if name in retired_headings:
            before, retired_heading, retired_section = content.partition(f"\n{retired_headings[name]}\n")
            if retired_heading:
                _, next_heading, remainder = retired_section.partition("\n## ")
                content = before + next_heading + remainder
        guide.write_text(content)


def prepare(root: Path, revision: str, destination: Path, release_adapter: Path) -> dict:
    if not REVISION.fullmatch(revision):
        raise PresentationError("presentation_source must be an exact lowercase commit.")
    if git(root, "rev-parse", "--verify", revision + "^{commit}").decode().strip() != revision:
        raise PresentationError("The presentation commit differs.")
    if subprocess.run(["git", "-C", str(root), "merge-base", "--is-ancestor", revision, "origin/main"],
                      check=False, timeout=30, capture_output=True).returncode:
        raise PresentationError("The presentation must come from accepted main.")
    if git(root, "diff", "--name-only", "HEAD"):
        raise PresentationError("The selected SDK source must remain unchanged.")
    selected = git(root, "rev-parse", "HEAD").decode().strip()
    if destination.exists():
        raise PresentationError("The presentation staging directory must not exist.")
    overlays = presentation_blobs(root, revision)
    destination.mkdir(parents=True)
    copy_regular_tree(root / "docs/portal", destination / "portal")
    copy_regular_tree(root / TEMPLATE_DIRECTORY, destination / TEMPLATE_DIRECTORY)
    retire_managed_guide_sections(destination / "portal")
    for name, content in overlays:
        if name.startswith("docs/portal/"):
            path = destination / "portal" / name.removeprefix("docs/portal/")
        else:
            path = destination / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    for retired_asset in ("assets/status.js", "assets/identity/status.mjs"):
        (destination / "portal" / retired_asset).unlink(missing_ok=True)
    for layout in ("portal/_includes/layout.njk", ".phpdoc/template/layout.html.twig"):
        page = destination / layout
        page.write_text(page.read_text().replace('<script type="module" src="/assets/status.js"></script>', ''))
    # This workflow-owned adapter reads release facts from DOCS_SOURCE_DIRECTORY.
    shutil.copyfile(release_adapter, destination / "portal/_data/release.js")
    inventory = {path.relative_to(destination).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                 for path in sorted(destination.rglob("*")) if path.is_file()}
    packet = {"schema": "durable-workflow.sdk-php.docs-presentation/v1",
              "sdk_source_revision": selected, "presentation_source_revision": revision, "files": inventory}
    (destination / PACKET_FILE).write_text(json.dumps(packet, sort_keys=True) + "\n")
    return packet


def verify(destination: Path, selected: str, revision: str) -> None:
    packet = json.loads((destination / PACKET_FILE).read_text())
    actual = {path.relative_to(destination).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
              for path in sorted(destination.rglob("*")) if path.is_file() and path != destination / PACKET_FILE}
    if packet.get("sdk_source_revision") != selected or packet.get("presentation_source_revision") != revision \
            or packet.get("files") != actual or any(path.is_symlink() for path in destination.rglob("*")):
        raise PresentationError("The staged presentation changed before artifact binding.")


def main() -> int:
    try:
        if len(sys.argv) != 3:
            raise PresentationError("Expected an exact presentation commit and a fresh staging directory.")
        root = Path.cwd()
        destination = Path(sys.argv[2]).resolve()
        adapter = Path(__file__).resolve().parent.parent / "docs/portal/_data/release.js"
        packet = prepare(root, sys.argv[1], destination, adapter)
        values = {"DOCS_PORTAL_DIRECTORY": str(destination / "portal"),
                  "DOCS_TEMPLATE_DIRECTORY": str(destination / TEMPLATE_DIRECTORY),
                  "DOCS_PRESENTATION_DIRECTORY": str(destination),
                  "DOCS_PRESENTATION_REVISION": packet["presentation_source_revision"]}
        if any("\n" in value or "\r" in value for value in values.values()):
            raise PresentationError("Staging paths must be single-line values.")
        if os.environ.get("GITHUB_ENV"):
            with Path(os.environ["GITHUB_ENV"]).open("a") as stream:
                stream.write("".join(f"{key}={value}\n" for key, value in values.items()))
        print(json.dumps({key: packet[key] for key in ("sdk_source_revision", "presentation_source_revision")}))
        return 0
    except (OSError, ValueError, subprocess.SubprocessError):
        print("Documentation presentation refused; no SDK source override is allowed.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
