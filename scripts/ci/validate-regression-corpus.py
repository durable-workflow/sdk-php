#!/usr/bin/env python3
"""Check the recorded replay and codec cases that regression-corpus-policy.json names.

Every case runs in the PHPUnit suite. This script checks what that suite can't see:

- A recorded case is never changed, and it goes only when no worker needs it any more.
- A case replaces only an earlier one, because the suite skips a replaced case.
- A change to guarded code adds a case, and each added case fails on the code
  before the change and passes on the code after it.
- The policy keeps its cases and its guards.
"""

from __future__ import annotations

import argparse
import fnmatch
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

POLICY = "regression-corpus-policy.json"
RUNNERS = {
    "replay": "scripts/ci/run-replay-regression-fixture.php",
    "codec": "scripts/ci/run-codec-regression-fixture.php",
}
PHP_FUNCTION = re.compile(
    r"(?m)^[ \t]*(?:(?:abstract|final|private|protected|public|readonly|static)\s+)*"
    r"function\s+([A-Za-z_][A-Za-z0-9_]*)\s*\("
)


class CorpusError(RuntimeError):
    """The corpus misses a case, or a case doesn't prove what it should."""


def git(*arguments: str, **environment: str) -> str:
    result = subprocess.run(
        ["git", *arguments], capture_output=True, text=True, errors="replace", env={**os.environ, **environment}
    )
    if result.returncode != 0:
        raise CorpusError(f"git {' '.join(arguments)} failed: {result.stderr.strip()}")
    return result.stdout


def cases(root: Path, policy: dict[str, Any]) -> dict[str, tuple[str, str]]:
    """The category and the format of each case. Like PHP's glob(), this leaves out hidden files."""
    return {
        path: (category, selector["format"])
        for category, rules in policy["categories"].items()
        for selector in rules["fixtures"]
        for path in glob.glob(selector["glob"], root_dir=root)
    }


def check_replacements(root: Path, paths: list[str]) -> None:
    by_id: dict[str, dict[str, Any]] = {}
    for path in paths:
        case = json.loads((root / path).read_text(encoding="utf-8"))
        identity = case.get("id")
        if identity is not None and by_id.setdefault(identity, case) is not case:
            raise CorpusError(f"{path} has the id {identity} of another case")

    def protocol(case: dict[str, Any]) -> Any:
        return case.get("protocol_version") or case["protocol"]["version"]

    for identity, case in by_id.items():
        for replaced in case.get("supersedes", []):
            previous = by_id.get(replaced)
            if previous is not None and protocol(previous) == protocol(case) and (
                case.get("fixture_revision", 1) <= previous.get("fixture_revision", 1)
            ):
                raise CorpusError(
                    f"{identity} supersedes {replaced}, so it needs a higher fixture_revision or another protocol version"
                )


def removable(base_ref: str, changelog: str, paths: set[str]) -> set[str]:
    """The cases that a release before the previous one already had, or that no release has.

    A running workflow survives the step from one minor release to the next. A
    recorded case proves nothing after that, so it may go, whole. A case that is
    in no release protects nobody's history. Without the tags every case would
    look like that, so the tag of the last release in the changelog has to exist.
    """
    if not paths:
        return set()
    released = re.search(r"^## \[(\d+)\.(\d+)\.(\d+)\]", changelog, re.MULTILINE)
    tags = [
        tuple(map(int, tag.split(".")))
        for tag in git("tag", "--merged", base_ref).split()
        if re.fullmatch(r"\d+\.\d+\.\d+", tag)
    ]
    last = tuple(map(int, released.groups())) if released else None
    if last not in tags:
        raise CorpusError(
            f"cannot tell whether {', '.join(sorted(paths))} may go: "
            "the tag of the last release in CHANGELOG.md is missing. Fetch the full history with its tags"
        )

    def recorded(tag: tuple[int, ...]) -> set[str]:
        return set(git("ls-tree", "-r", "--name-only", "-z", ".".join(map(str, tag))).split("\0"))

    older = [tag for tag in tags if tag[:2] < last[:2]]
    return (paths - recorded(last)) | (paths & recorded(max(older)) if older else set())


def changed_functions(before: Path, after: Path) -> str:
    """The declarations of the PHP functions that differ between two versions of a file."""

    def functions(path: Path) -> dict[str, str]:
        content = path.read_text(encoding="utf-8") if path.is_file() else ""
        matches = list(PHP_FUNCTION.finditer(content))
        ends = [match.start() for match in matches[1:]] + [len(content)]
        found: dict[str, str] = {}
        for match, end in zip(matches, ends):
            body = content[match.start():end]
            declaration = match.group(0).strip()
            found[declaration] = found.get(declaration, "") + body[: body.rfind("}") + 1]
        return found

    old, new = functions(before), functions(after)
    return "\n".join(name for name in old.keys() | new.keys() if old.get(name) != new.get(name))


def guarded(root: Path, base: Path, changed: set[str], guards: list[dict[str, Any]]) -> bool:
    return any(
        "content_patterns" not in guard
        or any(re.search(pattern, changed_functions(base / path, root / path)) for pattern in guard["content_patterns"])
        for guard in guards
        for path in fnmatch.filter(changed, guard["glob"])
    )


def prove(root: Path, base: Path, path: str, category: str, form: str, php: str) -> None:
    """A new case fails on the base's source and passes on this one."""

    def passes(consumer: Path, source: Path) -> tuple[bool, str]:
        arguments = ["--vendor-root", root / "vendor", "--source-root", source, "--fixture", root / path]
        if category == "codec":
            arguments += ["--consumer-root", consumer, "--format", form]
        result = subprocess.run(
            [php, consumer / RUNNERS[category], *arguments], cwd=root, capture_output=True, text=True
        )
        detail = result.stderr.strip() or result.stdout.strip() or f"exit status {result.returncode}"
        # The codec runner ends with 2 when it couldn't check anything.
        if category == "codec" and result.returncode not in (0, 1):
            raise CorpusError(f"the runner could not check {path}: {detail}")
        return result.returncode == 0, detail

    before, _ = passes(root, base)
    after, detail = passes(root, root)
    if not after:
        raise CorpusError(f"{path} does not pass with this change: {detail}")
    if before:
        raise CorpusError(f"{path} also passes without this change, so it proves nothing")
    # The base's codec runner ignores a field that it doesn't know, so there this would refuse good cases.
    if category == "replay" and passes(base, base)[0] and passes(base, root)[0]:
        raise CorpusError(f"{path} fails without this change only because this change also edits the runner")


def validate(root: Path, base_ref: str | None, php: str) -> str:
    policy = json.loads((root / POLICY).read_text(encoding="utf-8"))
    current = cases(root, policy)
    check_replacements(root, sorted(current))
    if base_ref is None:
        return f"{len(current)} cases"

    with tempfile.TemporaryDirectory(prefix="sdk-php-corpus-") as temporary:
        base = Path(temporary) / "base"
        index = {"GIT_INDEX_FILE": f"{temporary}/index"}
        git("read-tree", base_ref, **index)
        git("checkout-index", "--all", f"--prefix={base}/", **index)

        for category, rules in json.loads((base / POLICY).read_text(encoding="utf-8"))["categories"].items():
            for kind in ("fixtures", "guards"):
                for rule in rules[kind]:
                    if rule not in policy["categories"].get(category, {}).get(kind, []):
                        raise CorpusError(f"{POLICY} no longer has {rule} in {category}.{kind}")

        recorded = cases(base, policy)
        gone = recorded.keys() - current.keys()
        replays = {path for path in gone if recorded[path][0] == "replay"}
        kept = gone - removable(base_ref, (base / "CHANGELOG.md").read_text(encoding="utf-8"), replays)
        if kept:
            raise CorpusError(f"a recorded case may not be removed or moved yet: {', '.join(sorted(kept))}")
        for path in recorded.keys() & current.keys():
            if (root / path).read_bytes() != (base / path).read_bytes():
                raise CorpusError(f"a recorded case may not be changed: {path}. Add one that supersedes it")

        changed = set(git("diff", "--name-only", "--no-renames", "-z", base_ref).split("\0"))
        proven = 0
        for category, rules in policy["categories"].items():
            if not guarded(root, base, changed, rules["guards"]):
                continue
            added = sorted(path for path in current.keys() - recorded.keys() if current[path][0] == category)
            if not added:
                raise CorpusError(f"the {category} code changed, but no {category} case was added")
            for path in added:
                prove(root, base, path, category, current[path][1], php)
                proven += 1
    return f"{len(current)} cases, {proven} new and proven"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-ref", help="the commit that the change is compared with")
    parser.add_argument("--php", default="php", help="the PHP program that runs the cases")
    arguments = parser.parse_args()
    try:
        print(validate(Path.cwd(), arguments.base_ref, arguments.php))
    except (CorpusError, OSError, ValueError) as error:
        print(f"regression corpus: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
