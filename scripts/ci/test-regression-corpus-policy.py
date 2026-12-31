#!/usr/bin/env python3
"""One test for each rule of validate-regression-corpus.py, in a small repository with a stand-in for the PHP runners."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

VALIDATOR = Path(__file__).with_name("validate-regression-corpus.py")
REPLAYS = "tests/fixtures/replay-regressions"
CODECS = "tests/fixtures/codec-regressions"
REPLAY_RUNNER = "scripts/ci/run-replay-regression-fixture.php"
CODEC_RUNNER = "scripts/ci/run-codec-regression-fixture.php"
POLICY = {
    "categories": {
        "replay": {
            "fixtures": [{"glob": f"{REPLAYS}/*.json", "format": "replay-regression-v1"}],
            "guards": [
                {"glob": "src/Worker/Replayer.php"},
                {"glob": "src/Worker.php", "content_patterns": [r"function\s+executeWorkflowTask\s*\("]},
            ],
        },
        "codec": {
            "fixtures": [{"glob": f"{CODECS}/*.json", "format": "codec-regression-v1"}],
            "guards": [{"glob": "src/Codec/*.php"}],
        },
    }
}
# A case passes when the source has the text that the case needs.
RUNNER = """import argparse, json, pathlib, sys
parser = argparse.ArgumentParser()
for name in ("vendor-root", "consumer-root", "source-root", "fixture", "format"):
    parser.add_argument(f"--{name}")
arguments = parser.parse_args()
case = json.loads(pathlib.Path(arguments.fixture).read_text())
source = "".join(file.read_text() for file in sorted(pathlib.Path(arguments.source_root, "src").rglob("*.php")))
sys.exit(0 if case["needs"] in source else 1)
"""
WORKER = """<?php
final class Worker
{
    private function executeWorkflowTask(): string
    {
        return 'task';
    }

    public function name(): string
    {
        return 'name';
    }
}
"""


class RegressionCorpusTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.git("init", "--quiet")
        self.write("regression-corpus-policy.json", json.dumps(POLICY))
        self.write(REPLAY_RUNNER, RUNNER)
        self.write(CODEC_RUNNER, RUNNER)
        self.write("src/Worker.php", WORKER)
        self.write("src/Worker/Replayer.php", "<?php // old replay\n")
        self.write("src/Codec/Avro.php", "<?php // old codec\n")
        self.write("CHANGELOG.md", "## [Unreleased]\n\n## [1.5.0] - 2026-12-30\n")
        self.replay("recorded")
        self.codec("recorded")
        self.commit()
        self.git("tag", "1.5.0")

    def git(self, *arguments: str) -> str:
        identity = ["-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
        environment = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
        return subprocess.run(
            ["git", *identity, *arguments], cwd=self.root, env=environment, check=True, capture_output=True, text=True
        ).stdout.strip()

    def commit(self) -> None:
        self.git("add", "--all")
        self.git("commit", "--quiet", "--allow-empty", "--message=base")
        self.base = self.git("rev-parse", "HEAD")

    def write(self, path: str, content: str) -> None:
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(content)

    def replay(self, name: str, needs: str = "", **fields: Any) -> None:
        self.write(f"{REPLAYS}/{name}.json", json.dumps({"id": name, "protocol_version": "1", "needs": needs, **fields}))

    def codec(self, name: str, needs: str = "", **fields: Any) -> None:
        case = {"id": f"codec-{name}", "protocol": {"version": "1"}, "needs": needs, **fields}
        self.write(f"{CODECS}/{name}.json", json.dumps(case))

    def restore(self) -> None:
        self.git("reset", "--quiet", "--hard", self.base)
        self.git("clean", "--quiet", "--force", "-d")

    def accepts(self, message: str = "") -> None:
        result = self.validate()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn(message, result.stdout)

    def refuses(self, message: str) -> None:
        result = self.validate()
        self.assertEqual(1, result.returncode, result.stdout)
        self.assertIn(message, result.stderr)

    def validate(self) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, VALIDATOR, "--base-ref", self.base, "--php", sys.executable],
            cwd=self.root, capture_output=True, text=True,
        )

    def test_changed_code_needs_a_new_case(self) -> None:
        for path, old, new in (
            ("src/Worker/Replayer.php", "old replay", "new replay"),
            ("src/Worker.php", "'task'", "'new replay'"),
            ("src/Codec/Avro.php", "old codec", "new codec"),
        ):
            with self.subTest(path):
                self.write(path, (self.root / path).read_text().replace(old, new))
                self.refuses("code changed, but no")
                # PHPUnit doesn't find a hidden file, so that isn't a new case.
                (self.codec if "Codec" in path else self.replay)(".hidden", new.strip("'"))
                self.refuses("code changed, but no")
                (self.codec if "Codec" in path else self.replay)("new", new.strip("'"))
                self.accepts("1 new and proven")
                self.restore()

        self.write("src/Worker.php", WORKER.replace("'name'", "'other'"))
        self.accepts("0 new and proven")
        self.write("src/Worker/Replayer.php", "<?php // new replay\n")
        self.git("commit", "--quiet", "--all", "--message=change")
        self.refuses("code changed, but no")

    def test_every_new_case_fails_before_the_change_and_passes_after_it(self) -> None:
        for path, add, text in (
            ("src/Worker/Replayer.php", self.replay, "new replay"),
            ("src/Codec/Avro.php", self.codec, "new codec"),
        ):
            with self.subTest(path):
                self.write(path, f"<?php // {text}\n")
                add("proof", text)
                add("unrelated")
                self.refuses("unrelated.json also passes without this change")
                add("unrelated", "something else")
                self.refuses("unrelated.json does not pass with this change")
                self.restore()

    def test_a_changed_runner_cannot_make_the_failure(self) -> None:
        self.write("src/Worker/Replayer.php", "<?php // new replay\n")
        self.replay("new")
        self.write(REPLAY_RUNNER, RUNNER.replace('case["needs"]', '"new replay"'))
        self.refuses("fails without this change only because this change also edits the runner")

        # The base's runner can't read this case, so the new runner decides.
        self.restore()
        self.write(REPLAY_RUNNER, RUNNER.replace("sys.exit(", 'case["workflow"] == "known" or sys.exit(1)\nsys.exit('))
        self.replay("recorded", workflow="known")
        self.commit()
        self.write("src/Worker/Replayer.php", "<?php // new replay\n")
        self.write(REPLAY_RUNNER, RUNNER)
        self.replay("new", "new replay", workflow="new")
        self.accepts("1 new and proven")

    def test_a_codec_runner_that_could_not_check_a_case_proves_nothing(self) -> None:
        self.write(CODEC_RUNNER, RUNNER.replace("else 1)", "else 2)"))
        self.commit()
        self.write("src/Codec/Avro.php", "<?php // new codec\n")
        self.codec("new", "new codec")
        self.refuses("the runner could not check")

    def test_a_recorded_case_stays_as_it_is(self) -> None:
        for directory, add in ((REPLAYS, self.replay), (CODECS, self.codec)):
            with self.subTest(directory):
                add("recorded", "changed")
                self.refuses("a recorded case may not be changed")
                self.restore()
                (self.root / directory / "recorded.json").rename(self.root / directory / "moved.json")
                self.refuses("a recorded case may not be removed or moved yet")
                self.restore()

    def test_a_replay_case_goes_when_no_worker_needs_it(self) -> None:
        recorded = self.root / REPLAYS / "recorded.json"
        self.write("CHANGELOG.md", "## [1.5.1] - 2026-12-31\n")
        self.commit()
        self.git("tag", "1.5.1")
        recorded.unlink()
        self.refuses("may not be removed or moved yet")
        self.git("tag", "1.4.0")
        self.accepts("1 cases")
        # Its removal doesn't stand in for a new case.
        self.write("src/Worker/Replayer.php", "<?php // new replay\n")
        self.refuses("code changed, but no")

        # A case that no release has may go, but only the last release's tag can tell.
        self.restore()
        self.git("tag", "--delete", "1.4.0")
        self.replay("later")
        self.commit()
        (self.root / REPLAYS / "later.json").unlink()
        self.accepts("2 cases")
        self.git("tag", "--delete", "1.5.1")
        self.refuses("the tag of the last release in CHANGELOG.md is missing")

        # A codec case stays, because the wire format doesn't age.
        self.restore()
        self.git("tag", "1.4.0")
        self.git("tag", "1.5.1")
        (self.root / CODECS / "recorded.json").unlink()
        self.refuses("may not be removed or moved yet")

    def test_a_case_cannot_switch_off_itself_or_a_later_one(self) -> None:
        # PHPUnit skips each case whose id another case names in "supersedes".
        self.replay("new", supersedes=["new"])
        self.refuses("needs a higher fixture_revision or another protocol version")
        self.replay("new", supersedes=["recorded"], fixture_revision=2)
        self.accepts("3 cases")
        self.replay("copy", id="recorded")
        self.refuses("has the id recorded of another case")

    def test_the_policy_keeps_its_cases_and_guards(self) -> None:
        for category in ("replay", "codec"):
            for kind in ("fixtures", "guards"):
                with self.subTest(f"{category}.{kind}"):
                    policy = json.loads(json.dumps(POLICY))
                    policy["categories"][category][kind][0]["glob"] = "elsewhere/*"
                    self.write("regression-corpus-policy.json", json.dumps(policy))
                    self.refuses(f"in {category}.{kind}")


if __name__ == "__main__":
    unittest.main()
