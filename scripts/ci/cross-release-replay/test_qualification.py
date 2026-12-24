from argparse import Namespace
from copy import deepcopy
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import package
import qualify
import run


class QualificationTest(unittest.TestCase):
    def test_registry_predecessor_uses_numeric_stable_order(self):
        document = {
            "minified": "composer/2.0",
            "packages": {package.PACKAGE: [
                {"version": "3.10.0", "source": {"reference": "a"}},
                {"version": "3.9.9"},
                {"version": "3.9.8", "abandoned": True},
                {"version": "3.9.7", "abandoned": "__unset"},
                {"version": "3.9.6-RC1"},
            ]},
        }
        releases = package.stable_releases(document)
        self.assertNotIn("3.9.8", releases)
        self.assertNotIn("3.9.6-RC1", releases)
        self.assertEqual("3.10.0", package.predecessor_of("3.11.0", releases))
        self.assertEqual("3.9.7", package.predecessor_of("3.9.9", releases))
        self.assertEqual({"reference": "a"}, releases["3.9.9"]["source"])

    def test_distribution_checksum_drift_refuses_the_archive(self):
        revision = "a" * 40
        old = b"retained zip"
        fingerprint = sha256(old).hexdigest()
        with patch.object(package, "urlopen", return_value=BytesIO(old)):
            self.assertEqual((old, fingerprint), package.read_distribution(revision, fingerprint))
        with patch.object(package, "urlopen", return_value=BytesIO(b"changed zip")):
            with self.assertRaisesRegex(RuntimeError, "checksum differs"):
                package.read_distribution(revision, fingerprint)

    def test_distribution_must_name_the_tag_commit(self):
        revision = "a" * 40
        row = {
            "source": {"reference": revision, "type": "git", "url": package.SOURCE},
            "dist": {"reference": revision, "type": "zip", "url": package.DIST + revision, "shasum": ""},
        }
        with patch.object(package.subprocess, "check_output", return_value=f"{revision}\trefs/tags/3.44.0"):
            self.assertEqual(revision, package.registry_revision("3.44.0", row))
        with patch.object(package.subprocess, "check_output", return_value=f"{'b' * 40}\trefs/tags/3.44.0"):
            with self.assertRaisesRegex(RuntimeError, "differs from the exact PHP SDK tag"):
                package.registry_revision("3.44.0", row)

    def test_archive_requires_matching_metadata_and_safe_member_paths(self):
        metadata = {"name": package.PACKAGE, "extra": {"durable-workflow": {"product-train": "3.44.0"}}}
        data = BytesIO()
        with ZipFile(data, "w") as archive:
            archive.writestr("sdk/composer.json", json.dumps(metadata))
        normal = data.getvalue()
        self.assertEqual(metadata, package.archive_metadata(normal, "3.44.0"))
        with self.assertRaisesRegex(RuntimeError, "does not identify"):
            package.archive_metadata(normal, "3.45.0")
        with ZipFile(data, "a") as archive:
            archive.writestr("sdk/../other", "fixture")
        unsafe = data.getvalue()
        with self.assertRaisesRegex(RuntimeError, "unsafe PHP SDK archive"):
            package.archive_metadata(unsafe, "3.44.0")

    def test_retained_set_is_bound_to_registry_commit_and_runtime(self):
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            revision = "a" * 40
            manifest = {
                "artifact": package.artifact("3.44.0", "b" * 64),
                "source_revision": revision,
                "runtime": {"kind": "native", "backend": "sqlite", "version": "3.35.0", "image_index": "sha256:" + "d" * 64},
            }
            qualify.write_json(directory / "manifest.json", manifest)
            self.assertEqual("b" * 64, qualify.retained_identity(directory, "3.44.0", revision))
            with self.assertRaisesRegex(RuntimeError, "differs from the registry tag"):
                qualify.retained_identity(directory, "3.44.0", "c" * 40)

    def test_only_the_retained_release_may_run_against_itself(self):
        revision = "a" * 40
        with TemporaryDirectory() as temporary:
            corpus = Path(temporary)
            directory = corpus / "sets/php" / qualify.PACKAGE_KEY / "3.70.0/sqlite"
            directory.mkdir(parents=True)
            qualify.write_json(directory / "manifest.json", {"source_revision": revision})
            for version, commit in (("3.71.0", revision), ("3.71.0", "b" * 40), ("3.70.0", "b" * 40)):
                args = Namespace(reference=True, version=version, candidate_revision=commit)
                with patch.object(package, "fetch_registry") as registry:
                    with self.assertRaisesRegex(RuntimeError, "only for the one retained release"):
                        qualify.resolve_packages(args, corpus)
                registry.assert_not_called()
            args = Namespace(reference=True, version="3.70.0", candidate_revision=revision)
            with patch.object(package, "fetch_registry", side_effect=ConnectionError("allowed")):
                with self.assertRaisesRegex(ConnectionError, "allowed"):
                    qualify.resolve_packages(args, corpus)

    def test_the_new_release_goes_back_to_the_old_one_only_on_the_same_server(self):
        for previous, consumer in (("server-2", "old"), ("server-1", "new")):
            with (
                TemporaryDirectory() as temporary,
                patch.object(run, "assert_retained_replay"), patch.object(run, "native"),
                patch.object(run, "capture_direction") as directions,
            ):
                run.capture_pair("old", "new", (previous, "server-2"), [], Path(temporary) / "out", None, {})
                self.assertEqual([("old", "new"), ("new", consumer)], [call.args[:2] for call in directions.call_args_list])
                self.assertEqual(["server-2", "server-2"], [call.args[3] for call in directions.call_args_list])

    def test_decisions_are_compared_without_their_place_in_history(self):
        def record(sequence, **wait):
            return {"checkpoint_history_sequence": sequence, "terminal": {"status": "completed", "result": 1}, "decisions": [
                {"index": 1, "history_sequence": sequence, "commands": [{"sequence": 1, "command_type": "open_condition_wait",
                    "authored": {"name": "a", "predicate": "p", "options": wait}}]}]}

        self.assertEqual(run.authored(record(4, condition_wait_occurrence_id="0")), run.authored(record(9)))
        self.assertNotEqual(run.authored(record(4, timeout_seconds=1)), run.authored(record(4)))

    def test_only_the_servers_default_retry_policy_is_no_decision(self):
        def record(**chosen):
            return {"terminal": None, "decisions": [{"commands": [{"sequence": 1, "command_type": "schedule_activity",
                "authored": {"activity_type": "a", "arguments": None, "options": {"queue": "q", **chosen}}}]}]}

        self.assertEqual(run.authored(record()), run.authored(record(retry_policy=run.DEFAULT_RETRY_POLICY)))
        self.assertNotEqual(run.authored(record()), run.authored(record(retry_policy={**run.DEFAULT_RETRY_POLICY, "max_attempts": 3})))

    def test_worker_and_offline_replay_use_neutral_container_paths(self):
        consumer = run.Consumer(Path("/home/build/package/vendor/autoload.php"), "sha256:" + "a" * 64)
        environment = {
            "DW_REPLAY_TOKEN_FILE": "/tmp/fixture-token",
            "DURABLE_WORKFLOW_RUNTIME_URL": "http://127.0.0.1:8080",
        }
        worker = run.command(consumer, "sdk-rust-replay-test", environment, "worker", ("local-worker",))
        worker_args = worker[worker.index(consumer.image) + 1:]
        self.assertEqual([
            "php", "/app/fixture/fixture.php", "/app/consumer/vendor/autoload.php",
            "worker", "/app/fixture-token", "local-worker",
        ], worker_args)
        replay = run.command(consumer, "sdk-rust-replay-test", {}, "replay", (), data=Path("/tmp/control"))
        self.assertEqual("none", replay[replay.index("--network") + 1])
        self.assertEqual("/app/replay-data/history.json", replay[-1])

    def test_candidate_cannot_change_the_first_activity_arguments(self):
        family = "single-activity"
        original = {
            "checkpoint_history_sequence": 6,
            "decisions": [{"commands": [{"command_type": "schedule_activity", "authored": {"arguments": "original"}}]}],
            "terminal": {"status": "completed", "result": "unchanged"},
        }
        candidate = deepcopy(original)
        candidate["decisions"][0]["commands"][0]["authored"]["arguments"] = "changed"
        baseline = {"cases": {family: original}}
        with TemporaryDirectory() as temporary:
            output = Path(temporary)
            with (
                patch.object(run, "prepare", return_value=({}, {})),
                patch.object(run, "finish", return_value={}),
                patch.object(run, "decision_record", return_value=candidate),
                patch.object(run, "assert_replay") as offline,
            ):
                with self.assertRaisesRegex(RuntimeError, "differs from the retained predecessor"):
                    run.record_cases("candidate", "predecessor", {}, output, [family], baseline)
                offline.assert_not_called()


if __name__ == "__main__":
    unittest.main()
