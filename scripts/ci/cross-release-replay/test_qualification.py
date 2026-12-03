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
        with patch.object(package, "urlopen", return_value=BytesIO(old)):
            self.assertEqual((old, sha256(old).hexdigest()), package.read_distribution(revision, sha256(old).hexdigest()))
        with patch.object(package, "urlopen", return_value=BytesIO(b"changed zip")):
            with self.assertRaisesRegex(RuntimeError, "checksum differs"):
                package.read_distribution(revision, sha256(old).hexdigest())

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
        self.assertEqual(metadata, package.archive_metadata(data.getvalue(), "3.44.0"))
        with self.assertRaisesRegex(RuntimeError, "does not identify"):
            package.archive_metadata(data.getvalue(), "3.45.0")
        with ZipFile(data, "a") as archive:
            archive.writestr("sdk/../other", "fixture")
        with self.assertRaisesRegex(RuntimeError, "unsafe PHP SDK archive"):
            package.archive_metadata(data.getvalue(), "3.44.0")

    def test_retained_set_is_bound_to_registry_commit_and_runtime(self):
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            revision = "a" * 40
            manifest = {
                "artifact": package.artifact("3.44.0", "b" * 64),
                "source_revision": revision,
                "runtime": {
                    "kind": "native", "backend": "sqlite", "version": qualify.NATIVE_VERSION,
                    "image_index": qualify.NATIVE_INDEX,
                },
            }
            qualify.write_json(directory / "manifest.json", manifest)
            self.assertEqual("b" * 64, qualify.retained_identity(directory, "3.44.0", revision))
            with self.assertRaisesRegex(RuntimeError, "differs from the registry tag"):
                qualify.retained_identity(directory, "3.44.0", "c" * 40)

    def test_worker_and_offline_replay_use_neutral_container_paths(self):
        consumer = run.Consumer(Path("/home/build/package/vendor/autoload.php"), "sha256:" + "a" * 64)
        environment = {
            "DW_REPLAY_TOKEN_FILE": "/tmp/fixture-token",
            "DURABLE_WORKFLOW_RUNTIME_URL": "http://127.0.0.1:8080",
        }
        worker = run.command(consumer, "sdk-rust-replay-test", environment, "worker", ("local-worker",))
        worker_args = worker[worker.index(consumer.image) + 1:]
        self.assertEqual(worker_args, [
            "php", "/app/fixture/fixture.php", "/app/consumer/vendor/autoload.php",
            "worker", "/app/fixture-token", "local-worker",
        ])
        replay = run.command(consumer, "sdk-rust-replay-test", {}, "replay", ("/tmp/history.json",))
        self.assertEqual(replay[replay.index("--network") + 1], "none")
        self.assertEqual(replay[-1], "/app/history.json")


if __name__ == "__main__":
    unittest.main()
