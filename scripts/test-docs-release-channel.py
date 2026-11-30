#!/usr/bin/env python3
"""Exercise channel selection against real Git histories and an offline release API."""

from __future__ import annotations

import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import types
import unittest
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from unittest.mock import patch


GUARD = Path(__file__).with_name("check-docs-release-channel.py").resolve()
PREPARE = Path(__file__).with_name("prepare-docs-tooling.py").resolve()
BIND = Path(__file__).with_name("bind-docs-artifact.py").resolve()


class DocumentationChannelTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "source"
        self.root.mkdir()
        self.bin = Path(self.temporary.name) / "bin"
        self.bin.mkdir()
        self.output = Path(self.temporary.name) / "outputs"
        self.environment = {
            "PATH": str(self.bin) + os.pathsep + os.environ["PATH"],
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GITHUB_REPOSITORY": "fixture/sdk-php",
            "GITHUB_OUTPUT": str(self.output),
            "FAKE_RELEASE": json.dumps({"isDraft": False, "isPrerelease": False}),
        }
        gh = self.bin / "gh"
        gh.write_text(
            "#!/usr/bin/env python3\n"
            "import os,sys\n"
            "expected=['release','view','3.9.4','--repo','fixture/sdk-php','--json','isDraft,isPrerelease']\n"
            "if sys.argv[1:]!=expected:sys.exit(9)\n"
            "print(os.environ['FAKE_RELEASE'])\n"
            "sys.exit(int(os.environ.get('FAKE_RELEASE_STATUS','0')))\n"
        )
        gh.chmod(0o700)
        self.git("init", "--object-format=sha1", "-b", "main")
        self.git("config", "user.name", "Documentation test")
        self.git("config", "user.email", "docs@example.test")
        self.manifest = {"require": {"php": "^8.1"}, "extra": {"durable-workflow": {"product-train": "3.9.4"}}}
        self.write_manifest()
        for path in ["src/Client.php", "examples/worker.php", "resources/quickstart.json", "config/sdk.php", "package.json", "package-lock.json", "composer.lock", "docs/index.md"]:
            self.write(path, "published\n")
        self.published = self.commit()
        self.git("tag", "-a", "3.9.4", "-m", "Published SDK")
        self.git("update-ref", "refs/remotes/origin/main", self.published)

    def git(self, *arguments: str) -> str:
        result = subprocess.run(["git", *arguments], cwd=self.root, env=self.environment, text=True, capture_output=True, check=True)
        return result.stdout.strip()

    def write(self, name: str, content: str) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def write_manifest(self) -> None:
        self.write("composer.json", json.dumps(self.manifest))

    def commit(self) -> str:
        self.git("add", ".")
        self.git("commit", "-m", "Fixture source")
        return self.git("rev-parse", "HEAD")

    def changed(self, path: str) -> str:
        self.write(path, "changed\n")
        return self.commit()

    def channel(self, stable: bool | None, **environment: str) -> None:
        before = self.git("rev-parse", "HEAD")
        self.output.unlink(missing_ok=True)
        result = subprocess.run([sys.executable, str(GUARD)], cwd=self.root, env=self.environment | environment, text=True, capture_output=True)
        if stable is None:
            self.assertNotEqual(0, result.returncode, result.stdout)
            self.assertFalse(self.output.exists())
        else:
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(f"stable={'true' if stable else 'false'}\nsource_revision={before}\n", self.output.read_text())
        self.assertEqual(before, self.git("rev-parse", "HEAD"), "Channel selection must not change the audited source.")

    def testPublishedStableTagIsStable(self) -> None:
        self.channel(True)
        self.channel(True, STABLE_TAG="3.9.4")

    def test_tooling_is_exact_and_separate_from_an_old_selected_tag(self) -> None:
        self.write("scripts/check-docs-release-channel.py", GUARD.read_text())
        self.write("package.json", json.dumps({"scripts": {"test:docs-portal-links": "workflow-owned"}}))
        workflow = self.commit()
        self.git("checkout", "--detach", self.published)
        self.assertFalse((self.root / "scripts/check-docs-release-channel.py").exists())
        selected_manifest = (self.root / "package.json").read_bytes()
        tooling = Path(self.temporary.name) / "tooling"
        prepared = subprocess.run(
            [sys.executable, str(PREPARE), workflow, str(tooling)],
            cwd=self.root, env=self.environment, text=True, capture_output=True,
        )
        self.assertEqual(0, prepared.returncode, prepared.stderr)
        self.assertEqual(workflow, subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=tooling, env=self.environment, text=True,
        ).strip())
        self.assertIn("test:docs-portal-links", (tooling / "package.json").read_text())
        result = subprocess.run(
            [sys.executable, str(tooling / "scripts/check-docs-release-channel.py")],
            cwd=self.root, env=self.environment | {"STABLE_TAG": "3.9.4"}, text=True, capture_output=True,
        )
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(f"stable=true\nsource_revision={self.published}\n", self.output.read_text())
        self.assertEqual(selected_manifest, (self.root / "package.json").read_bytes())
        self.assertEqual("", self.git("diff", "HEAD"))
        self.git("worktree", "remove", str(tooling))

    def test_tooling_refuses_a_mutable_revision_or_existing_directory(self) -> None:
        for revision, destination in [("main", Path(self.temporary.name) / "new"), (self.published, self.root), (self.published, Path("--orphan"))]:
            with self.subTest(revision=revision):
                result = subprocess.run(
                    [sys.executable, str(PREPARE), revision, str(destination)],
                    cwd=self.root, env=self.environment, text=True, capture_output=True,
                )
                self.assertNotEqual(0, result.returncode)
                self.assertEqual(self.published, self.git("rev-parse", "HEAD"))

    def test_artifact_audit_uses_exact_selected_source(self) -> None:
        for source in [self.published, self.changed("docs/index.md")]:
            with self.subTest(source=source):
                self.git("checkout", "--detach", source)
                (self.root / "build/site").mkdir(parents=True, exist_ok=True)
                result = subprocess.run([sys.executable, str(BIND), source], cwd=self.root, env=self.environment, capture_output=True)
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertEqual({"schema": "durable-workflow.sdk-php.docs-deployment/v2", "source_revision": source,
                                  "sdk_source_revision": source, "presentation_source_revision": source},
                                 json.loads((self.root / "build/site/deployment-audit.json").read_text()))

    def test_artifact_refuses_wrong_identity_and_modified_selected_source(self) -> None:
        (self.root / "build/site").mkdir(parents=True)
        for expected, dirty in [("main", False), ("a" * 40, False), (self.published, True)]:
            with self.subTest(expected=expected, dirty=dirty):
                if dirty:
                    self.write("docs/index.md", "uncommitted documentation")
                result = subprocess.run([sys.executable, str(BIND), expected], cwd=self.root, env=self.environment, capture_output=True)
                self.assertNotEqual(0, result.returncode)
                self.assertFalse((self.root / "build/site/deployment-audit.json").exists())

    def testDocumentationOnlyMainChangesRemainStable(self) -> None:
        self.changed("docs/index.md")
        self.channel(True)

    def testStableLookingTrainDoesNotPublishChangedProductPaths(self) -> None:
        for path in ["src/Client.php", "examples/worker.php", "resources/quickstart.json", "config/sdk.php", "package.json", "package-lock.json", "composer.lock"]:
            with self.subTest(path=path):
                self.git("reset", "--hard", self.published)
                self.changed(path)
                self.channel(False)

    def testManifestChangesRemainPreview(self) -> None:
        self.manifest["require"]["php"] = "^8.2"
        self.write_manifest()
        self.commit()
        self.channel(False)

    def testWorkingProductChangesCannotPassAsTheTag(self) -> None:
        self.write("src/Client.php", "uncommitted API\n")
        self.channel(False)
        self.channel(None, STABLE_TAG="3.9.4")

    def testUntrackedProductFilesRemainPreview(self) -> None:
        self.write("src/FutureApi.php", "future API\n")
        self.channel(False)

    def testMissingPublishedTagRemainsPreview(self) -> None:
        self.git("tag", "-d", "3.9.4")
        self.channel(False)

    def testUnpublishedDraftPrereleaseAndMalformedReleasesRemainPreview(self) -> None:
        for release, status in [("{}", "1"), ('{"isDraft":true,"isPrerelease":false}', "0"), ('{"isDraft":false,"isPrerelease":true}', "0"), ("{}", "0"), ('{"isDraft":0,"isPrerelease":false}', "0"), ("not JSON", "0")]:
            with self.subTest(release=release, status=status):
                self.channel(False, FAKE_RELEASE=release, FAKE_RELEASE_STATUS=status)
                self.channel(None, STABLE_TAG="3.9.4", FAKE_RELEASE=release, FAKE_RELEASE_STATUS=status)

    def testPrereleaseTrainRemainsPreview(self) -> None:
        self.manifest["extra"]["durable-workflow"]["product-train"] = "3.10.0-rc.1"
        self.write_manifest()
        self.commit()
        self.channel(False)

    def testExplicitTagRejectsADifferentSelectedCommit(self) -> None:
        self.changed("docs/index.md")
        self.channel(None, STABLE_TAG="3.9.4")

    def testReviewedDocumentationOverrideWorksWithoutAGuardInTheOldTag(self) -> None:
        self.assertFalse((self.root / "scripts/check-docs-release-channel.py").exists())
        source = self.changed("docs/index.md")
        self.git("update-ref", "refs/remotes/origin/main", source)
        self.channel(True, STABLE_TAG="3.9.4", STABLE_SOURCE=source)

    def testExplicitSourceRequiresExactMainAncestryAndIdentity(self) -> None:
        source = self.changed("docs/index.md")
        self.channel(None, STABLE_TAG="3.9.4", STABLE_SOURCE=source)
        self.git("update-ref", "refs/remotes/origin/main", source)
        self.channel(None, STABLE_TAG="3.9.4", STABLE_SOURCE=self.published)

    def testExplicitSourceRejectsProductAndManifestChanges(self) -> None:
        for path in ["src/Client.php", "examples/worker.php", "resources/quickstart.json", "config/sdk.php"]:
            with self.subTest(path=path):
                self.git("reset", "--hard", self.published)
                source = self.changed(path)
                self.git("update-ref", "refs/remotes/origin/main", source)
                self.channel(None, STABLE_TAG="3.9.4", STABLE_SOURCE=source)
        self.git("reset", "--hard", self.published)
        self.manifest["require"]["php"] = "^8.2"
        self.write_manifest()
        source = self.commit()
        self.git("update-ref", "refs/remotes/origin/main", source)
        self.channel(None, STABLE_TAG="3.9.4", STABLE_SOURCE=source)

    def testExplicitSourceRetainsStrictManifestTypesAndOrder(self) -> None:
        # The prior PHP !== comparison rejects changed JSON value types/order.
        self.manifest["require"]["php"] = 81
        self.write_manifest()
        source = self.commit()
        self.git("update-ref", "refs/remotes/origin/main", source)
        self.channel(None, STABLE_TAG="3.9.4", STABLE_SOURCE=source)
        self.git("reset", "--hard", self.published)
        self.manifest = {"extra": self.manifest["extra"], "require": {"php": "^8.1"}}
        self.write_manifest()
        source = self.commit()
        self.git("update-ref", "refs/remotes/origin/main", source)
        self.channel(None, STABLE_TAG="3.9.4", STABLE_SOURCE=source)

    def testInvalidExplicitInputsFailClosed(self) -> None:
        for inputs in [{"STABLE_TAG": "3.9.4-rc.1"}, {"STABLE_TAG": "../main"}, {"STABLE_SOURCE": self.published}, {"STABLE_TAG": "3.9.4", "STABLE_SOURCE": "HEAD"}, {"STABLE_TAG": "3.9.4", "STABLE_SOURCE": self.published.upper()}, {"STABLE_TAG": "3.9.3"}]:
            with self.subTest(inputs=inputs):
                self.channel(None, **inputs)


class DocumentationSystemPythonSelectionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        workflow = Path(__file__).resolve().parents[1] / ".github/workflows/docs.yml"
        step = workflow.read_text().split("      - name: Select the trusted system Python\n", 1)[1]
        cls.script = textwrap.dedent(step.split("<<'PYTHON'\n", 1)[1].split("          PYTHON\n", 1)[0])

    def selection(self, *, version=(3, 12, 3), location="", foreign_alias=False):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "github-path"
            output.touch(mode=0o600)
            def canonical(path, strict=False):
                if foreign_alias and str(path) == "/usr/bin/python":
                    return Path("/opt/shared/python")
                return Path("/usr/bin/python3.12")
            with patch.dict(os.environ, {"GITHUB_PATH": str(output), "pythonLocation": location}, clear=True), \
                    patch.object(sys, "version_info", version), \
                    patch.object(sys, "executable", "/usr/bin/python3"), \
                    patch.object(Path, "resolve", autospec=True, side_effect=canonical):
                try:
                    exec(compile(self.script, "actual-docs-system-python-step", "exec"), {})
                except ValueError as error:
                    return output.read_text(), str(error)
            return output.read_text(), None

    def test_exact_system_alias_is_selected(self):
        output, error = self.selection()
        self.assertEqual("/usr/bin\n", output)
        self.assertIsNone(error)

    def test_toolcache_selection_refuses_before_path_change(self):
        output, error = self.selection(location="/opt/hostedtoolcache/Python/3.12.16/x64")
        self.assertEqual("", output)
        self.assertIn("without toolcache", error)

    def test_foreign_alias_refuses_before_path_change(self):
        output, error = self.selection(foreign_alias=True)
        self.assertEqual("", output)
        self.assertIn("exact reviewed origin", error)

    def test_other_version_refuses_before_path_change(self):
        output, error = self.selection(version=(3, 13, 0))
        self.assertEqual("", output)
        self.assertIn("Ubuntu 24 system Python", error)


class DocumentationTerminalCollectorTest(unittest.TestCase):
    """Caller orchestration only; shared setup/pip guards are not implemented here."""

    @classmethod
    def setUpClass(cls):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/docs.yml").read_text()
        step = workflow.split("      - name: Revalidate PHP after product commands and clean owned state\n", 1)[1]
        cls.environment = step.split("        run: |\n", 1)[0]
        cls.script = textwrap.dedent(step.split("<<'PY'\n", 1)[1].split("          PY\n", 1)[0])

    def collect(self, product_status="success", changed_identity=False, changed_launcher=False, oversized=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scratch = root / "runner"
            scratch.mkdir()
            launcher = scratch / "docs-tooling/scripts/ci/php-docs-runtime.sh"
            launcher.parent.mkdir(parents=True)
            launcher_bytes = b"#!/usr/bin/env bash\n"
            launcher.write_bytes(launcher_bytes)
            composer = scratch / "php-docs-composer-fixture"
            composer.mkdir(mode=0o700)
            info = composer.lstat()
            identity = [info.st_dev, info.st_ino, info.st_uid, info.st_mode & 0o7777]
            php_identity = b'{"version":"8.3.37"}\n'
            environment = {"RUNNER_TEMP": str(scratch), "COMPOSER_DIRECTORY": str(composer),
                "COMPOSER_DIRECTORY_IDENTITY": json.dumps(identity), "PRODUCT_STATUS": product_status,
                "GITHUB_WORKSPACE": str(root), "GITHUB_STEP_SUMMARY": str(root / "summary"),
                "PHP_IDENTITY": hashlib.sha256(php_identity).hexdigest(), "DOCS_PHP_IMAGE": "sha256:" + "a" * 64,
                "PIP_RECEIPT": str(root / "pip"), "PIP_CREATED": "true",
                "PIP_ROOT_IDENTITY": "fixture-root", "PIP_RECEIPT_IDENTITY": "fixture-receipt"}
            environment.update({key: "fixture" for key in ("GITHUB_REPOSITORY", "GITHUB_WORKFLOW_SHA", "GITHUB_SHA",
                "GITHUB_REF", "GITHUB_EVENT_NAME", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")})
            package = types.ModuleType("scripts")
            package.php_linux_bootstrap = types.ModuleType("bootstrap")
            package.php_linux_qualification = types.ModuleType("qualification")
            # Model the closed environment dropping unrecognized caller metadata.
            package.php_linux_bootstrap.clean_environment = lambda env, home: {
                key: value for key, value in env.items() if key != "PRODUCT_STATUS"}
            calls = []
            cleanup = []
            qualification = package.php_linux_qualification
            def pip_ownership(pip_state, runner_temp):
                calls.append((pip_state, runner_temp))
                return {"state": types.SimpleNamespace(root=scratch / "pip", identity="fixture-root")}
            @contextmanager
            def capture_private_pip(_owned, _runner_temp):
                yield {"detail": "x" * (65537 if oversized else 0)}
            qualification.pip_ownership = pip_ownership
            qualification.capture_private_pip = capture_private_pip
            qualification.private_pip = types.SimpleNamespace(cleanup_runtime=lambda *args: cleanup.append(args))
            source = self.script.split("control_source='", 1)[1].split("'", 1)[0]
            def command_output(arguments, **options):
                if arguments[0] == "/usr/bin/bash":
                    self.assertFalse(changed_launcher, "Changed launcher must be refused before execution.")
                    self.assertEqual(["/usr/bin/bash", str(launcher), "identity"], arguments)
                    self.assertEqual({
                        "PATH": "/usr/bin:/bin", "RUNNER_TEMP": str(scratch), "GITHUB_WORKSPACE": str(root),
                        "COMPOSER_HOME": str(composer / "home"), "DOCS_PHP_IMAGE": environment["DOCS_PHP_IMAGE"],
                    }, options["env"])
                    return php_identity + b" " if changed_identity else php_identity
                if arguments[-2] == "show":
                    self.assertEqual(["/usr/bin/git", "-C", str(root), "show",
                                      "fixture:scripts/ci/php-docs-runtime.sh"], arguments)
                    return launcher_bytes + b" " if changed_launcher else launcher_bytes
                return source if arguments[-2:] == ["rev-parse", "HEAD"] else ""
            output = io.StringIO()
            error = None
            with patch.dict(os.environ, environment, clear=True), patch.dict(sys.modules, {"scripts": package}), \
                    patch.object(sys, "path", list(sys.path)), patch.object(subprocess, "check_output", side_effect=command_output), \
                    patch.object(subprocess, "run"), redirect_stdout(output):
                try:
                    exec(compile(self.script, "actual-docs-terminal-step", "exec"), {})
                except ValueError as failure:
                    error = str(failure)
            records = [json.loads(line) for line in output.getvalue().splitlines()]
            self.assertFalse(composer.exists(), "Caller Composer cleanup must survive qualification/publication refusal.")
            self.assertEqual(1, len(calls))
            self.assertEqual("fixture-root", calls[0][0]["root_identity"])
            self.assertEqual([(scratch / "pip", scratch, "fixture-root")], cleanup)
            return records, error

    def test_product_status_is_retained_before_environment_clear(self):
        for status in ("success", "failure"):
            with self.subTest(status=status):
                records, error = self.collect(status)
                self.assertIsNone(error)
                self.assertEqual(status, records[0]["caller_product_status"])
                self.assertTrue(records[0]["php"]["revalidated"])
                self.assertEqual("pass", records[-1]["composer_state_cleanup"])

    def test_changed_php_identity_refuses_and_cleans_composer(self):
        records, error = self.collect("failure", changed_identity=True)
        self.assertIn("identity changed after product commands", error)
        self.assertEqual("refused", records[0]["outcome"])
        self.assertEqual("failure", records[0]["caller_product_status"])
        self.assertEqual("pass", records[-1]["composer_state_cleanup"])

    def test_changed_launcher_refuses_and_cleans_composer(self):
        records, error = self.collect(changed_launcher=True)
        self.assertIn("launcher differs from the exact workflow source", error)
        self.assertEqual("refused", records[0]["outcome"])
        self.assertEqual("pass", records[-1]["composer_state_cleanup"])

    def test_evidence_bound_refuses_without_losing_composer_cleanup(self):
        records, error = self.collect(oversized=True)
        self.assertIn("exceeds its fixed bound", error)
        self.assertEqual([{"composer_state_cleanup": "pass"}], records)

    def test_terminal_interpreter_loader_inputs_are_explicitly_blank(self):
        for key in ("LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT"):
            self.assertIn(f"          {key}: ''\n", self.environment)


if __name__ == "__main__":
    unittest.main()
