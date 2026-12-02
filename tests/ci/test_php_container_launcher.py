import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import shutil


ROOT = Path(__file__).resolve().parents[2]
LAUNCHER = ROOT / "scripts/ci/run-php-container.sh"


class PhpContainerLauncherTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="sdk-php-launcher-")
        self.addCleanup(self.temporary.cleanup)
        self.state = Path(self.temporary.name)
        self.binary = self.state / "bin"
        self.binary.mkdir()
        self.log = self.state / "docker-arguments.json"
        docker = self.binary / "docker"
        docker.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
                          "open(os.environ['SDK_PHP_CI_TEST_LOG'],'w').write(json.dumps(sys.argv[1:]))\n")
        docker.chmod(0o755)
        for name in ("php", "composer"):
            (self.binary / name).symlink_to(LAUNCHER)
        self.environment = os.environ.copy()
        self.environment.update({
            "PATH": str(self.binary) + os.pathsep + self.environment["PATH"],
            "SDK_PHP_CI_ROOT": str(ROOT), "SDK_PHP_CI_STATE": str(self.state),
            "SDK_PHP_CI_IMAGE": "sha256:" + "a" * 64,
            "SDK_PHP_CI_TEST_LOG": str(self.log),
        })

    def invoke(self, command, *arguments):
        return subprocess.run([str(self.binary / command), *arguments], cwd=ROOT,
                              env=self.environment, capture_output=True, text=True, timeout=10)

    def arguments(self):
        return json.loads(self.log.read_text())

    def test_config_id_and_caps_are_bound_without_passing_host_credentials(self):
        for name in ("GH_TOKEN", "GITHUB_TOKEN", "COMPOSER_AUTH"):
            self.environment[name] = "synthetic-unforwarded-canary"
        self.environment["SDK_PHP_CI_CONTAINER_PREFIX"] = "general-sdk-php-ci"
        self.environment["RELEASE_TAG"] = "3.35.0"
        self.environment["DURABLE_WORKFLOW_TEST_TRACING"] = "1"
        self.environment.update({"DURABLE_WORKFLOW_PROCESS_ROLE": "worker",
                                 "DURABLE_WORKFLOW_PROCESS_TOKEN": "synthetic-runtime-role",
                                 "DURABLE_WORKFLOW_ROLE_PROBE_LOG": str(self.state / "data/role.jsonl")})
        result = self.invoke("php", "-r", "echo 1;")
        self.assertEqual(result.returncode, 0, result.stderr)
        arguments = self.arguments()
        self.assertIn("sha256:" + "a" * 64, arguments)
        self.assertIn("--init", arguments)
        self.assertRegex(arguments[arguments.index("--name") + 1], r"^general-sdk-php-ci-php-\d+$")
        self.assertIn("DURABLE_WORKFLOW_TEST_TRACING", arguments)
        self.assertIn("RELEASE_TAG", arguments)
        for name in ("DURABLE_WORKFLOW_PROCESS_ROLE", "DURABLE_WORKFLOW_PROCESS_TOKEN", "DURABLE_WORKFLOW_ROLE_PROBE_LOG"):
            self.assertIn(name, arguments)
        for option, value in (("--cpus", "2"), ("--memory", "2g"),
                              ("--pids-limit", "512"), ("--cap-drop", "ALL"),
                              ("--security-opt", "no-new-privileges")):
            self.assertEqual(arguments[arguments.index(option) + 1], value)
        for name in ("GH_TOKEN", "GITHUB_TOKEN", "COMPOSER_AUTH"):
            self.assertNotIn(name, arguments)
        self.assertNotIn("synthetic-unforwarded-canary", str(arguments))

    def test_mutable_image_selector_refuses_before_docker(self):
        self.environment["SDK_PHP_CI_IMAGE"] = "php:8.4"
        result = self.invoke("php", "--version")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.log.exists())

    def test_existing_ci_ini_defaults_are_mounted_read_only(self):
        result = self.invoke("php", "-r", "echo ini_get('memory_limit');")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"type=bind,source={ROOT}/docker/php-ci/ci-defaults.ini,target=/usr/local/etc/php/conf.d/zz-sdk-php-ci.ini,readonly",
                      self.arguments())

    def test_selected_ca_mounts_are_read_only_and_composer_guard_uses_real_phar(self):
        bundle = self.state / "selected.pem"
        bundle.write_text("public certificate fixture\n")
        roots = self.state / "empty-roots"
        roots.mkdir()
        self.environment.update({"SSL_CERT_FILE": str(bundle), "COMPOSER_CAFILE": str(bundle),
                                 "SSL_CERT_DIR": str(roots), "COMPOSER_CAPATH": str(roots)})
        result = self.invoke("php", "/reviewed/verify.php", str(self.binary / "composer"))
        self.assertEqual(result.returncode, 0, result.stderr)
        arguments = self.arguments()
        for selected in (bundle, roots):
            mount = f"type=bind,source={selected},target={selected},readonly"
            self.assertEqual(arguments.count(mount), 1)
        self.assertEqual(arguments[-3:], ["php", "/reviewed/verify.php", "/usr/local/bin/composer"])

    def composer_responses(self, *responses):
        self.attempts = self.state / "attempts"
        self.delays = self.state / "delays"
        self.attempts.write_text("")
        self.delays.write_text("")
        self.environment.update({
            "SDK_PHP_CI_TEST_ATTEMPTS": str(self.attempts),
            "SDK_PHP_CI_TEST_DELAYS": str(self.delays),
            "SDK_PHP_CI_TEST_RESPONSES": json.dumps(responses),
        })
        docker = self.binary / "docker"
        docker.write_text("""#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

attempts = Path(os.environ["SDK_PHP_CI_TEST_ATTEMPTS"])
previous = attempts.read_text().splitlines()
with attempts.open("a") as stream:
    print(sys.argv[sys.argv.index("--name") + 1], file=stream)
code, stdout, stderr = json.loads(os.environ["SDK_PHP_CI_TEST_RESPONSES"])[len(previous)]
print(stdout)
if stderr:
    print(stderr, file=sys.stderr)
sys.exit(code)
""")
        sleep = self.binary / "sleep"
        sleep.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$1" >> "$SDK_PHP_CI_TEST_DELAYS"\n')
        sleep.chmod(0o755)

    def test_composer_retries_wrapped_http_and_curl_transport_errors(self):
        self.composer_responses(
            (18, "first stdout", "dist could not be downloaded (HTTP \n  /2 429 )"),
            (19, "second stdout", "curl error 56 while downloading https://example.test/dist"),
            (0, "third stdout", ""),
        )
        result = self.invoke("composer", "--working-dir", "/consumer", "require", "--no-interaction", "pkg/test")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), ["first stdout", "second stdout", "third stdout"])
        self.assertIn("HTTP \n  /2 429", result.stderr)
        self.assertIn("curl error 56", result.stderr)
        self.assertEqual(self.delays.read_text().splitlines(), ["20", "40"])
        attempts = self.attempts.read_text().splitlines()
        self.assertEqual(len(attempts), 3)
        self.assertEqual(len(set(attempts)), 3)

    def test_composer_stops_after_three_http_service_failures_with_final_status(self):
        self.composer_responses(*[
            (status, "", "dist could not be downloaded (HTTP/1.1 504 Gateway Timeout)")
            for status in (17, 19, 21)
        ])
        result = self.invoke("composer", "update", "--no-interaction")
        self.assertEqual(result.returncode, 21)
        self.assertEqual(self.delays.read_text().splitlines(), ["20", "40"])
        self.assertEqual(result.stderr.count("504 Gateway Timeout"), 3)

    def test_composer_does_not_retry_tls_or_other_failures(self):
        transient = "dist could not be downloaded (HTTP/2 429 )"
        for diagnostic in (
            "curl error 35 while downloading https://example.test/dist",
            "curl error 60 while downloading https://example.test/dist",
            transient + "\ncurl error 60 while downloading https://example.test/dist",
            "curl error 56 while downloading https://example.test/dist: OpenSSL SSL_read: TLS alert",
            "dist could not be downloaded (HTTP/2 404 )",
            "Your requirements could not be resolved to an installable set of packages.",
        ):
            with self.subTest(diagnostic=diagnostic):
                self.composer_responses((17, "", diagnostic))
                result = self.invoke("composer", "install", "--no-interaction")
                self.assertEqual(result.returncode, 17)
                self.assertIn(diagnostic, result.stderr)
                self.assertEqual(len(self.attempts.read_text().splitlines()), 1)
                self.assertEqual(self.delays.read_text(), "")

    def test_composer_leaves_project_creation_and_scripts_single_attempt(self):
        for command in ("create-project", "test"):
            with self.subTest(command=command):
                self.composer_responses((17, "", "dist could not be downloaded (HTTP/2 503 )"))
                result = self.invoke("composer", command, "--no-interaction")
                self.assertEqual(result.returncode, 17)
                self.assertEqual(len(self.attempts.read_text().splitlines()), 1)
                self.assertEqual(self.delays.read_text(), "")

    def test_cache_binds_only_the_stable_dist_archive_directory(self):
        runner_temp = self.state / "runner-temp"
        dist = runner_temp / "sdk-php-composer-dist"
        dist.mkdir(parents=True)
        self.environment.update({
            "RUNNER_TEMP": str(runner_temp), "SDK_PHP_CI_COMPOSER_DIST_DIR": str(dist),
        })
        result = self.invoke("composer", "install")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            f"type=bind,source={dist},target={self.state}/data/composer-home/cache/files",
            self.arguments(),
        )
        self.log.unlink()
        self.environment["SDK_PHP_CI_COMPOSER_DIST_DIR"] = str(runner_temp)
        result = self.invoke("composer", "install")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.log.exists())

    def test_host_selector_ignores_workspace_and_pythonpath_modules_before_apt(self):
        for location in ("workspace", "pythonpath"):
            with self.subTest(location=location):
                root = self.state / location
                scripts = root / "scripts/ci"
                scripts.mkdir(parents=True)
                for name in ("setup-php-container.sh", "php-container-images.json"):
                    shutil.copyfile(ROOT / "scripts/ci" / name, scripts / name)
                marker = root / "untrusted-import-ran"
                modules = root if location == "workspace" else root / "ambient"
                modules.mkdir(exist_ok=True)
                (modules / "json.py").write_text(f"open({str(marker)!r},'w').write('marker only')\n")
                environment = self.environment | {"PYTHONPATH": str(modules)}
                result = subprocess.run(["bash", str(scripts / "setup-php-container.sh"), "8.2"],
                                        cwd=root, env=environment, capture_output=True, timeout=10)
                self.assertNotEqual(result.returncode, 0, "The deliberately absent APT helper must stop before Docker.")
                self.assertFalse(marker.exists(), "Host setup must never import workspace/PYTHONPATH code.")
                self.assertFalse(self.log.exists())


if __name__ == "__main__":
    unittest.main()
