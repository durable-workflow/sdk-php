#!/usr/bin/env python3
"""Workflow APT paths and PHP CI image attempts keep APT retries off.

CVE-2026-109518 (durable-workflow/.github#295): vulnerable APT can follow a
redirect on a retried package download and install a swapped package as root.
Writing Acquire::Retries "0" before the first APT-capable step removes that
precondition. shivammathur/setup-php can run apt-get itself, so it counts.
Standard library only: jobs are the two-space keys under the top-level jobs map.
"""

import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / '.github/workflows'
NO_RETRIES = "echo 'Acquire::Retries \"0\";' | sudo tee /etc/apt/apt.conf.d/99-no-retries"
APT = re.compile(r'shivammathur/setup-php@|\bapt(?:-get)?\b[^\n]{0,80}\b(?:update|install|upgrade|dist-upgrade)\b|--with-deps|install-deps')


def jobs(source):
    body = re.split(r'(?m)^jobs:\s*$', source, maxsplit=1)[1]
    body = re.split(r'(?m)^\S', body, maxsplit=1)[0]
    parts = re.split(r'(?m)^  ([A-Za-z0-9_-]+):\s*$', body)
    return dict(zip(parts[1::2], parts[2::2]))


def unprotected(source):
    for name, job in jobs(source).items():
        job = re.sub(r'(?m)^\s*#.*$', '', job)
        first = APT.search(job)
        if first and (NO_RETRIES not in job or job.index(NO_RETRIES) > first.start()):
            yield name


class AptNoRetriesTest(unittest.TestCase):
    def test_every_apt_capable_job_disables_retries_first(self):
        found = [f'{path.name}:{job}' for path in sorted(WORKFLOWS.glob('*.y*ml'))
                 for job in unprotected(path.read_text())]
        self.assertEqual([], found)

    def test_checker_refuses_a_late_or_missing_line(self):
        line = f"      - run: {NO_RETRIES} >/dev/null\n"
        setup = "      - uses: shivammathur/setup-php@" + "a" * 40 + "\n"
        workflow = "on: push\njobs:\n  {}:\n    steps:\n{}"
        self.assertEqual([], list(unprotected(workflow.format('ok', line + setup))))
        self.assertEqual(['late'], list(unprotected(workflow.format('late', setup + line))))
        self.assertEqual(['none'], list(unprotected(workflow.format('none', "      - run: sudo apt-get update\n"))))
        self.assertEqual(['deps'], list(unprotected(workflow.format('deps', "      - run: npx playwright install --with-deps chromium\n"))))


class ImageAptNetworkRetryTest(unittest.TestCase):
    RESET = ('E: Failed to fetch http://mirror.example/debian/file  '
             'Error reading from server - read (104: Connection reset by peer) [IP: 192.0.2.1 80]\n')
    INSTALL_SUMMARY = 'E: Unable to fetch some archives, maybe run apt-get update or try with --fix-missing?\n'
    UPDATE_SUMMARY = 'E: Some index files failed to download. They have been ignored, or old ones used instead.\n'

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.inputs = self.directory / 'brotli'
        self.inputs.mkdir()
        self.version = (ROOT / 'docker/brotli/version').read_text().strip()
        (self.inputs / 'version').write_text(self.version)
        self.environment = dict(os.environ, PATH=f'{self.directory}{os.pathsep}{os.environ["PATH"]}',
                                APT_TEST_DIRECTORY=str(self.directory))
        # Rebase only the two state paths so an unprivileged test never
        # depends on or changes the host's APT partial directories.
        installer = (ROOT / 'docker/brotli/install-vendor.sh').read_text()
        cleanup = []
        for path in ('/var/cache/apt/archives/partial', '/var/lib/apt/lists/partial'):
            partial = self.directory / path.lstrip('/')
            partial.mkdir(parents=True)
            installer = installer.replace(path, shlex.quote(str(partial)))
            cleanup.append(['find', str(partial), '-mindepth', '1', '-delete'])
        self.installer = self.directory / 'install-vendor.sh'
        self.installer.write_text(installer)
        self.retry = [*cleanup, ['sleep', '5']]

        self.write_command('record-command', f'''#!{sys.executable}
import json
import os
from pathlib import Path
import sys

directory = Path(os.environ['APT_TEST_DIRECTORY'])
log = directory / 'calls'
command = Path(sys.argv[0]).name
arguments = [os.environ.get('LC_ALL'), *sys.argv[1:]] if command == 'apt-get' else sys.argv[1:]
previous = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
with log.open('a') as stream:
    print(json.dumps([command, *arguments]), file=stream)
if command != 'apt-get':
    sys.exit(0)
attempt = sum(call[0] == 'apt-get' for call in previous)
results = json.loads((directory / 'results').read_text())
status, diagnostic = results[min(attempt, len(results) - 1)]
print(diagnostic, end='', file=sys.stderr)
sys.exit(status)
''')
        for name in ('apt-get', 'find', 'sleep'):
            (self.directory / name).symlink_to('record-command')
        self.update = ['apt-get', 'C', '-o', 'Acquire::Retries=0', '--error-on=any', 'update']
        self.install = ['apt-get', 'C', '-o', 'Acquire::Retries=0', 'install', '-y', '--no-install-recommends',
                        f'libbrotli1={self.version}', f'libbrotli-dev={self.version}', 'git']

    def write_command(self, name, source):
        path = self.directory / name
        path.write_text(source)
        path.chmod(0o755)

    def run_install(self, results, *, status, calls):
        (self.directory / 'calls').unlink(missing_ok=True)
        (self.directory / 'results').write_text(json.dumps(results))
        result = subprocess.run(['sh', str(self.installer), str(self.inputs), 'git'],
                                env=self.environment, capture_output=True, text=True, timeout=10)
        self.assertEqual(status, result.returncode, result.stderr)
        self.assertEqual(calls, [json.loads(line) for line in (self.directory / 'calls').read_text().splitlines()])
        return result.stderr

    def test_update_and_install_each_retry_a_transport_failure(self):
        self.run_install([(100, self.RESET + self.UPDATE_SUMMARY), (0, ''),
                          (100, self.RESET + self.INSTALL_SUMMARY), (0, '')],
                         status=0, calls=[self.update, *self.retry, self.update, self.install, *self.retry, self.install])

    def test_exhaustion_returns_last_apt_error_after_three_install_attempts(self):
        diagnostics = self.run_install([(0, ''), (100, self.RESET + self.INSTALL_SUMMARY)],
                                       status=100,
                                       calls=[self.update, self.install, *self.retry, self.install, *self.retry, self.install])
        self.assertEqual(3, diagnostics.count('Connection reset by peer'))

    def test_only_transport_failures_with_exit_100_retry(self):
        fetch = 'E: Failed to fetch http://mirror.example/debian/file  '
        for diagnostic in (
            fetch + 'Hash Sum mismatch\n',
            fetch + '404  Connection reset by peer [IP: 192.0.2.1 80]\n',
            'E: Unable to locate package unknown\n',
            self.RESET + fetch + 'Hash Sum mismatch\n',
        ):
            with self.subTest(diagnostic=diagnostic):
                self.run_install([(0, ''), (100, diagnostic)], status=100, calls=[self.update, self.install])
        for diagnostic in (
            self.RESET + 'E: The repository is not signed.\n',
            self.RESET + 'W: GPG error: signature could not be verified\n',
        ):
            with self.subTest(diagnostic=diagnostic):
                self.run_install([(100, diagnostic)], status=100, calls=[self.update])
        self.run_install([(2, self.RESET)], status=2, calls=[self.update])


if __name__ == '__main__':
    unittest.main()
