"""The installed pagination probe must not widen any other qualification tuple."""

import os
from pathlib import Path
import subprocess
import unittest


def workflow_source():
    return (Path(__file__).resolve().parents[2] / ".github/workflows/published-worker-metrics.yml").read_text()


def guard_source():
    step = workflow_source().split("      - name: Require the published pagination tuple\n", 1)[1].split("      - ", 1)[0]
    return "\n".join(line[10:] for line in step.split("        run: |\n", 1)[1].splitlines())


class PublishedPaginationTupleTest(unittest.TestCase):
    def setUp(self):
        self.env = {
            "PATH": os.defpath, "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REF": "refs/heads/main",
            "SDK_VERSION": "3.18.2", "SERVER_VERSION": "3.8.0",
            "SERVER_IMAGE": "ghcr.io/durable-workflow/server@sha256:7988a23525d9e50e997a9f6f02e801300ed4f626de3cf6977033657ae7e9f58e",
            "CANDIDATE_SOURCE": "", "COMPLETION_LIMITS": "false", "QUERY_RESULTS": "false",
            "LARAVEL_BRIDGES": "false", "ACTIVITY_RETRY_IDENTITY": "false", "LOCAL_BACKOFF": "false",
        }

    def accepts(self, changes=None):
        return subprocess.run(["bash", "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", guard_source()],
                              env=self.env | (changes or {}), capture_output=True, check=False).returncode == 0

    def test_exact_published_tuple(self):
        self.assertTrue(self.accepts())

    def test_candidates_conflicting_cases_and_foreign_tuples_refuse(self):
        for variable, value in [("CANDIDATE_SOURCE", "a" * 40), ("COMPLETION_LIMITS", "true"),
                                ("QUERY_RESULTS", "true"), ("LARAVEL_BRIDGES", "true"),
                                ("ACTIVITY_RETRY_IDENTITY", "true"), ("LOCAL_BACKOFF", "true"), ("SDK_VERSION", "3.18.3"),
                                ("SERVER_VERSION", "3.9.1"), ("SERVER_IMAGE", "ghcr.io/durable-workflow/server:3.8.0"),
                                ("GITHUB_EVENT_NAME", "pull_request"), ("GITHUB_REF", "refs/heads/topic")]:
            with self.subTest(variable=variable):
                self.assertFalse(self.accepts({variable: value}))

    def test_sibling_laravel_job_excludes_pagination_before_effects(self):
        header = workflow_source().split("  installed-laravel-bridges:\n", 1)[1].split("    runs-on:", 1)[0]
        self.assertEqual("if: github.event_name == 'workflow_dispatch' && inputs.laravel_bridges && !inputs.activity_retry_identity && !inputs.pagination && !inputs.local_backoff",
                         header.strip())

    def test_nonempty_typed_evidence_is_required(self):
        self.assertIn('json_decode(file_get_contents("php://stdin"),true,flags:JSON_THROW_ON_ERROR)', workflow_source())
        self.assertIn('< pagination.json', workflow_source())


if __name__ == "__main__":
    unittest.main()
