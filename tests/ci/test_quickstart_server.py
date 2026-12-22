import datetime
import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("check", ROOT / "scripts/ci/check-quickstart-server.py")
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


class QuickstartServerTest(unittest.TestCase):
    def problem(self, named, latest, days):
        now = datetime.datetime(2026, 12, 22, tzinfo=datetime.timezone.utc)
        published = (now - datetime.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return check.problem({"runtime_targets": {"server": {"image": f"durableworkflow/server:{named}"}}},
                             {"tag_name": latest, "published_at": published}, now)

    def test_the_current_and_a_newer_server_pass(self):
        self.assertIsNone(self.problem("3.74.0", "3.74.0", 90))
        self.assertIsNone(self.problem("3.100.0", "3.74.0", 90))

    def test_a_new_server_leaves_a_week_to_follow(self):
        self.assertIsNone(self.problem("3.74.0", "3.75.0", 7))
        self.assertIn("Server 3.75.0 came out on 2026-12-14", self.problem("3.74.0", "3.75.0", 8))

    def test_versions_are_compared_as_numbers(self):
        self.assertIsNotNone(self.problem("3.9.0", "3.10.0", 30))

    def test_a_missing_exact_version_is_a_problem(self):
        self.assertIn("Cannot compare", self.problem("latest", "3.75.0", 0))


if __name__ == "__main__":
    unittest.main()
