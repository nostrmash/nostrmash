import importlib.util
from pathlib import Path
import os
import subprocess
import tempfile
import unittest


spec = importlib.util.spec_from_file_location("runtime_changes", Path(__file__).with_name("runtime-changes.py"))
classifier = importlib.util.module_from_spec(spec)
spec.loader.exec_module(classifier)


class RuntimeChangesTest(unittest.TestCase):
    def test_exempts_only_reviewed_query_tests(self):
        self.assertEqual([], classifier.runtime_paths([
            "internal/query/search_quality_heldout_test.go", "docs/testing.md"
        ]))
        runtime = [
            "Dockerfile", ".dockerignore", "go.sum", "docker-compose.coolify.yml",
            "deploy/edge-cache/nginx.conf", "migrations/000176_future_change.sql",
            "internal/query/search_quality.go", "internal/another/testdata/config.json",
        ]
        self.assertEqual(runtime, classifier.runtime_paths(runtime))

    def test_compares_against_deployed_tree_across_multiple_commits_and_renames(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)

            def git(*args):
                return subprocess.check_output(["git", "-C", work, *args], text=True).strip()

            git("init", "--quiet")
            git("config", "user.email", "fixture@example.com")
            git("config", "user.name", "Fixture")
            (root / "internal/query").mkdir(parents=True)
            (root / "internal/query/logic.go").touch()
            git("add", ".")
            git("commit", "-qm", "deployed")
            deployed = git("rev-parse", "HEAD")
            git("mv", "internal/query/logic.go", "internal/query/logic_test.go")
            git("commit", "-qm", "move runtime input")
            prior = git("rev-parse", "HEAD")
            (root / "internal/query/test_only_test.go").touch()
            git("add", ".")
            git("commit", "-qm", "query tests")
            proposed = git("rev-parse", "HEAD")
            saved_path = Path.cwd()
            try:
                os.chdir(work)
                self.assertEqual("deploy", classifier.plan(deployed, proposed)["action"])
                self.assertEqual("skip", classifier.plan(prior, proposed)["action"])
                self.assertEqual("skip", classifier.plan(proposed, proposed)["action"])
                for reason in classifier.FORCED_REASONS:
                    with self.subTest(reason=reason):
                        self.assertEqual({"action": "deploy", "reason": reason},
                                         classifier.plan(proposed, proposed, reason))
            finally:
                os.chdir(saved_path)


if __name__ == "__main__":
    unittest.main()
