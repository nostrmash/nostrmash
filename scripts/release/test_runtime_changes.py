import fcntl
import importlib.util
from pathlib import Path
import os
import json
import subprocess
import tempfile
import unittest
from unittest import mock


spec = importlib.util.spec_from_file_location("runtime_changes", Path(__file__).with_name("runtime-changes.py"))
classifier = importlib.util.module_from_spec(spec)
spec.loader.exec_module(classifier)


class RuntimeChangesTest(unittest.TestCase):
    def test_publication_dispatches_once_and_holds_older_and_replayed_releases(self):
        old, proposed = "a" * 40, "b" * 40
        candidate = {"id": 2, "tag_name": "v1.0.0-rc.2"}
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            prepare, deploy, finalize = (state / hook for hook in ("prepare", "deploy", "finalize"))
            for hook in (prepare, deploy, finalize):
                hook.touch()

            def poll():
                return classifier.dispatch(state, "fixture", None, None, prepare, deploy, finalize,
                                           publication=True)

            with mock.patch.object(classifier.published_release, "latest_release", return_value=None):
                self.assertEqual("no_eligible_release", poll()["action"])
            with mock.patch.object(classifier.published_release, "latest_release", return_value=candidate), \
                    mock.patch.object(classifier.published_release, "qualify", return_value=proposed), \
                    mock.patch.object(classifier, "deployed_source", side_effect=[old, old, proposed, proposed]), \
                    mock.patch.object(classifier, "plan", return_value={"action": "skip"}), \
                    mock.patch.object(classifier.subprocess, "run") as hooks:
                # Even a test-only tagged diff serves the exact released commit.
                self.assertEqual({"action": "deploy", "deployed": proposed, "release_id": 2,
                                  "tag": "v1.0.0-rc.2"}, poll())
                self.assertEqual("already_handled", poll()["action"])
                self.assertEqual([prepare, deploy, finalize], [call.args[0][0] for call in hooks.call_args_list])
            with mock.patch.object(classifier.published_release, "latest_release",
                                   return_value={"id": 1, "tag_name": "v1.0.0-rc.1"}):
                self.assertEqual("stale_release", poll()["action"])

    def test_publication_lock_retry_observes_completed_handoff(self):
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            hook = state / "hook"
            hook.touch()
            ticket = {"id": 8, "tag": "v1.0.0-rc.8", "handled": True, "source": "a" * 40}
            candidate = {"id": ticket["id"], "tag_name": ticket["tag"]}
            with (state / ".deployment.lock").open("a") as owner:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)

                def release(_):
                    listing.assert_not_called()
                    (state / "published-release.json").write_text(json.dumps(ticket))
                    fcntl.flock(owner, fcntl.LOCK_UN)

                def latest():
                    # Another descriptor must be excluded before even listing releases.
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return candidate

                with mock.patch.object(classifier.published_release, "latest_release", side_effect=latest) as listing, \
                        mock.patch("time.sleep", side_effect=release) as pause, \
                        mock.patch.object(classifier.published_release, "qualify") as qualify, \
                        mock.patch.object(classifier.subprocess, "run") as hooks:
                    result = classifier.dispatch(state, "fixture", None, None, hook, hook, publication=True)
                    self.assertEqual("already_handled", result["action"])
                    pause.assert_called_once_with(3)
                    listing.assert_called_once_with()
                    qualify.assert_not_called()
                    hooks.assert_not_called()
                    self.assertFalse((state / "in-flight.json").exists())

    def test_publication_lock_timeout_still_fails_without_reading_or_writing(self):
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            hook = state / "hook"
            hook.touch()
            marker = state / "in-flight.json"
            marker.write_text("unchanged")
            with (state / ".deployment.lock").open("a") as owner, \
                    mock.patch("time.sleep") as pause, \
                    mock.patch.object(classifier.published_release, "latest_release") as listing, \
                    mock.patch.object(classifier.subprocess, "run") as hooks:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):
                    classifier.dispatch(state, "fixture", "a" * 40, None, hook, hook)
                pause.assert_not_called()
                with self.assertRaises(BlockingIOError):
                    classifier.dispatch(state, "fixture", None, None, hook, hook, publication=True)
                pause.assert_called_once_with(3)
                listing.assert_not_called()
                hooks.assert_not_called()
                self.assertEqual("unchanged", marker.read_text())

    def test_publication_does_not_retry_after_acquiring_the_lock(self):
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            hook = state / "hook"
            hook.touch()
            with mock.patch("time.sleep") as pause, \
                    mock.patch.object(classifier.published_release, "latest_release", side_effect=BlockingIOError) as listing:
                with self.assertRaises(BlockingIOError):
                    classifier.dispatch(state, "fixture", None, None, hook, hook, publication=True)
                listing.assert_called_once_with()
                pause.assert_not_called()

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


    def test_running_roles_must_agree_and_stay_healthy(self):
        roles = (*classifier.ROLE_PORTS, "edge")
        ids = {role: f"{i:064x}" for i, role in enumerate(roles, 1)}
        build = "a" * 40

        def observe(*args):
            operation = args[0]
            if operation == "ps":
                project = "label=com.docker.compose.project=serving-project"
                self.assertIn(project, args)
                service = next(a for a in args if a.startswith("label=com.docker.compose.service="))
                return ids[service.rsplit("=", 1)[1]]
            if operation == "inspect":
                return "unhealthy" if fault == "health" and args[-1] == ids["edge"] else "healthy"
            if operation == "exec":
                role = next(role for role, ident in ids.items() if ident == args[1])
                self.assertEqual(f"http://127.0.0.1:{classifier.ROLE_PORTS[role]}/metrics", args[-1])
                digest = "b" * 40 if fault == "mixed" and role == "worker" else build
                if role == "worker" and fault == "empty":
                    return ""
                if role == "worker" and fault == "replacement":
                    ids[role] = "e" * 64
                return f'nostrmash_build_info{{commit="{digest}",role="{role}"}} 1'
            self.fail(f"unexpected Docker operation: {args}")

        for fault in (None, "mixed", "empty", "health", "replacement"):
            with self.subTest(fault=fault), mock.patch.object(classifier, "docker_output", side_effect=observe):
                if fault is None:
                    self.assertEqual(build, classifier.deployed_source("serving-project"))
                else:
                    with self.assertRaises(ValueError):
                        classifier.deployed_source("serving-project")

    def test_split_role_and_invalid_project_stop_the_classification(self):
        with mock.patch.object(classifier, "docker_output", return_value=f'{"1" * 64}\n{"2" * 64}') as docker:
            with self.assertRaisesRegex(ValueError, "invalid Compose project"):
                classifier.deployed_source("; untrusted project")
            docker.assert_not_called()
            with self.assertRaisesRegex(ValueError, "expected one running api"):
                classifier.deployed_source("serving-project")

    def test_dispatch_requires_preparation_and_preserves_ambiguous_receipt(self):
        old, proposed = "a" * 40, "b" * 40
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            prepare, deploy = state / "prepare", state / "deploy"
            prepare.touch()
            deploy.touch()
            marker = state / "in-flight.json"

            def run_release():
                return classifier.dispatch(state, "fixture", proposed, None, prepare, deploy)

            with mock.patch.object(classifier, "deployed_source", return_value=old), \
                    mock.patch.object(classifier, "plan", return_value={"action": "skip"}), \
                    mock.patch.object(classifier.subprocess, "run") as called:
                self.assertEqual("skip", run_release()["action"])
                called.assert_not_called()
            with mock.patch.object(classifier, "deployed_source", return_value=old), \
                    mock.patch.object(classifier, "plan", return_value={"action": "deploy"}), \
                    mock.patch.object(classifier.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "prepare")) as called:
                with self.assertRaises(subprocess.CalledProcessError):
                    run_release()
                self.assertEqual(1, called.call_count)
                self.assertFalse(marker.exists())
            with mock.patch.object(classifier, "deployed_source", return_value=old), \
                    mock.patch.object(classifier, "plan", return_value={"action": "deploy"}), \
                    mock.patch.object(classifier.subprocess, "run", side_effect=[None, subprocess.TimeoutExpired("deploy", 1)]) as called:
                with self.assertRaises(subprocess.TimeoutExpired):
                    run_release()
                self.assertEqual([prepare, deploy], [call.args[0][0] for call in called.call_args_list])
                self.assertEqual({"project": "fixture", "from": old, "to": proposed}, json.loads(marker.read_text()))
                with self.assertRaisesRegex(ValueError, "result is unresolved"):
                    run_release()
                self.assertEqual(2, called.call_count)
            with mock.patch.object(classifier, "deployed_source", return_value=proposed):
                self.assertEqual("confirmed_after_restart", run_release()["action"])
                self.assertFalse(marker.exists())
            with mock.patch.object(classifier, "deployed_source", side_effect=[old, old, proposed]), \
                    mock.patch.object(classifier, "plan", return_value={"action": "deploy"}), \
                    mock.patch.object(classifier.subprocess, "run") as called:
                self.assertEqual(proposed, run_release()["deployed"])
                self.assertEqual(2, called.call_count)
                self.assertFalse(marker.exists())
            with (state / ".deployment.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):
                    run_release()

    def test_interrupted_same_source_override_is_not_confirmed_by_running_sha(self):
        source = "a" * 40
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            prepare, deploy = state / "prepare", state / "deploy"
            prepare.touch()
            deploy.touch()
            marker = state / "in-flight.json"
            with mock.patch.object(classifier, "deployed_source", return_value=source), \
                    mock.patch.object(classifier, "plan", return_value={"action": "deploy", "reason": "migration"}), \
                    mock.patch.object(classifier.subprocess, "run", side_effect=[None, subprocess.TimeoutExpired("deploy", 1)]) as called:
                with self.assertRaises(subprocess.TimeoutExpired):
                    classifier.dispatch(state, "fixture", source, "migration", prepare, deploy)
                self.assertEqual(source, json.loads(marker.read_text())["to"])
                with self.assertRaisesRegex(ValueError, "configuration or migration evidence"):
                    classifier.dispatch(state, "fixture", source, "migration", prepare, deploy)
                self.assertEqual(2, called.call_count)
                self.assertTrue(marker.exists())

    def test_release_finalization_waits_for_confirmed_deploy_and_can_resume(self):
        old, proposed = "a" * 40, "b" * 40
        with tempfile.TemporaryDirectory() as work:
            state = Path(work)
            prepare, deploy, finalize = (state / hook for hook in ("prepare", "deploy", "finalize"))
            for hook in (prepare, deploy, finalize):
                hook.touch()
            marker = state / "in-flight.json"

            def dispatch():
                return classifier.dispatch(state, "fixture", proposed, None, prepare, deploy, finalize)

            with mock.patch.object(classifier, "deployed_source", return_value=old), \
                    mock.patch.object(classifier, "plan", return_value={"action": "deploy"}), \
                    mock.patch.object(classifier.subprocess, "run", side_effect=[None, subprocess.TimeoutExpired("deploy", 1)]) as called:
                with self.assertRaises(subprocess.TimeoutExpired):
                    dispatch()
                with self.assertRaisesRegex(ValueError, "result is unresolved"):
                    dispatch()
                self.assertEqual([prepare, deploy], [call.args[0][0] for call in called.call_args_list])
            with mock.patch.object(classifier, "deployed_source", return_value=proposed), \
                    mock.patch.object(classifier.subprocess, "run") as called:
                with self.assertRaisesRegex(ValueError, "deployment success is unresolved"):
                    dispatch()
                self.assertTrue(marker.exists())
                called.assert_not_called()

            # Use a new isolated release attempt after operator reconciliation.
            marker.unlink()
            with mock.patch.object(classifier, "deployed_source", side_effect=[old, old, proposed]), \
                    mock.patch.object(classifier, "plan", return_value={"action": "deploy"}), \
                    mock.patch.object(classifier.subprocess, "run", side_effect=[None, None, subprocess.TimeoutExpired("finalize", 1)]) as called:
                with self.assertRaises(subprocess.TimeoutExpired):
                    dispatch()
                self.assertTrue(marker.exists())
                self.assertTrue(json.loads(marker.read_text())["deploy_verified"])
            with mock.patch.object(classifier, "deployed_source", return_value=proposed), \
                    mock.patch.object(classifier.subprocess, "run") as called:
                self.assertEqual("confirmed_after_restart", dispatch()["action"])
                self.assertFalse(marker.exists())
                self.assertEqual([finalize, old, proposed, "runtime"], called.call_args.args[0])

            classifier.record_dispatch(marker, {"project": "fixture", "from": proposed, "to": proposed,
                                                "finalize": "infrastructure", "deploy_verified": True})
            with mock.patch.object(classifier, "deployed_source", return_value=proposed), \
                    mock.patch.object(classifier.subprocess, "run") as called:
                with self.assertRaisesRegex(ValueError, "configuration or migration evidence"):
                    dispatch()
                called.assert_not_called()


if __name__ == "__main__":
    unittest.main()
