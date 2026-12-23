import re
import unittest
from unittest.mock import patch

import published_release as release


class PublishedReleaseTest(unittest.TestCase):
    def test_selects_highest_eligible_stable_or_numbered_rc(self):
        baseline = {"id": 1, "draft": False, "immutable": True, "published_at": "2026-12-22",
                    "tag_name": "v1.2.0", "prerelease": False}
        cases = [
            baseline, {**baseline, "tag_name": "v1.10.0-rc.12", "prerelease": True},
            {**baseline, "tag_name": "v1.10.0-rc.9", "prerelease": True},
            {**baseline, "tag_name": "v1.10.0-beta.1", "prerelease": True},
            {**baseline, "tag_name": "v1.12.0", "draft": True},
            {**baseline, "tag_name": "v1.12.1", "immutable": False},
            {**baseline, "tag_name": "v1.12.2", "published_at": None},
            {**baseline, "tag_name": "v1.12.3", "prerelease": True},
        ]
        with patch.object(release, "api", return_value=cases):
            self.assertEqual("v1.10.0-rc.12", release.latest_release()["tag_name"])
        cases.append({**baseline, "tag_name": "v1.10.0"})
        with patch.object(release, "api", return_value=cases):
            self.assertEqual("v1.10.0", release.latest_release()["tag_name"])

    def test_exact_ref_assets_and_qualification(self):
        sha = "a" * 40
        assets = [{"name": name, "state": "uploaded", "size": 1, "digest": "sha256:" + "1" * 64}
                  for name in release.ASSETS | {f"nostrmash-openapi-{sha}.tar.gz"}]
        candidate = {"tag_name": "v1.0.0-rc.1", "assets": assets}

        def runs(path, conclusion="success"):
            ref = re.search(r"branch=([^&]+)", path)[1]
            return {"workflow_runs": [{"head_sha": sha, "head_branch": ref, "event": "push",
                                       "conclusion": conclusion}]}

        with patch.object(release.subprocess, "run") as git, \
                patch.object(release.subprocess, "check_output", return_value=sha), \
                patch.object(release, "api", side_effect=runs):
            self.assertEqual(sha, release.qualify(candidate))
            self.assertIn("refs/tags/v1.0.0-rc.1:refs/tags/v1.0.0-rc.1", git.call_args_list[0].args[0])
            self.assertEqual(["git", "merge-base", "--is-ancestor", sha, "refs/remotes/origin/main"],
                             git.call_args_list[1].args[0])
            with self.assertRaisesRegex(ValueError, "missing required security assets"):
                release.qualify({**candidate, "assets": assets[:-1]})
        with patch.object(release.subprocess, "run"), \
                patch.object(release.subprocess, "check_output", return_value=sha), \
                patch.object(release, "api", side_effect=lambda path: runs(path, "skipped")):
            with self.assertRaisesRegex(ValueError, "no successful exact-source run"):
                release.qualify(candidate)


if __name__ == "__main__":
    unittest.main()
