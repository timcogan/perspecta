"""Check draft uploads offline, with a synthetic release plan."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.release_assets import upload_assets


class ReleaseAssetTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.directory = Path(folder.name)
        self.tag = "v1.2.3"
        self.names = ["viewer.tar.xz", "installer.ps1", "sha256.sum"]
        self.plan = {
            "announcement_tag": self.tag,
            "artifacts": {name: {"name": name} for name in self.names},
        }
        for name in self.names + ["local-dist-manifest.json"]:
            (self.directory / name).write_bytes(b"test")
        patcher = patch("scripts.release_assets.subprocess")
        self.gh = patcher.start()
        self.addCleanup(patcher.stop)
        self.gh.check_output.side_effect = [self.release(), self.release(self.names)]

    def release(self, names=(), draft=True, size=4):
        return json.dumps({
            "tagName": self.tag,
            "isDraft": draft,
            "assets": [{"name": name, "size": size, "state": "uploaded"} for name in names],
        })

    def test_uploads_only_the_planned_files_on_retry(self):
        self.gh.check_output.side_effect = [self.release(self.names[:1]), self.release(self.names)]
        upload_assets(self.tag, self.plan, self.directory)
        self.gh.run.assert_called_once_with([
            "gh", "release", "upload", self.tag, "--clobber",
            *(self.directory / name for name in self.names),
        ], check=True)

    def test_missing_installer_stops_upload(self):
        (self.directory / "installer.ps1").unlink()
        with self.assertRaisesRegex(ValueError, "installer.ps1"):
            upload_assets(self.tag, self.plan, self.directory)
        self.gh.run.assert_not_called()

    def test_rejects_a_plan_for_another_tag(self):
        self.plan["announcement_tag"] = "v1.2.2"
        with self.assertRaisesRegex(ValueError, "mismatched release plan"):
            upload_assets(self.tag, self.plan, self.directory)
        self.gh.run.assert_not_called()

    def test_refuses_to_replace_published_files(self):
        self.gh.check_output.side_effect = [self.release(draft=False)]
        with self.assertRaisesRegex(ValueError, "draft release"):
            upload_assets(self.tag, self.plan, self.directory)
        self.gh.run.assert_not_called()

    def test_incomplete_attachment_stops_publication(self):
        for response in [self.release(self.names[:-1]), self.release(self.names, size=1)]:
            with self.subTest(response=response):
                self.gh.check_output.side_effect = [self.release(), response]
                with self.assertRaisesRegex(ValueError, "incomplete draft attachment"):
                    upload_assets(self.tag, self.plan, self.directory)

    def test_rejects_an_unexpected_path(self):
        self.plan["artifacts"]["bad"] = {"name": "../other-file"}
        with self.assertRaisesRegex(ValueError, "Invalid release filename"):
            upload_assets(self.tag, self.plan, self.directory)
        self.gh.run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
