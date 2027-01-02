"""Attach the files from the dist plan to the draft GitHub release."""

import json
import os
from pathlib import Path
import re
import subprocess


def draft_assets(tag):
    release = json.loads(subprocess.check_output([
        "gh", "release", "view", tag, "--json", "tagName,isDraft,assets",
    ]))
    if release["tagName"] != tag or not release["isDraft"]:
        raise ValueError(f"Expected a draft release for {tag}")
    return {
        asset["name"]: asset["size"]
        for asset in release["assets"]
        if asset["state"] == "uploaded"
    }


def upload_assets(tag, plan, directory):
    if plan["announcement_tag"] != tag or not plan["artifacts"]:
        raise ValueError(f"Missing or mismatched release plan for {tag}")

    # The directory also contains intermediate manifests with build-machine paths.
    files = []
    for artifact in plan["artifacts"].values():
        name = artifact["name"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name):
            raise ValueError(f"Invalid release filename: {name!r}")
        path = directory / name
        if path.is_symlink() or not path.is_file() or not path.stat().st_size:
            raise ValueError(f"Missing or empty release file: {name}")
        files.append(path)

    # Only replace attachments on a draft, so a partial upload can be retried.
    draft_assets(tag)
    subprocess.run(["gh", "release", "upload", tag, "--clobber", *files], check=True)
    uploaded = draft_assets(tag)
    for path in files:
        if uploaded.get(path.name) != path.stat().st_size:
            raise ValueError(f"Missing or incomplete draft attachment: {path.name}")


if __name__ == "__main__":
    upload_assets(
        os.environ["RELEASE_TAG"],
        json.loads(os.environ["PLAN_MANIFEST"]),
        Path("target/distrib"),
    )
