#!/usr/bin/env python3
"""Fail when the quickstart names a Server that was replaced more than a week ago (sdk-php#767).

Usage: check-quickstart-server.py <latest-release.json> [contract.json]
The first file is GitHub's answer for repos/durable-workflow/server/releases/latest.
"""
import datetime
import json
import pathlib
import re
import sys

GRACE = datetime.timedelta(days=7)


def problem(contract, release, now):
    image = contract["runtime_targets"]["server"]["image"]
    named = re.fullmatch(r"durableworkflow/server:(\d+)\.(\d+)\.(\d+)", image)
    latest = re.fullmatch(r"v?(\d+)\.(\d+)\.(\d+)", release["tag_name"])
    if named is None or latest is None:
        return f"Cannot compare {image} with the release {release['tag_name']}."
    if [int(part) for part in named.groups()] >= [int(part) for part in latest.groups()]:
        return None
    published = datetime.datetime.fromisoformat(release["published_at"].replace("Z", "+00:00"))
    if now - published <= GRACE:
        return None
    return (f"The quickstart starts {image}, but Server {release['tag_name']} came out on {published:%Y-%m-%d}. "
            "Move the connected lanes in ci.yml to it, and docs/quickstart-contract.json with them.")


if __name__ == "__main__":
    path = pathlib.Path(sys.argv[2]) if len(sys.argv) > 2 else pathlib.Path(__file__).resolve().parents[2] / "docs/quickstart-contract.json"
    found = problem(json.loads(path.read_text()), json.loads(pathlib.Path(sys.argv[1]).read_text()),
                    datetime.datetime.now(datetime.timezone.utc))
    if found:
        sys.exit(found)
