"""Resolve and install the exact PHP SDK archive in an isolated Composer consumer."""

from hashlib import sha1, sha256
from io import BytesIO
import json
import os
from pathlib import PurePosixPath
import re
import stat
import subprocess
from urllib.request import urlopen
from zipfile import ZipFile

PACKAGE = "durable-workflow/sdk"
REGISTRY = "packagist"
SOURCE = "https://github.com/durable-workflow/sdk-php.git"
DIST = "https://api.github.com/repos/durable-workflow/sdk-php/zipball/"
INDEX = "https://repo.packagist.org/p2/durable-workflow/sdk.json"
VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
REVISION = re.compile(r"[a-f0-9]{40}")
CHECKSUM = re.compile(r"[a-f0-9]{64}")
ARCHIVE_LIMIT = 32 * 1024 * 1024


def version_key(version):
    match = VERSION.fullmatch(version)
    return tuple(map(int, match.groups())) if match else None


def stable_releases(index):
    # Packagist p2 minifies consecutive records by omitting unchanged keys.
    previous = {}
    releases = {}
    for row in index["packages"][PACKAGE]:
        previous = {**previous, **row}
        if index.get("minified") == "composer/2.0":
            previous = {key: value for key, value in previous.items() if value != "__unset"}
        else:
            previous = row
        version = previous["version"]
        if version_key(version) and not previous.get("abandoned"):
            releases[version] = previous
    return releases


def fetch_registry():
    with urlopen(INDEX, timeout=25) as response:
        return stable_releases(json.load(response))


def predecessor_of(version, releases):
    candidate = version_key(version)
    earlier = [prior for prior in releases if version_key(prior) < candidate]
    if not earlier:
        raise RuntimeError("no earlier stable PHP SDK published on Packagist")
    return max(earlier, key=version_key)


def registry_revision(version, row):
    source = row["source"]
    dist = row["dist"]
    revision = source["reference"]
    if (
        not REVISION.fullmatch(revision)
        or (source["type"], source["url"]) != ("git", SOURCE)
        or (dist["type"], dist["reference"], dist["url"]) != ("zip", revision, DIST + revision)
    ):
        raise RuntimeError(f"Packagist source and distribution identities differ for {version}")
    tag = f"refs/tags/{version}"
    response = subprocess.check_output(
        ["git", "-c", "credential.helper=", "ls-remote", SOURCE, tag, f"{tag}^{{}}"],
        text=True, timeout=25, env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    refs = {ref: checksum for checksum, ref in (line.split() for line in response.splitlines())}
    if refs.get(f"{tag}^{{}}", refs.get(tag)) != revision:
        raise RuntimeError(f"Packagist distribution differs from the exact PHP SDK tag {version}")
    return revision


def read_distribution(revision, expected=None):
    if not REVISION.fullmatch(revision) or (expected is not None and not CHECKSUM.fullmatch(expected)):
        raise RuntimeError("expected an exact archive revision and SHA-256")
    with urlopen(DIST + revision, timeout=40) as response:
        archive = response.read(ARCHIVE_LIMIT + 1)
    if not 0 < len(archive) <= ARCHIVE_LIMIT:
        raise RuntimeError("PHP SDK distribution exceeds the fixture archive limit")
    checksum = sha256(archive).hexdigest()
    if expected is not None and checksum != expected:
        raise RuntimeError("PHP SDK distribution checksum differs from the retained archive")
    return archive, checksum


def artifact(version, checksum):
    return {"registry": REGISTRY, "package": PACKAGE, "version": version, "artifact_sha256": checksum}


def archive_metadata(archive, version):
    with ZipFile(BytesIO(archive)) as directory:
        roots = set()
        for entry in directory.infolist():
            path = PurePosixPath(entry.filename)
            if not path.parts or path.is_absolute() or ".." in path.parts or "\\" in entry.filename or stat.S_ISLNK(entry.external_attr >> 16):
                raise RuntimeError("unsafe PHP SDK archive member")
            roots.add(path.parts[0])
        if len(roots) != 1:
            raise RuntimeError("PHP SDK distribution must contain one package root")
        metadata = json.loads(directory.read(f"{roots.pop()}/composer.json"))
    if metadata["name"] != PACKAGE or metadata["extra"]["durable-workflow"]["product-train"] != version:
        raise RuntimeError("archive does not identify the requested PHP SDK release")
    return metadata


def install_consumer(directory, archive, version, revision):
    directory.mkdir(parents=True)
    archive_path = directory / "sdk.zip"
    archive_path.write_bytes(archive)
    package = archive_metadata(archive, version)
    package["version"] = version
    package["dist"] = {
        "url": archive_path.as_uri(), "type": "zip", "reference": revision,
        # Composer's dist shasum field uses SHA-1. SHA-256 was checked above.
        "shasum": sha1(archive, usedforsecurity=False).hexdigest(),
    }
    package.pop("source", None)
    (directory / "composer.json").write_text(json.dumps({
        "name": "durable-workflow/cross-release-replay-fixture",
        "require": {PACKAGE: version},
        "repositories": [{"type": "package", "package": package}],
        "config": {"allow-plugins": {}, "preferred-install": "dist"},
    }, indent=2) + "\n")
    subprocess.run(
        ["composer", "install", "--no-interaction", "--no-progress", "--no-plugins", "--no-scripts", "--prefer-dist"],
        cwd=directory, env={**os.environ, "COMPOSER_MAX_PARALLEL_HTTP": "2"}, check=True, timeout=180,
    )
    lock = json.loads((directory / "composer.lock").read_text())
    installed = json.loads((directory / "vendor/composer/installed.json").read_text())
    for entries in (lock["packages"], installed["packages"]):
        matches = [entry for entry in entries if entry["name"] == PACKAGE]
        if len(matches) != 1 or matches[0]["version"] != version or matches[0]["dist"] != package["dist"]:
            raise RuntimeError("Composer did not install the exact verified PHP SDK distribution")
    return directory / "vendor/autoload.php"
