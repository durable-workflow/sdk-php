#!/usr/bin/env python3
"""Qualify an exact PHP SDK distribution against its retained predecessor."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import package
import run

PACKAGE_KEY = "durable-workflow-sdk"
# The Server that this SDK release runs with, and the one that the previous SDK release ran with. The gate upgrades
# from one to the other while runs are open. Both are the same if the SDK's minimum Server hasn't changed.
NATIVE_VERSION = "3.77.1"
NATIVE_INDEX = "sha256:a0e0a16f07e90571d69612c1c95263dcded04e0beee32802dc919485889fe418"
PREVIOUS_NATIVE_VERSION = "3.77.1"
PREVIOUS_NATIVE_INDEX = "sha256:a0e0a16f07e90571d69612c1c95263dcded04e0beee32802dc919485889fe418"
REORDER = "reorder-after-restart"
MANIFEST = "manifest.json"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, document):
    path.write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def retain_capture(capture, output, policy, artifact, revision, predecessor):
    output.mkdir(parents=True)
    cases = {}
    for family in policy["families"]:
        name = f"{family}.json"
        shutil.copyfile(capture / name, output / name)
        cases[family] = {
            "golden_family": policy["golden_family"][family],
            "variant": "default",
            "sha256": digest(output / name),
            **read_json(capture / f"{family}.decisions.json"),
        }
    name = f"controls/{REORDER}.json"
    (output / "controls").mkdir()
    shutil.copyfile(capture / name, output / name)
    write_json(output / MANIFEST, {
        "schema": "durable-workflow.cross-release-replay-set.v1",
        "sdk": "php",
        "package_key": PACKAGE_KEY,
        "artifact": artifact,
        "source_revision": revision,
        "predecessor": predecessor,
        "runtime": {
            "kind": "native", "backend": "sqlite", "version": NATIVE_VERSION, "image_index": NATIVE_INDEX,
        },
        "cases": cases,
        "controls": {REORDER: {
            "sha256": digest(output / name),
            "expected": read_json(capture / f"{REORDER}.expected.json"),
        }},
    })


def retained_identity(directory, version, revision):
    manifest = read_json(directory / MANIFEST)
    if (
        manifest["artifact"] != package.artifact(version, manifest["artifact"]["artifact_sha256"])
        or manifest["source_revision"] != revision
        or (manifest["runtime"]["kind"], manifest["runtime"]["backend"]) != ("native", "sqlite")
    ):
        raise RuntimeError("retained predecessor identity differs from the registry tag or its runtime")
    return manifest["artifact"]["artifact_sha256"]


def cli_arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--corpus-revision", required=True)
    parser.add_argument("--php-image", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--candidate-revision", required=True)
    parser.add_argument("--candidate-sha256")
    parser.add_argument("--reference", action="store_true", help="run the retained release against itself, to test the gate")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if not (
        package.version_key(args.version)
        and package.REVISION.fullmatch(args.candidate_revision)
        and package.REVISION.fullmatch(args.corpus_revision)
    ):
        parser.error("expected an exact stable version and full commit SHAs")
    return args


def check_reference(sets, version, revision):
    """Only the retained release itself may run against itself, never a release candidate."""
    retained = [(path.parent.name, read_json(path / MANIFEST)["source_revision"]) for path in sets.glob("*/sqlite")]
    if retained != [(version, revision)]:
        raise RuntimeError(f"--reference is only for the one retained release, not for {version} at {revision}")


def resolve_packages(args, corpus):
    if args.reference:
        check_reference(corpus / "sets" / "php" / PACKAGE_KEY, args.version, args.candidate_revision)
    releases = package.fetch_registry()
    prior_version = args.version if args.reference else package.predecessor_of(args.version, releases)
    prior_revision = package.registry_revision(prior_version, releases[prior_version])
    retained = corpus / "sets" / "php" / PACKAGE_KEY / prior_version / "sqlite"
    expected_prior = retained_identity(retained, prior_version, prior_revision)
    if args.version in releases:
        tagged_revision = package.registry_revision(args.version, releases[args.version])
        if args.candidate_revision != tagged_revision:
            raise RuntimeError("requested candidate commit differs from its published tag")
    old_archive, old_checksum = package.read_distribution(prior_revision, expected_prior)
    new_archive, new_checksum = package.read_distribution(args.candidate_revision, args.candidate_sha256)
    identity = {
        "candidate": package.artifact(args.version, new_checksum),
        "candidate_revision": args.candidate_revision,
        "predecessor": package.artifact(prior_version, old_checksum),
        "predecessor_revision": prior_revision,
        "corpus_revision": args.corpus_revision,
        "native_version": NATIVE_VERSION,
        "native_index": NATIVE_INDEX,
        "previous_native_version": PREVIOUS_NATIVE_VERSION,
        "previous_native_index": PREVIOUS_NATIVE_INDEX,
        "retained_manifest_sha256": digest(retained / MANIFEST),
    }
    return identity, retained, old_archive, new_archive


def publish_evidence(capture, output, policy, identity):
    output.mkdir(parents=True)
    write_json(output / "identity.json", identity)
    retain_capture(
        capture / "second", output / "set", policy,
        identity["candidate"], identity["candidate_revision"], identity["predecessor"],
    )
    for direction in ("first", "second"):
        receipts = output / "receipts" / direction
        receipts.mkdir(parents=True)
        for file in (capture / direction).glob("*.receipt.json"):
            shutil.copyfile(file, receipts / file.name)


def main():
    args = cli_arguments()
    corpus = args.corpus.resolve()
    checkout = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=corpus, text=True, timeout=10).strip()
    if checkout != args.corpus_revision:
        raise RuntimeError("checked-out corpus HEAD differs from the approved pin")
    policy = read_json(corpus / MANIFEST)
    identity, retained, old_archive, new_archive = resolve_packages(args, corpus)
    with tempfile.TemporaryDirectory(prefix="sdk-rust-php-release-replay-") as temporary:
        stage = Path(temporary)
        old = package.install_consumer(
            stage / "predecessor", old_archive, identity["predecessor"]["version"], identity["predecessor_revision"],
        )
        new = package.install_consumer(stage / "candidate", new_archive, args.version, args.candidate_revision)
        capture = stage / "capture"
        run.capture_pair(
            run.Consumer(old, args.php_image), run.Consumer(new, args.php_image),
            tuple("ghcr.io/durable-workflow/server@" + index for index in (PREVIOUS_NATIVE_INDEX, NATIVE_INDEX)), policy["families"],
            capture, retained, read_json(retained / MANIFEST),
        )
        publish_evidence(capture, args.out.resolve(), policy, identity)


if __name__ == "__main__":
    main()
