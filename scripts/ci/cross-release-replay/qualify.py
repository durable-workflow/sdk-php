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

PACKAGE_KEY = "durable-workflow-sdk"
NATIVE_VERSION = "3.35.0"
NATIVE_INDEX = "sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0"
REORDER = "reorder-after-restart"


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
    write_json(output / "manifest.json", {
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
    manifest = read_json(directory / "manifest.json")
    if (
        manifest["artifact"] != package.artifact(version, manifest["artifact"]["artifact_sha256"])
        or manifest["source_revision"] != revision
        or manifest["runtime"] != {
            "kind": "native", "backend": "sqlite", "version": NATIVE_VERSION, "image_index": NATIVE_INDEX,
        }
    ):
        raise RuntimeError("retained predecessor identity differs from the registry tag or Native pin")
    return manifest["artifact"]["artifact_sha256"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--corpus-revision", required=True)
    parser.add_argument("--php-image", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--candidate-revision", required=True)
    parser.add_argument("--candidate-sha256")
    parser.add_argument("--bootstrap-predecessor-sha256")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if not (
        package.version_key(args.version)
        and package.REVISION.fullmatch(args.candidate_revision)
        and package.REVISION.fullmatch(args.corpus_revision)
    ):
        parser.error("expected an exact stable version and full commit SHAs")
    corpus = args.corpus.resolve()
    checkout = subprocess.check_output(["git", "-C", str(corpus), "rev-parse", "HEAD"], text=True).strip()
    if checkout != args.corpus_revision:
        raise RuntimeError("checked-out corpus HEAD differs from the approved pin")
    contract = corpus / "manifest.json"
    policy = read_json(contract)
    releases = package.fetch_registry()
    prior_version = package.predecessor_of(args.version, releases)
    prior_revision = package.registry_revision(prior_version, releases[prior_version])
    retained = corpus / "sets" / "php" / PACKAGE_KEY / prior_version / "sqlite"
    bootstrap = args.bootstrap_predecessor_sha256
    if bootstrap:
        if retained.exists() or not args.candidate_sha256 or args.version not in releases:
            raise RuntimeError("bootstrap requires a missing set and both published archive SHA-256 values")
        expected_prior = bootstrap
    else:
        expected_prior = retained_identity(retained, prior_version, prior_revision)
    if args.version in releases:
        tagged_revision = package.registry_revision(args.version, releases[args.version])
        if args.candidate_revision != tagged_revision:
            raise RuntimeError("requested candidate commit differs from its published tag")
    old_archive, old_checksum = package.read_distribution(prior_revision, expected_prior)
    new_archive, new_checksum = package.read_distribution(args.candidate_revision, args.candidate_sha256)
    predecessor = package.artifact(prior_version, old_checksum)
    candidate = package.artifact(args.version, new_checksum)
    output = args.out.resolve()
    with tempfile.TemporaryDirectory(prefix="sdk-rust-php-release-replay-") as temporary:
        stage = Path(temporary)
        old = package.install_consumer(stage / "predecessor", old_archive, prior_version, prior_revision)
        new = package.install_consumer(stage / "candidate", new_archive, args.version, args.candidate_revision)
        capture = stage / "capture"
        subprocess.run([
            sys.executable, "-I", "-S", "-B", str(HERE / "run.py"),
            "--image", "ghcr.io/durable-workflow/server@" + NATIVE_INDEX,
            "--php-image", args.php_image,
            "--first", str(old), "--second", str(new),
            "--contract", str(contract), "--out", str(capture),
            *([] if bootstrap else ["--retained", str(retained)]),
        ], check=True, timeout=300)
        if bootstrap:
            expected_files = [
                *(f"{family}.decisions.json" for family in policy["families"]),
                f"{REORDER}.expected.json",
            ]
            for filename in expected_files:
                if read_json(capture / "first" / filename) != read_json(capture / "second" / filename):
                    raise RuntimeError(f"the installed bootstrap pair disagrees on {filename}")
        output.mkdir(parents=True)
        write_json(output / "identity.json", {
            "candidate": candidate, "candidate_revision": args.candidate_revision,
            "predecessor": predecessor, "predecessor_revision": prior_revision,
            "corpus_revision": checkout, "native_version": NATIVE_VERSION, "native_index": NATIVE_INDEX,
            "retained_manifest_sha256": None if bootstrap else digest(retained / "manifest.json"),
        })
        retain_capture(capture / "second", output / "set", policy, candidate, args.candidate_revision, predecessor)
        if bootstrap:
            retain_capture(capture / "first", output / "bootstrap", policy, predecessor, prior_revision, None)
        for direction in ("first", "second"):
            receipts = output / "receipts" / direction
            receipts.mkdir(parents=True)
            for file in (capture / direction).glob("*.receipt.json"):
                shutil.copyfile(file, receipts / file.name)


if __name__ == "__main__":
    main()
