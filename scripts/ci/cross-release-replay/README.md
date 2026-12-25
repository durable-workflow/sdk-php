# PHP SDK cross-release replay

The required `package-smoke` job qualifies stable release PRs that change
`extra.durable-workflow.product-train`. The existing Target branch
qualification check requires that job to succeed. After merge, dispatch
CI on `main` with `cross_release_replay=true` to qualify the exact commit
selected for the tag. The release owner verifies the approved run and its
archive fingerprint before handing off the tag.

The gate verifies the installed predecessor against the Packagist source and
dist references, the corresponding Git tag and the archive SHA-256 in the
retained [shared corpus](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay).
Packagist can leave the dist shasum empty. The pinned digest is the SHA-256
of the commit ZIP served by its dist URL. Composer installs the checked
bytes into fresh consumers with plugins and scripts disabled. The gate
checks the release ref and local archive identity in the Composer lock and
installed metadata.

The gate then walks through an upgrade, with one Server database:

1. The predecessor runs on the Server release it was published with and
   leaves one run open for each of the six cases. One more run gets its
   signal while no worker is running.
2. The Server becomes the release that this SDK needs. The candidate replays
   every export offline, and its worker ends every run.
3. The candidate leaves its own six runs open and a restarted candidate
   worker ends them. These are the set for the next release. If both SDK
   releases need the same Server, the predecessor's worker ends them instead.
   Otherwise it can't, because the newer Server refuses it.

The commands of every run and its end must match the retained predecessor.
Options aren't compared, because an open step keeps its recorded ones.
`tests/CommandDefaultsTest.php` holds what a step without options sends.
The run ID and the history before the restart must stay the same.
`NATIVE_VERSION` and `PREVIOUS_NATIVE_VERSION` in `qualify.py` name the two
Server releases. After an SDK release, set the previous one to the current one.

If a pull request changes this gate but not the SDK's version, the retained
release runs against itself (`--reference`). The corpus keeps only the newest
release, so there is no earlier one to upgrade from.

The reorder control feeds the second recorded activity result at the first
result boundary, in a live run and in the offline export. Both must report
the same shape mismatch. Workers use the fixed container paths `/app/fixture`
and `/app/consumer`, so failure traces don't depend on the host checkout.

To reproduce the gate, use Linux with Docker, Python 3.11+, Composer and
the inspected image ID of the PHP 8.3 CI runtime. Use an isolated workspace
and the pinned shared corpus commit in `.github/workflows/ci.yml`.

```sh
python3 -I -S -B scripts/ci/cross-release-replay/qualify.py \
  --corpus "$CORPUS/conformance/cross-release-replay" \
  --corpus-revision "$CORPUS_REVISION" \
  --php-image "$PHP_IMAGE_ID" \
  --version "$VERSION" --candidate-revision "$TAG_COMMIT" \
  --out "$REPLAY_EVIDENCE"
```

Once Packagist publishes the tag, run the same command with
`--candidate-sha256` set to the archive SHA-256 from the approved
exact-commit `identity.json`. The recheck binds the registry references
and confirms that the published bytes match the approved distribution.
Submit the qualified `set/` to the shared corpus at
`sets/php/durable-workflow-sdk/<registry-version>/sqlite/`. Advance the
workflow's corpus pin after the set merges so the next release finds its
predecessor.
