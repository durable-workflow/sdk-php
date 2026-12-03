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

Both package versions produce the six cases, and both complete decision
records must match the retained predecessor. Each consumer replays the
other package's export offline and replaces the other package's live
worker after the recorded condition-wait checkpoint. The original run
identity and history prefix persist through the handoff. Workers use the
fixed container paths `/app/fixture` and `/app/consumer`, so retained
failure traces are independent of the host checkout. The reorder
control feeds the second recorded activity result at the first result
boundary in the live fixture and at the matching recorded position in
the offline export. Both report the same portable shape mismatch.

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
