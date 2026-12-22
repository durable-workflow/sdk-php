#!/usr/bin/env bash
# Keep one issue open while a nightly connected lane fails (sdk-php#786).
# Needs GH_TOKEN, GITHUB_REPOSITORY, RUN_URL and RESULTS ("lane=result, ...").
set -euo pipefail

title='A nightly connected lane fails'
issue="$(gh issue list --repo "$GITHUB_REPOSITORY" --state open --limit 200 --json number,title \
    | jq -r --arg title "$title" '[.[] | select(.title == $title) | .number] | min // empty')"

failed="$(tr ',' '\n' <<< "$RESULTS" | sed 's/^ *//; s/ *$//' | grep -v '=success$' || true)"
if [[ -z "$failed" ]]; then
    if [[ -n "$issue" ]]; then
        gh issue close "$issue" --repo "$GITHUB_REPOSITORY" --comment "All connected lanes passed: $RUN_URL"
    fi
    exit 0
fi

body="The nightly run of CI's connected lanes failed. They run the SDK against the published Server pinned in \`ci.yml\`.

$(sed 's/^\(.*\)=\(.*\)$/- \1: \2/' <<< "$failed")

Latest failing run: $RUN_URL

The next nightly run updates this issue, and closes it when every lane passes."
if [[ -z "$issue" ]]; then
    gh issue create --repo "$GITHUB_REPOSITORY" --title "$title" --body "$body"
else
    gh issue edit "$issue" --repo "$GITHUB_REPOSITORY" --body "$body"
    gh issue comment "$issue" --repo "$GITHUB_REPOSITORY" --body "Still failing: $RUN_URL"
fi
