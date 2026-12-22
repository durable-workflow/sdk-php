#!/usr/bin/env bash
# Keep one issue open while a nightly connected lane fails (sdk-php#786).
# Needs GH_TOKEN and GITHUB_REPOSITORY.
set -euo pipefail

title='A nightly connected lane fails'
issue="$(gh issue list --repo "$GITHUB_REPOSITORY" --state open --limit 200 --json number,title \
    | jq -r --arg title "$title" '[.[] | select(.title == $title) | .number] | min // empty')"

# The night's run: the newest one CI started by schedule in the last 12 hours.
run="$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/ci.yml/runs?event=schedule&branch=main&per_page=1" \
    | jq -c '[.workflow_runs[] | select((.created_at | fromdateiso8601) > now - 43200)] | first // {}')"
run_id="$(jq -r '.id // empty' <<< "$run")"
run_url="$(jq -r --arg none "https://github.com/$GITHUB_REPOSITORY/actions/workflows/ci.yml" '.html_url // $none' <<< "$run")"
result="$(jq -r '.conclusion // .status // "never started"' <<< "$run")"

failed=""
if [[ "$result" != success ]]; then
    if [[ -n "$run_id" ]]; then
        failed="$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run_id/jobs?per_page=100" \
            | jq -r '.jobs[] | select(.conclusion != "success" and .conclusion != "skipped") | "- \(.name): \(.conclusion // .status)"')"
    fi
    failed="${failed:-- The nightly run itself: $result}"
fi
if [[ -z "$failed" ]]; then
    if [[ -n "$issue" ]]; then
        gh issue close "$issue" --repo "$GITHUB_REPOSITORY" --comment "All connected lanes passed: $run_url"
    fi
    exit 0
fi

body="The nightly run of CI's connected lanes failed. They run the SDK against the published Server pinned in \`ci.yml\`.

$failed

Latest failing run: $run_url

The next nightly run updates this issue, and closes it when every lane passes."
if [[ -z "$issue" ]]; then
    gh issue create --repo "$GITHUB_REPOSITORY" --title "$title" --body "$body"
else
    gh issue edit "$issue" --repo "$GITHUB_REPOSITORY" --body "$body"
    gh issue comment "$issue" --repo "$GITHUB_REPOSITORY" --body "Still failing: $run_url"
fi
