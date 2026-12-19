#!/usr/bin/env python3
"""Weekly canary for the newest Laravel and Symfony releases.

`.github/workflows/framework-canary.yml` runs this script in two steps:

  resolve  reads the supported framework ranges from composer.json and the
           published releases from Packagist, and writes the test matrix
           (no write access, and no package code);
  report   reads each cell's job result for this run, then keeps one tracking
           issue and one example lock bump branch current (needs
           `contents: write`, `issues: write` and `actions: read`, and runs no
           package code).

Each supported framework major is tested at its newest stable release. The
next development branch of each framework is tested too, as an early warning.
Actions in this repository cannot open pull requests, so `report` pushes the
example's lock bump branch and links its compare page from the tracking issue.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSER = 'composer.json'
COMPOSER_JSON = Path(COMPOSER)
EXAMPLE = Path('examples/laravel-http')
EXAMPLE_COMPOSER_JSON = EXAMPLE / COMPOSER
EXAMPLE_FILES = (EXAMPLE_COMPOSER_JSON, EXAMPLE / 'composer.lock')
LARAVEL = 'laravel/framework'
NOT_RUN = 'not run'
ISSUE_TITLE = 'PHP framework canary: a framework release needs attention'
ISSUE_LABEL = 'agent:general'
BRANCH_PREFIX = 'automation/example-laravel-'
EXAMPLE_JOB = 'Laravel HTTP example'
STATE_MARKER = re.compile(r'<!-- framework-canary: (\S+) -->')
STABLE = re.compile(r'v?(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)')
DEV_BRANCH = re.compile(r'(0|[1-9]\d*)\.(0|[1-9]\d*)\.x-dev')
FLOOR = re.compile(r'\^(0|[1-9]\d*)\.(0|[1-9]\d*)(?:\.(0|[1-9]\d*))?')
FRAMEWORKS = {
    # composer.json key: (display name, package, console package, next development branch)
    'laravel': ('Laravel', LARAVEL, None, 'dev-master'),
    'symfony': ('Symfony', 'symfony/framework-bundle', 'symfony/console', None),
}
OUTCOMES = {'success', 'failure', 'cancelled', 'skipped'}


class CanaryError(Exception):
    pass


def numeric(value: str) -> tuple[int, int, int]:
    match = STABLE.fullmatch(value)
    if not match:
        raise CanaryError(f'not a stable release: {value!r}')
    return tuple(int(part) for part in match.groups())


def plain(value: str) -> str:
    return '.'.join(str(part) for part in numeric(value))


def floors(constraint: str) -> list[tuple[int, int, int]]:
    """The minimum of each `^X.Y[.Z]` range, one per supported major."""
    ranges = [part.strip() for part in constraint.split('|') if part.strip()]
    result = []
    for part in ranges:
        match = FLOOR.fullmatch(part)
        if not match:
            raise CanaryError(f'unsupported framework range {part!r} in {COMPOSER_JSON}')
        result.append((int(match.group(1)), int(match.group(2)), int(match.group(3) or 0)))
    if len({floor[0] for floor in result}) != len(result):
        raise CanaryError(f'{COMPOSER_JSON} names one framework major twice: {constraint!r}')
    return sorted(result)


def fetch_versions(package: str, dev: bool = False) -> list[str]:
    suffix = '~dev' if dev else ''
    request = urllib.request.Request(
        f'https://repo.packagist.org/p2/{package}{suffix}.json',
        headers={'User-Agent': 'durable-workflow-sdk-php-framework-canary (github.com/durable-workflow/sdk-php)'},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        document = json.load(response)
    # Every entry of the minified format repeats its version.
    return [entry['version'] for entry in document['packages'][package]]


def newest_in_major(versions: list[str], floor: tuple[int, int, int]) -> str | None:
    candidates = [numeric(value) for value in versions
                  if STABLE.fullmatch(value) and numeric(value)[0] == floor[0] and numeric(value) >= floor]
    return '.'.join(map(str, max(candidates))) if candidates else None


def newest_dev_branch(versions: list[str]) -> str:
    branches = [(int(match.group(1)), int(match.group(2)), value)
                for value in versions if (match := DEV_BRANCH.fullmatch(value))]
    if not branches:
        raise CanaryError('Packagist lists no X.Y.x-dev branch')
    return max(branches)[2]


def supported_ranges() -> dict[str, str]:
    composer = json.loads((ROOT / COMPOSER_JSON).read_text())
    ranges = composer['extra']['durable-workflow']['frameworks']
    if set(ranges) != set(FRAMEWORKS):
        raise CanaryError(f'{COMPOSER_JSON} supports {sorted(ranges)}; the canary knows {sorted(FRAMEWORKS)}')
    return ranges


def example_pin() -> str:
    composer = json.loads((ROOT / EXAMPLE_COMPOSER_JSON).read_text())
    return plain(composer['require'][LARAVEL])


def stable_cell(key: str, floor: tuple[int, int, int], versions: list[str]) -> dict:
    name, package, console, _ = FRAMEWORKS[key]
    newest = newest_in_major(versions, floor)
    if newest is None:
        raise CanaryError(f'Packagist has no {package} release at or above {".".join(map(str, floor))}')
    major = f'{floor[0]}.{floor[1]}' if console and floor[1] else str(floor[0])
    return {
        'label': f'{name} {major} ({newest})',
        'framework': key,
        'major': str(floor[0]),
        'package': f'{package}:{newest}',
        'console': f'{console}:^{floor[0]}.{floor[1]}' if console else '',
        'version': newest,
        'next': False,
    }


def next_cell(key: str, dev_versions: list[str]) -> dict:
    name, package, console, next_branch = FRAMEWORKS[key]
    branch = next_branch or newest_dev_branch(dev_versions)
    return {
        'label': f'{name} next ({branch})',
        'framework': key,
        'major': '',
        'package': f'{package}:{branch}',
        'console': f'{console}:{branch}' if console else '',
        'version': branch,
        'next': True,
    }


def unsupported_releases(key: str, supported: list[tuple[int, int, int]], versions: list[str]) -> list[str]:
    """The newest release of each published major above the supported ranges."""
    package = FRAMEWORKS[key][1]
    majors = sorted({numeric(value)[0] for value in versions if STABLE.fullmatch(value)})
    return [f'{package} {newest_in_major(versions, (major, 0, 0))}'
            for major in majors if major > supported[-1][0]]


def build_matrix(ranges: dict[str, str], stable: dict[str, list[str]], dev: dict[str, list[str]]) -> dict:
    cells, unsupported = [], []
    for key in FRAMEWORKS:
        supported = floors(ranges[key])
        cells.extend(stable_cell(key, floor, stable[key]) for floor in supported)
        cells.append(next_cell(key, dev[key]))
        unsupported.extend(unsupported_releases(key, supported, stable[key]))
    return {'cells': cells, 'unsupported': unsupported}


def write_outputs(values: dict[str, str]) -> None:
    lines = ''.join(f'{key}={value}\n' for key, value in values.items())
    sys.stdout.write(lines)
    if output := os.environ.get('GITHUB_OUTPUT'):
        with open(output, 'a', encoding='utf-8') as handle:
            handle.write(lines)


def resolve(_arguments: argparse.Namespace) -> None:
    ranges = supported_ranges()
    stable = {key: fetch_versions(package) for key, (_, package, _, _) in FRAMEWORKS.items()}
    dev = {key: fetch_versions(package, dev=True) for key, (_, package, _, _) in FRAMEWORKS.items()}
    result = build_matrix(ranges, stable, dev)
    pinned = example_pin()
    latest = newest_in_major(stable['laravel'], numeric(pinned)) or pinned
    write_outputs({
        'matrix': json.dumps({'include': result['cells']}, separators=(',', ':')),
        'unsupported': json.dumps(result['unsupported'], separators=(',', ':')),
        'example_pinned': pinned,
        'example_latest': latest,
        'example_newer': str(numeric(latest) > numeric(pinned)).lower(),
    })


def gh(*arguments: str, capture: bool = True) -> str:
    result = subprocess.run(['gh', *arguments], check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout if capture else ''


def git(*arguments: str) -> str:
    return subprocess.run(['git', *arguments], check=True, text=True, stdout=subprocess.PIPE, cwd=ROOT).stdout


def job_results(repository: str) -> dict[str, str]:
    """Each job's conclusion in this run attempt, by job name."""
    path = (f"repos/{repository}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
            f"/attempts/{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}/jobs?per_page=100")
    pages = gh('api', '--paginate', path, '--jq', '.jobs[] | [.name, (.conclusion // "")] | @tsv')
    return {name: conclusion for name, _, conclusion in
            (line.partition('\t') for line in pages.splitlines() if '\t' in line)}


def branch_name(version: str) -> str:
    return BRANCH_PREFIX + plain(version)


def push_bump_branch(latest: str) -> str:
    """Push the prepared example lock once. Never rewrite it: people may add fixes there."""
    branch = branch_name(latest)
    exists = subprocess.run(['git', 'ls-remote', '--exit-code', '--heads', 'origin', branch],
                            cwd=ROOT, stdout=subprocess.DEVNULL).returncode == 0
    if exists:
        return branch
    if json.loads((ROOT / EXAMPLE_COMPOSER_JSON).read_text())['require'][LARAVEL] != latest:
        raise CanaryError(f'the prepared example does not pin laravel/framework {latest}')
    git('add', '--', *map(str, EXAMPLE_FILES))
    git('-c', 'user.name=Richard McDaniel', '-c', 'user.email=1130888+rmcdaniel@users.noreply.github.com',
        'commit', '--quiet', '-m', f'Update the Laravel HTTP example to Laravel {latest}',
        '-m', f'Moves the example\'s exact laravel/framework pin and its lock to {latest}. The lock was '
              'updated without installing packages or running their scripts. Prepared by the scheduled '
              'PHP framework canary.')
    git('push', 'origin', f'HEAD:refs/heads/{branch}')
    return branch


def result_rows(cells: list[dict], results: dict[str, str], example: dict) -> list[str]:
    rows = []
    for cell in cells:
        kind = 'early warning' if cell['next'] else 'supported'
        rows.append(f"| {cell['label']} | {kind} | `{results.get(cell['label']) or NOT_RUN}` |")
    tested = example['latest'] if example['newer'] else example['pinned']
    rows.append(f"| {EXAMPLE_JOB} (Laravel {tested}) | example | `{results.get(EXAMPLE_JOB) or NOT_RUN}` |")
    return rows


def cell_actions(cells: list[dict], results: dict[str, str]) -> list[str]:
    actions = []
    for cell in cells:
        if results.get(cell['label']) in {'success', None}:
            continue
        if cell['next']:
            actions.append(f"The bridge fails against `{cell['package']}`, the next development branch. "
                           'Read the job log and adapt the bridge before that release ships.')
        else:
            actions.append(f"The bridge fails on `{cell['package']}`, a supported release. Read the job log, "
                           'fix the bridge, and release a patch.')
    return actions


def example_actions(example: dict, result: str, branch: str | None, compare_url: str | None) -> list[str]:
    if not example['newer']:
        if result in {'success', NOT_RUN}:
            return []
        return [f"The example fails with its committed lock (Laravel {example['pinned']}). "
                'Read the job log and fix it.']
    if not branch:
        return [f"The example pins `{LARAVEL}` {example['pinned']}; {example['latest']} is published. "
                'This run did not prepare a bump branch, so rerun the canary.']
    verb = 'Open' if result == 'success' else 'Fix the example on'
    return [f"{verb} a pull request from [`{branch}`]({compare_url}). It moves the example's exact "
            f"`{LARAVEL}` pin from {example['pinned']} to {example['latest']} with its lock. Merge once CI "
            'passes.']


def issue_body(*, cells: list[dict], results: dict[str, str], unsupported: list[str], example: dict,
               run_url: str, branch: str | None, compare_url: str | None, state: str) -> str:
    actions = cell_actions(cells, results)
    actions += [f'`{release}` is published but outside the supported ranges in `composer.json` '
                '(`extra.durable-workflow.frameworks`). Qualify it, then widen the range and the CI '
                'matrix, and for Laravel the bridge\'s admission gate.' for release in unsupported]
    actions += example_actions(example, results.get(EXAMPLE_JOB) or NOT_RUN, branch, compare_url)
    return (
        'The weekly PHP framework canary installs the newest release of each supported Laravel and Symfony '
        'major, and each framework\'s next development branch, then runs the bridge tests and the Laravel '
        'HTTP example.\n\n'
        '| Cell | Kind | Result |\n| --- | --- | --- |\n' + '\n'.join(result_rows(cells, results, example)) + '\n\n'
        '**Next actions:**\n\n' + '\n'.join(f'- {action}' for action in actions) + '\n\n'
        'This issue is complete when every cell passes, the example pins the newest release of its Laravel '
        'major, and no newer framework major is outside the supported ranges. The canary closes it then.\n\n'
        f'Latest run: {run_url}\n\n'
        f'<!-- framework-canary: {state} -->\n'
    )


def tracking_issue(repository: str) -> dict | None:
    issues = json.loads(gh('issue', 'list', '--repo', repository, '--state', 'open', '--limit', '100',
                           '--search', f'"{ISSUE_TITLE}" in:title', '--json', 'number,title,body'))
    matching = sorted((issue for issue in issues if issue['title'] == ISSUE_TITLE),
                      key=lambda issue: issue['number'])
    return matching[0] if matching else None


def open_problems(cells: list[dict], results: dict[str, str], unsupported: list[str], example: dict) -> list[str]:
    """A stable summary of everything that keeps the tracking issue open."""
    problems = [f"{cell['version']}={results.get(cell['label'], '')}" for cell in cells
                if results.get(cell['label']) != 'success']
    problems += [f'unsupported={release.split()[-1]}' for release in unsupported]
    if example['newer']:
        problems.append(f"example={example['latest']}")
    if results.get(EXAMPLE_JOB, '') != 'success':
        problems.append(f"example-result={results.get(EXAMPLE_JOB, '')}")
    return sorted(problems)


def prepare_branch(repository: str, example: dict, example_result: str) -> tuple[str | None, str | None]:
    if not example['newer'] or example_result not in {'success', 'failure'}:
        return None, None
    try:
        branch = push_bump_branch(example['latest'])
    except (subprocess.CalledProcessError, CanaryError) as error:
        print(f'::warning::could not prepare the bump branch: {error}', file=sys.stderr)
        return None, None
    return branch, f"{os.environ['GITHUB_SERVER_URL']}/{repository}/compare/main...{branch}?expand=1"


def report(arguments: argparse.Namespace) -> None:
    repository = os.environ['GITHUB_REPOSITORY']
    run_url = f"{os.environ['GITHUB_SERVER_URL']}/{repository}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    cells = json.loads(arguments.matrix)['include']
    unsupported = json.loads(arguments.unsupported)
    example = {'pinned': plain(arguments.example_pinned), 'latest': plain(arguments.example_latest)}
    example['newer'] = numeric(example['latest']) > numeric(example['pinned'])
    results = job_results(repository)
    for label in [cell['label'] for cell in cells] + [EXAMPLE_JOB]:
        if results.get(label, '') not in OUTCOMES | {''}:
            raise CanaryError(f'unexpected job conclusion {results[label]!r} for {label}')

    branch, compare_url = prepare_branch(repository, example, results.get(EXAMPLE_JOB, ''))

    problems = open_problems(cells, results, unsupported, example)
    issue = tracking_issue(repository)
    if not problems:
        if issue:
            gh('issue', 'close', str(issue['number']), '--repo', repository, '--comment',
               f'Every cell passes and the example pins the newest Laravel {example["pinned"]}. {run_url}',
               capture=False)
        print('every framework cell passes and the example lock is current')
        return

    state = ','.join(problems).replace(' ', '')
    body = issue_body(cells=cells, results=results, unsupported=unsupported, example=example, run_url=run_url,
                      branch=branch, compare_url=compare_url, state=state)
    if issue is None:
        gh('issue', 'create', '--repo', repository, '--title', ISSUE_TITLE, '--body', body,
           '--label', ISSUE_LABEL, capture=False)
        return
    previous = STATE_MARKER.search(issue['body'] or '')
    gh('issue', 'edit', str(issue['number']), '--repo', repository, '--body', body, capture=False)
    # Editing a description notifies nobody, so a changed result also comments.
    if previous is None or previous.group(1) != state:
        gh('issue', 'comment', str(issue['number']), '--repo', repository, '--body',
           f'Framework canary changed: `{state}`. {run_url}', capture=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('resolve').set_defaults(handler=resolve)
    report_parser = commands.add_parser('report')
    for name in ('matrix', 'unsupported', 'example-pinned', 'example-latest'):
        report_parser.add_argument(f'--{name}', required=True)
    report_parser.set_defaults(handler=report)
    arguments = parser.parse_args()
    try:
        arguments.handler(arguments)
    except CanaryError as error:
        print(f'framework canary: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
