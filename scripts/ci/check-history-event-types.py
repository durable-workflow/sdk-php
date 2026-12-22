#!/usr/bin/env python3
"""Compare the SDK's list of history event types with the Server's (durable-workflow/.github#896).

CI checks the Server's published schemas out into .server-protocol first.
"""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/history-event-types.json"
SCHEMA = ROOT / ".server-protocol/resources/platform-protocol-specs/history-event-payloads.schema.json"


def main() -> int:
    server = json.loads(SCHEMA.read_text())["$defs"]["historyEventType"]["enum"]
    ours = json.loads(FIXTURE.read_text())
    listed = ours["read"] + ours["skipped"]
    missing = sorted(set(server) - set(listed))
    unknown = sorted(set(listed) - set(server))
    repeated = sorted({kind for kind in listed if listed.count(kind) > 1})
    for problem, kinds in (("The Server records, and this list lacks", missing),
                           ("The Server doesn't record", unknown), ("Listed twice", repeated)):
        if kinds:
            print(f"{problem}: {', '.join(kinds)}", file=sys.stderr)
    if missing or unknown or repeated:
        print("Decide for each type whether replay must read it, then update tests/fixtures/history-event-types.json. "
              "HistoryEventTypesTest checks that a skipped type changes no command.", file=sys.stderr)
        return 1
    print(f"All {len(server)} event types are listed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
