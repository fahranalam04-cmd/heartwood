#!/usr/bin/env python3
"""Remove machine-local paths from the `command` lines of committed reports.

Reports written before matrix/runner/paths.go existed recorded the command line as
it was typed, absolute paths included. This script rewrites only those lines, as
text, so that nothing else in a report changes by a byte:

    <any home directory>/projects/heartwood/...      ->  $REPO/...
    /home/runner/work/heartwood/heartwood/...        ->  $REPO/...   (GitHub's runner)
    <drive>:/tools/heartwood-data/...                ->  $HEARTWOOD_DATA/...
    whatever is left of a home directory             ->  ~

Each line it changes gets a sibling key, `command_paths_normalised_by`, naming this
script, so a reader can tell a normalised command from one recorded that way. The
harnesses now do the same replacement when they write a report, and scripts/test.sh
fails if a home directory path is found anywhere in the tree.

    scripts/normalise-reports.py            rewrite reports/*.json in place
    scripts/normalise-reports.py --check    exit 1 if any report would change
"""
import pathlib
import re
import sys

HOME = r"(?:[A-Za-z]:[\\/]+Users[\\/]+|/[a-z]/Users/|/home/|/Users/)[^\\/\s\"']+"
RULES = [
    (re.compile(HOME + r"[\\/]+projects[\\/]+heartwood(?=[\\/])", re.I), "$REPO"),
    (re.compile(r"/home/runner/work/heartwood/heartwood(?=/)"), "$REPO"),
    (re.compile(r"[A-Za-z]:[\\/]+tools[\\/]+heartwood-data(?=[\\/])", re.I), "$HEARTWOOD_DATA"),
    (re.compile(HOME, re.I), "~"),
]
COMMAND = re.compile(r'^(\s*)"command": "(.*)"(,?)\s*$')
STAMP = '"command_paths_normalised_by": "scripts/normalise-reports.py",'


def normalise(text):
    out, changed = [], 0
    lines = text.split("\n")
    for i, line in enumerate(lines):
        m = COMMAND.match(line)
        if m:
            value = m.group(2)
            for pattern, with_ in RULES:
                value = pattern.sub(lambda _m, w=with_: w, value)
            if value != m.group(2):
                changed += 1
                if i == 0 or STAMP not in lines[i - 1]:
                    out.append(m.group(1) + STAMP)
                line = f'{m.group(1)}"command": "{value}"{m.group(3)}'
        out.append(line)
    return "\n".join(out), changed


def main():
    root = pathlib.Path(__file__).resolve().parent.parent
    check = "--check" in sys.argv
    stale = 0
    for path in sorted((root / "reports").glob("*.json")):
        text = path.read_text(encoding="utf-8")
        new, changed = normalise(text)
        if changed:
            stale += 1
            print(f"{path.name}: {changed} command line(s) {'would be' if check else ''} normalised")
            if not check:
                path.write_text(new, encoding="utf-8", newline="\n")
    if check and stale:
        sys.exit(1)
    if not stale:
        print("reports: no machine-local paths in command lines")


if __name__ == "__main__":
    main()
