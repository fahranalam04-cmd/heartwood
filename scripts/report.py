#!/usr/bin/env python3
"""Write a report under reports/ with the same `meta` block as every other report.

    scripts/report.py OUT COMMAND [ARG ...]

Each ARG is one of
    key=file.json     the parsed contents of file.json under `key`
    key:=JSON         a JSON literal under `key`
    meta.key=text     an extra string in the meta block (a tool version, say)

The meta block records the command, the time, the commit and whether the tree was
dirty, the Go version, the machine description from scripts/env.sh and, in CI, the
run id and commit. Paths are not recorded, so no home directory ends up in a report.
"""
import datetime
import json
import os
import platform
import subprocess
import sys


def run(*cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def main(argv):
    if len(argv) < 3:
        sys.exit(__doc__)
    out, command = argv[1], argv[2]
    meta = {
        "command": command,
        "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": run("git", "rev-parse", "HEAD"),
        "git_dirty": run("git", "status", "--porcelain") != "",
        "go": run("go", "env", "GOVERSION"),
        "machine": os.environ.get("HEARTWOOD_MACHINE", ""),
        "cpus": os.cpu_count(),
        "os": f"{platform.system().lower()}/{platform.machine().lower()}",
        "ci_run": os.environ.get("GITHUB_RUN_ID", ""),
        "ci_sha": os.environ.get("GITHUB_SHA", ""),
        "written_by": "scripts/report.py",
    }
    doc = {"meta": meta}
    for arg in argv[3:]:
        if arg.startswith("meta.") and "=" in arg:
            k, v = arg[5:].split("=", 1)
            meta[k] = v
        elif ":=" in arg:
            k, v = arg.split(":=", 1)
            doc[k] = json.loads(v)
        elif "=" in arg:
            k, path = arg.split("=", 1)
            with open(path, encoding="utf-8") as f:
                doc[k] = json.load(f)
        else:
            sys.exit(f"report.py: cannot parse argument {arg!r}")
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(doc, f, indent=2, sort_keys=False)
        f.write("\n")
    print(f"report written: {out}")


if __name__ == "__main__":
    main(sys.argv)
