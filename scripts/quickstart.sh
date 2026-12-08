#!/usr/bin/env bash
# Run the README quickstart exactly as written. The commands are not copied here:
# they are extracted from README.md, from the shell blocks that follow a marker
# comment, so the README cannot drift from what this script (and the CI job that
# runs it) executes.
#
#   <!-- quickstart: terminal -->  the block's last command is the one the reader
#                                  leaves running in its own terminal: it runs in the
#                                  background, and the script waits until the
#                                  broker it started answers on its --admin /readyz
#   <!-- quickstart: run -->       every command runs in order and must succeed
#                                  (a trailing & runs in the background, as typed)
#   <!-- quickstart: stop -->      everything started so far is stopped (the
#                                  README tells the reader to stop it)
#
#   scripts/quickstart.sh [-dir checkout] [-report file]
#
# Kafka's command-line tools must be on PATH or in $KAFKA_HOME/bin (fetch them with
# scripts/fetch-kafka.sh). On Windows the README's kafka-*.sh commands are run by
# Kafka's own Windows launchers (bin/windows/*.bat), and QUICKSTART_PORT_OFFSET
# moves every 127.0.0.1 port in the commands (the development laptop keeps 9092 and
# 9093 for other things). Everything is printed as it runs. The script stops only
# processes it started, and removes only the data directories it created.
set -euo pipefail
. "$(dirname "$0")/env.sh"
DIR="$REPO_ROOT"; REPORT=""
while [ $# -gt 0 ]; do
  case "$1" in
    -dir) DIR="$(cd "$2" && pwd)"; shift 2 ;;
    -report) REPORT="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"; shift 2 ;;
    *) echo "usage: $0 [-dir checkout] [-report file]" >&2; exit 2 ;;
  esac
done
OFFSET="${QUICKSTART_PORT_OFFSET:-0}"
PY="$(command -v python3 || command -v python)"
WORK="$HEARTWOOD_DATA/runs/quickstart"
mkdir -p "$WORK"
SCRIPT="$WORK/quickstart-generated.sh"
WINDOWS=0; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) WINDOWS=1 ;; esac

"$PY" - "$DIR/README.md" "$SCRIPT" "$OFFSET" "$WINDOWS" "$WORK/extracted.json" <<'EOF'
import json, re, shlex, sys
readme, out, offset, windows, summary = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4] == "1", sys.argv[5]
text = open(readme, encoding="utf-8").read()
marker = re.compile(r"<!-- quickstart: (\w+) -->\s*\n(?:```sh\n(.*?)```)?", re.S)

def ports(line):
    return re.sub(r"127\.0\.0\.1:(\d+)", lambda m: f"127.0.0.1:{int(m.group(1)) + offset}", line)

steps, tools = [], set()
for m in marker.finditer(text):
    mode, body = m.group(1), m.group(2)
    if mode not in ("terminal", "run", "stop"):
        sys.exit(f"quickstart: unknown marker {mode!r}")
    if mode == "stop":
        steps.append(("stop", []))
        continue
    if body is None:
        sys.exit(f"quickstart: marker {mode!r} is not followed by a ```sh block")
    # Join continuation lines; drop blank lines and comments.
    lines = [l.strip() for l in body.replace("\\\n", " ").split("\n")]
    lines = [re.sub(r"\s+", " ", l) for l in lines if l and not l.startswith("#")]
    for l in lines:
        tools.update(re.findall(r"\b(kafka-[a-z-]+\.sh)\b", l))
    steps.append((mode, lines))

if not any(lines for _, lines in steps):
    sys.exit("quickstart: no marked commands found in " + readme)

sh = ["set -euo pipefail"]
if windows:
    # Kafka's Windows launchers in place of the Unix ones the README names.
    for t in sorted(tools):
        sh.append(f'{t}() {{ "$KAFKA_HOME/bin/windows/{t[:-3]}.bat" "$@"; }}')
sh.append('qs_stop() { local p; for p in $(jobs -p); do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }')
sh.append("trap qs_stop EXIT")
sh.append('qs_ready() { local i; for i in $(seq 1 120); do ./heartwood probe "http://$1/readyz" >/dev/null 2>&1 && return 0; sleep 1; done; echo "quickstart: $1 not ready after 120s" >&2; return 1; }')
count = 0
for mode, lines in steps:
    if mode == "stop":
        sh.append('echo "--- quickstart: stopping everything started so far"')
        sh.append("qs_stop")
        continue
    sh.append(f'echo "--- quickstart: {mode} block"')
    for i, l in enumerate(lines):
        l = ports(l)
        count += 1
        sh.append("echo " + shlex.quote("$ " + l))
        if mode == "terminal" and i == len(lines) - 1:
            sh.append(l + " &")
            for addr in re.findall(r"--admin (\S+)", l):
                sh.append(f"qs_ready {addr}")
        else:
            sh.append(l)
sh.append('echo "--- quickstart: every command succeeded"')
open(out, "w", encoding="utf-8", newline="\n").write("\n".join(sh) + "\n")
json.dump({"blocks": sum(1 for m, _ in steps if m != "stop"), "commands": count,
           "kafka_tools": sorted(tools), "port_offset": offset,
           "kafka_launchers": "bin/windows/*.bat" if windows else "bin/*.sh"},
          open(summary, "w"), indent=2)
EOF

echo "quickstart: commands extracted from README.md into $SCRIPT"
# Kafka's Windows launchers fail ("The input line is too long") when the Kafka
# directory's path is long, so a shorter copy can be named here.
if [ -n "${QUICKSTART_KAFKA_HOME:-}" ]; then export KAFKA_HOME="$QUICKSTART_KAFKA_HOME"; fi
if [ "$WINDOWS" = 0 ] && ! command -v kafka-topics.sh >/dev/null; then
  export PATH="$KAFKA_HOME/bin:$PATH"
fi

# The README writes its data next to the binary; refuse to touch directories that
# were there before, and remove the ones this run created.
DATADIRS="heartwood-data data-1 data-2 data-3"
for d in $DATADIRS; do
  if [ -e "$DIR/$d" ]; then echo "quickstart: $DIR/$d already exists; move it away first" >&2; exit 1; fi
done
cleanup() { for d in $DATADIRS; do rm -rf "${DIR:?}/$d"; done; }
trap cleanup EXIT

start=$(date +%s)
status=0
(cd "$DIR" && bash "$SCRIPT") || status=$?
secs=$(( $(date +%s) - start ))
echo "quickstart: exit $status after ${secs}s"
if [ -n "$REPORT" ]; then
  ok=false; [ "$status" = 0 ] && ok=true
  # Run from the checkout under test: the meta block records its commit.
  (cd "$DIR" && "$PY" "$REPO_ROOT/scripts/report.py" "$REPORT" "scripts/quickstart.sh" \
    extracted="$WORK/extracted.json" passed:="$ok" seconds:="$secs" \
    "meta.kafka_tools=Apache Kafka $KAFKA_VERSION" "meta.java=$(java -version 2>&1 | head -1)")
fi
exit "$status"
