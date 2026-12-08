#!/usr/bin/env bash
# Turn one run of the k8s-stall workflow into a committed report (BUILD_NOTES 26):
# download its artifact with gh, unpack the evidence under $HEARTWOOD_DATA, summarise
# it (scripts/k8s-stall-evidence.py) and write reports/kubernetes-stall-PHASE-RUN.json
# with the run's own CI report inside.
#
#   scripts/k8s-stall-report.sh RUN_ID before|after MAIN_COMMIT
#
# MAIN_COMMIT is the commit on main whose broker the run tested: the k8s-stall branch
# only adds a commit that lets a push start the workflow, so its own commit ids do not
# outlive the branch.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
RUN="$1"; PHASE="$2"; BUILD="$3"
git cat-file -e "$BUILD^{commit}"
case "$PHASE" in before|after) ;; *) echo "phase must be before or after" >&2; exit 2;; esac
PY="$(command -v python3 || command -v python)"
DIR="$HEARTWOOD_DATA/k8s-stall/$RUN"
if [ ! -d "$DIR/ev/evidence" ]; then
  rm -rf "$DIR"; mkdir -p "$DIR/ev"
  gh run download "$RUN" -n k8s-stall-evidence -D "$DIR"
  tar -xzf "$DIR/k8s-evidence.tgz" -C "$DIR/ev"
fi
"$PY" scripts/k8s-stall-evidence.py "$DIR/ev/evidence" "$DIR/summary.json" --label "$PHASE"
CI="$DIR/reports/kubernetes-stall-ci.json"
SHA="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["meta"]["ci_sha"])' "$CI")"
# Written outside the tree first, so that reports made one after another each record a
# clean tree in their meta block.
"$PY" scripts/report.py "$DIR/report.json" \
  "scripts/k8s-stall-report.sh $RUN $PHASE $BUILD" \
  phase:="\"$PHASE\"" ci_report="$CI" evidence="$DIR/summary.json" \
  "meta.analysed_ci_run=$RUN" "meta.analysed_ci_sha=$SHA" \
  "meta.analysed_workflow=.github/workflows/k8s-stall.yml" \
  "meta.build_on_main=$(git rev-parse "$BUILD")"
cp "$DIR/report.json" "reports/kubernetes-stall-$PHASE-$RUN.json"
echo "wrote reports/kubernetes-stall-$PHASE-$RUN.json"
