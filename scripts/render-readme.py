#!/usr/bin/env python3
"""Render README.md from docs/README.tmpl.md and the JSON files under reports/.

No number in the README is typed by hand: each @PLACEHOLDER@ in the template is
looked up in a report at the path given below. With --check the script fails if
README.md differs from what the reports say, so a stale README cannot be committed
past scripts/test.sh.
"""
import json
import pathlib
import re
import sys

root = pathlib.Path(__file__).resolve().parent.parent
reports = {p.stem: json.loads(p.read_text(encoding="utf-8")) for p in (root / "reports").glob("*.json")}


def get(path):
    """Look up 'file:key.key...' in the reports."""
    name, _, keys = path.partition(":")
    node = reports[name]
    for key in keys.split("."):
        node = node[key]
    return node


def n(path):
    return f"{get(path):,}"


m = "matrix:summary."
hw = "matrix:legs.heartwood.extras."
kf = "matrix:legs.kafka.extras."
values = {
    "PASSED": n(m + "passed"),
    "PENDING": n(m + "passed_heartwood_kafka_leg_pending_ci"),
    "CI_PROVEN": n(m + "passed_kafka_leg_proven_in_linux_ci"),
    "PASSED_ALL": f"{get(m + 'passed') + get(m + 'passed_kafka_leg_proven_in_linux_ci'):,}",
    "CI_RUN": str(get("matrix:linux_ci_evidence.kafka.ci_run")),
    "CI_SHA": str(get("matrix:linux_ci_evidence.kafka.ci_sha"))[:7],
    "NOTRUN": n(m + "not_run"),
    "SWEEP_HW": n(hw + "version-sweep.api_versions_passed"),
    "SWEEP_TOTAL": n(hw + "version-sweep.api_versions_total"),
    "SWEEP_K": n(kf + "version-sweep.api_versions_passed"),
    "SWEEP_SKIP": str(len(get(kf + "version-sweep").get("skipped", []))),
    "DL_SEG": n(hw + "kafka-dump-log.segments"),
    "DL_BATCH": n(hw + "kafka-dump-log.batches"),
    "DL_REC": n(hw + "kafka-dump-log.records"),
    "DL_IDX": n(hw + "kafka-dump-log.index_files_verified"),
    "RT_TYPES": n("protocol:round_trip.message_types"),
    "RT_PAIRS": n("protocol:round_trip.type_version_pairs"),
    "RT_VALUES": n("protocol:round_trip.random_values"),
    "RT_NEG": n("protocol:round_trip_negative_control.pairs_where_checker_fired"),
    "CAP_REQ": n("protocol:captured_frames.request_frames_from_real_clients"),
    "CAP_RSP": n("protocol:captured_frames.response_frames_from_real_kafka"),
    "CAP_BATCH_CLIENT": n("protocol:captured_record_batches.batches_built_by_real_clients"),
    "CAP_BATCH_KAFKA": n("protocol:captured_record_batches.batches_served_by_real_kafka"),
    "REC_TRIALS": n("storage-recovery:simulated_disk.trials"),
    "REC_REAL": n("storage-recovery:real_files.trials"),
    "REC_SYNCED": n("storage-recovery:simulated_disk.batches_synced"),
    "REC_DISC": n("storage-recovery:simulated_disk.unsynced_batches_discarded"),
    "REC_NEG": n("storage-recovery:negative_control.trials_where_checker_fired"),
    "REC_NEG_C": n("storage-recovery:negative_control.trials_that_corrupted_data"),
    "CR_TRIALS": n("core:crash_durability.crash_trials"),
    "CR_ACKED": n("core:crash_durability.acknowledged_batches_checked"),
    "CR_NEG": n("core:crash_durability_negative_control.trials_where_checker_fired"),
    "CR_NEG_T": n("core:crash_durability_negative_control.crash_trials"),
    "DET_SEEDS": n("core:determinism.seeds"),
    "DET_STEPS": n("core:determinism.steps_per_seed"),
    "DET_NEG": n("core:determinism_negative_control.seeds_detected"),
    "DET_NEG_T": n("core:determinism_negative_control.seeds"),
}

# This milestone's scope, from the matrix definition itself.
definition = json.loads((root / "matrix" / "matrix.json").read_text(encoding="utf-8"))
na = {(x["client"], x["operation"]) for x in definition["not_applicable"]}
m1_ops = {o["id"] for o in definition["operations"] if o["milestone"] == 1}
values["M1_SCOPE"] = str(sum(1 for c in definition["clients"] for o in m1_ops if (c["id"], o) not in na))
values["M1_DEFERRED"] = str(sum(1 for o in definition["overrides"] if o["operation"] in m1_ops and o["milestone"] > 1))

# Claims the template makes in words must still be true of the reports.
violations = get("storage-recovery:simulated_disk.violations") + get("storage-recovery:real_files.violations")
assert violations == 0, "the README says 0 recovery violations"
assert get(m + "failed") == 0 and get(m + "invalid_fails_on_kafka") == 0, "the README says 0 failed cells"
assert get("protocol:round_trip.failures") == 0, "the README says 0 round-trip failures"
assert get("core:crash_durability.acknowledged_batches_lost") == 0
assert get("core:determinism.seeds_with_differing_runs") == 0
assert get(m + "total") == 108 and get(m + "not_applicable") == 3

matrix_md = (root / "reports" / "MATRIX.md").read_text(encoding="utf-8")
table = matrix_md[matrix_md.index("| Operation |"):]
values["MATRIX_TABLE"] = table[:table.index("\n\n")].strip()

text = (root / "docs" / "README.tmpl.md").read_text(encoding="utf-8")
for key, value in values.items():
    text = text.replace("@" + key + "@", value)
leftovers = sorted(set(re.findall(r"@[A-Z0-9_]+@", text)))
if leftovers:
    sys.exit(f"unfilled placeholders: {leftovers}")
header = "<!-- Generated by scripts/render-readme.py from docs/README.tmpl.md and reports/*.json. Edit the template, not this file. -->\n"
text = header + text

target = root / "README.md"
if "--check" in sys.argv:
    if target.read_text(encoding="utf-8").replace("\r\n", "\n") != text:
        sys.exit("README.md is stale: run scripts/render-readme.py")
    print("README.md matches the reports")
else:
    target.write_text(text, encoding="utf-8", newline="\n")
    print("wrote README.md")
