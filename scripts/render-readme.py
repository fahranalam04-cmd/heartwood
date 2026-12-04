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
    "IDEM_TRIALS": n("core:idempotent_producer.trials"),
    "IDEM_BATCHES": n("core:idempotent_producer.batches"),
    "IDEM_RETRIES": n("core:idempotent_producer.retried_sends"),
    "IDEM_NEG": n("core:idempotent_producer_negative_control.trials_where_checker_fired"),
    "IDEM_NEG_T": n("core:idempotent_producer_negative_control.trials"),
    "OFF_TRIALS": n("core:committed_offsets_crash.crash_trials"),
    "OFF_NEG": n("core:committed_offsets_crash.negative_control_trials_where_checker_fired"),
    "OFF_NEG_T": n("core:committed_offsets_crash.negative_control_fsync_never_trials"),
    "RESTART_RECORDS": n(hw + "restart-under-clients.records"),
    "SIM_SEEDS": n("sim:campaign.total.seeds"),
    "SIM_PROFILES": str(len(get("sim:campaign.profiles"))),
    "SIM_OPS": n("sim:campaign.total.client_operations_completed"),
    "SIM_FAULTS": n("sim:campaign.total.faults_injected"),
    "SIM_VIOL": n("sim:campaign.total.seeds_with_invariant_violations"),
    "SIM_STUCK": n("sim:campaign.total.seeds_not_converged_after_healing"),
    "SIM_CRASHES": f"{sum(p['crashes'] for p in get('sim:campaign.profiles')):,}",
    "SIM_PARTITIONS": f"{sum(p['partitions'] for p in get('sim:campaign.profiles')):,}",
    "SIM_PAUSES": f"{sum(p['slow_disk_pauses'] for p in get('sim:campaign.profiles')):,}",
    "SIM_STALLS": f"{sum(p['clock_stalls'] for p in get('sim:campaign.profiles')):,}",
    "SIM_LOST": f"{sum(p['messages_lost'] for p in get('sim:campaign.profiles')):,}",
    "SIM_DUP": f"{sum(p['messages_duplicated'] for p in get('sim:campaign.profiles')):,}",
    "SIMDET_PAIRS": n("sim:determinism.profile_seed_pairs"),
    "SIMDET_EVENTS": n("sim:determinism.events_per_pass"),
    "SIMDET_DIFF": n("sim:determinism.pairs_with_differing_runs"),
    "SIMDET_NEG": n("sim:determinism_negative_control.pairs_detected"),
    "PLANT_SEEDS": n("sim:planted_bugs.seeds_per_profile"),
    "CHAOS_KILLS": n(hw + "chaos.kills"),
    "CHAOS_ACKED": n(hw + "chaos.records_acknowledged"),
    "CHAOS_LOST": n(hw + "chaos.acknowledged_records_lost"),
    "CHAOS_DUP": n(hw + "chaos.duplicates"),
    "CHAOS_UNKNOWN": n(hw + "chaos.sends_with_unknown_outcome"),
    "CHAOS_MISSED": n(hw + "chaos.acknowledged_records_not_consumed_by_the_group"),
    "CI_PASSED": n("matrix-ci:summary.passed"),
    "CI_FAILED": n("matrix-ci:summary.failed"),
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
assert get("core:idempotent_producer.violations") == 0 and get("core:committed_offsets_crash.violations") == 0
for leg in ("kafka", "heartwood"):
    extras = get(f"matrix:legs.{leg}.extras")
    assert extras["restart-under-clients"]["status"] == "pass", "the README says the restart check passes on both brokers"
    assert extras["idempotence-negative-control"]["status"] == "pass", "the README says the negative control fires on both brokers"
    assert extras["restart-under-clients"]["records"] == get(hw + "restart-under-clients.records")
    sweep = extras["version-sweep"]
    assert sweep["status"] == "pass" and sweep["versions_confirmed_on_the_wire"] == sweep["api_versions_passed"], \
        "the README says every pinned version was confirmed on the wire on both brokers"
assert get(hw + "kafka-dump-log.offsets_log_decoded_by_kafka") is True
# A negative control that never fired would make the row above it meaningless.
for control in ("protocol:round_trip_negative_control.pairs_where_checker_fired",
                "storage-recovery:negative_control.trials_where_checker_fired",
                "core:crash_durability_negative_control.trials_where_checker_fired",
                "core:determinism_negative_control.seeds_detected",
                "core:idempotent_producer_negative_control.trials_where_checker_fired",
                "core:committed_offsets_crash.negative_control_trials_where_checker_fired"):
    assert get(control) > 0, f"the negative control {control} did not fire"

assert get("sim:campaign.complete") is True, "the README reports a finished campaign"
assert get(hw + "chaos.status") == "pass", "the README reports a chaos run that passed"
assert get("sim:determinism_negative_control.pairs_detected") > 0

# The planted-bug table: one row per bug, detection over all profiles and per profile.
rows = ["| Planted bug | Caught in | Per profile | Invariants that fired |", "|---|---|---|---|"]
for bug in get("sim:planted_bugs.bugs"):
    per, fired = [], {}
    for p in bug["by_profile"]:
        per.append(f"{p['profile']} {p['seeds_where_an_invariant_fired']:,}/{p['seeds']:,}")
        for inv, count in p["seeds_by_invariant"].items():
            fired[inv] = fired.get(inv, 0) + count
    share = 100 * bug["seeds_where_an_invariant_fired"] / bug["seeds"]
    invariants = ", ".join(f"{k} ({fired[k]:,})" for k in sorted(fired)) or "none"
    rows.append(f"| `{bug['planted_bug']}`: {bug['what']} | {bug['seeds_where_an_invariant_fired']:,} of {bug['seeds']:,} runs ({share:.1f}%) | {'; '.join(per)} | {invariants} |")
values["PLANT_TABLE"] = "\n".join(rows)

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
