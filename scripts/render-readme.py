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
    "CP_KILLS": n("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.kills"),
    "CP_PARTS": n("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.partitions"),
    "CP_ACKED": n("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.records_acknowledged"),
    "CP_LOST": n("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.acknowledged_records_lost"),
    "CP_DUP": n("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.duplicates"),
    "CP_UNKNOWN": n("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.sends_with_unknown_outcome"),
    "CP_RUN": str(get("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.meta.ci_run")),
    "CP_SHA": str(get("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.meta.ci_sha"))[:7],
    "CI_PASSED": n("matrix-ci:summary.passed"),
    "CI_FAILED": n("matrix-ci:summary.failed"),
}

# Milestone 5: the rolling-restart rehearsal, the browser build, the quickstart run.
roll = "rolling-local:rolling.facts."
values.update({
    "ROLL_ACKED": n(roll + "records_acknowledged"),
    "ROLL_LOST": n(roll + "acknowledged_records_lost"),
    "ROLL_DUP": n(roll + "duplicates"),
    "ROLL_UNKNOWN": n(roll + "sends_with_unknown_outcome"),
    "ROLL_GAP": n(roll + "longest_gap_between_acks_ms"),
    "ROLL_RESTARTED": str(sum(1 for b in get(roll + "brokers") if b["restarted"])),
    "ROLL_SMOKE": n("rolling-local:smoke.facts.records_consumed_by_group"),
    "WASM_MB": f"{get('wasm:wasm_bytes') / 1e6:.1f}",
    "WASM_GZ_MB": f"{get('wasm:wasm_gzip_bytes') / 1e6:.1f}",
    "WASM_RUNS": str(len(get("wasm:native_vs_wasm.runs"))),
    "WASM_SAME": str(get("wasm:native_vs_wasm.runs_same")),
    "QS_COMMANDS": str(get("quickstart:extracted.commands")),
    "QS_SECONDS": str(get("quickstart:seconds")),
    "QS_COMMIT": str(get("quickstart:meta.git_commit"))[:7],
})
assert get("rolling-local:passed") is True and get(roll + "acknowledged_records_lost") == 0
assert get("rolling-local:rolling.status") == "pass" and get("rolling-local:smoke.status") == "pass"
assert get("rolling-local:smoke.facts.duplicates") == 0 and get("rolling-local:smoke.facts.missing") == 0
assert get("wasm:native_vs_wasm.runs_different") == 0, "the README says every browser-build run matched"
assert get("quickstart:passed") is True, "the README says the quickstart ran"

# Milestone 5 in Linux CI: the container image, compose, Kubernetes, the quickstart as
# written and the browser build, each the artifact of one workflow run (reports/*-ci.json).
k8s = "kubernetes-rolling-ci:rolling.facts."
values.update({
    "IMG_MB": f"{get('image-ci:image_bytes') / 1e6:.1f}",
    "IMG_USER": get("image-ci:image_user"),
    "IMG_CHECKS": str(len(get("image-ci:checks"))),
    "COMPOSE_ACKED": n("compose-ci:smoke.facts.records_acknowledged"),
    "COMPOSE_CONSUMED": n("compose-ci:smoke.facts.records_consumed_by_group"),
    "COMPOSE_LEADERS": n("compose-ci:raft_leaders"),
    "COMPOSE_GROUPS": n("compose-ci:raft_groups"),
    "K8S_REPLICAS": str(len(get(k8s + "brokers"))),
    "K8S_RESTARTED": str(sum(1 for b in get(k8s + "brokers") if b["restarted"])),
    "K8S_ACKED": n(k8s + "records_acknowledged"),
    "K8S_LOST": n(k8s + "acknowledged_records_lost"),
    "K8S_DUP": n(k8s + "duplicates"),
    "K8S_UNKNOWN": n(k8s + "sends_with_unknown_outcome"),
    "K8S_GAP": n(k8s + "longest_gap_between_acks_ms"),
    "K8S_KUBE": get("kubernetes-rolling-ci:meta.kubernetes"),
    "QS_CI_COMMANDS": str(get("quickstart-ci:extracted.commands")),
    "QS_CI_SECONDS": str(get("quickstart-ci:seconds")),
    "WASM_CI_SAME": str(get("wasm-ci:native_vs_wasm.runs_same")),
    "WASM_CI_RUNS": str(len(get("wasm-ci:native_vs_wasm.runs"))),
    "M5_RUN": str(get("kubernetes-rolling-ci:meta.ci_run")),
    "M5_SHA": str(get("kubernetes-rolling-ci:meta.ci_sha"))[:7],
})
for name in ("image-ci", "compose-ci", "kubernetes-rolling-ci", "quickstart-ci", "wasm-ci"):
    assert get(name + ":meta.ci_run") == values["M5_RUN"], f"{name}: the README says one workflow run made these reports"
assert get("image-ci:passed") is True and get("image-ci:image_user").startswith("65532"), "the README says the image ran as a non-root user"
assert get("compose-ci:passed") is True and get("compose-ci:smoke.facts.duplicates") == 0 and get("compose-ci:smoke.facts.missing") == 0
assert get("compose-ci:raft_leaders") == get("compose-ci:raft_groups")
assert get("quickstart-ci:passed") is True and get("wasm-ci:native_vs_wasm.runs_different") == 0
# Every recorded run of the Kubernetes job (reports/kubernetes-rolling-ci*.json): all
# passed and lost nothing, and the README names the longest stall of acknowledgements
# among them, whichever run it was in.
k8s_runs = sorted(k for k in reports if k.startswith("kubernetes-rolling-ci"))
for name in k8s_runs:
    f = reports[name]["rolling"]["facts"]
    assert reports[name]["passed"] is True and f["acknowledged_records_lost"] == 0 and f["duplicates"] == 0, name
    assert f["sends_with_unknown_outcome"] == 0 and f["acknowledged_records_not_consumed_by_group"] == 0, name
k8s_runs.sort(key=lambda k: reports[k]["meta"]["date"])
stall = max(k8s_runs, key=lambda k: reports[k]["rolling"]["facts"]["longest_gap_between_acks_ms"])
assert stall == k8s_runs[0], "the README says the stalled run was the job's first"
assert len({reports[k]["meta"]["ci_run"] for k in k8s_runs}) == len(k8s_runs), "a Kubernetes run is committed twice"
assert reports["kubernetes-rolling-ci"]["meta"]["date"] == reports[k8s_runs[-1]]["meta"]["date"],     "reports/kubernetes-rolling-ci.json must be the latest run"
sf = reports[stall]["rolling"]["facts"]


def run_list(names, gap=True):
    out = []
    for k in names:
        m, f = reports[k]["meta"], reports[k]["rolling"]["facts"]
        out.append(f"{m['ci_run']} at `{str(m['ci_sha'])[:7]}`" + (f" ({f['longest_gap_between_acks_ms']:,} ms)" if gap else ""))
    return ", ".join(out)


# Runs whose client bounded the gap (rolling.facts.max_gap_ms) are the ones on the fixed
# peer links: the bound and the fix reached the ci workflow together (BUILD_NOTES 26).
# Where the history is at hand (not in CI's shallow clone), that is checked against git.
bounded = [k for k in k8s_runs if "max_gap_ms" in reports[k]["rolling"]["facts"]]
unbounded = [k for k in k8s_runs if k not in bounded]
assert bounded and unbounded and k8s_runs.index(bounded[0]) == len(unbounded), "bounded runs follow unbounded ones"
import subprocess
def has_fix(sha):
    r = subprocess.run(["git", "merge-base", "--is-ancestor", "38fbe41", sha], cwd=root, capture_output=True)
    return None if r.returncode not in (0, 1) else r.returncode == 0
for k in k8s_runs:
    fixed = has_fix(reports[k]["meta"]["ci_sha"])
    if fixed is not None:
        assert fixed == (k in bounded), f"{k}: bounded client and fixed peer links should go together"
for k in bounded:
    f = reports[k]["rolling"]["facts"]
    assert f["longest_gap_between_acks_ms"] <= f["max_gap_ms"], k
values.update({
    "K8S_RUNS": str(len(k8s_runs)),
    "K8S_OLD_COUNT": {1: "One", 2: "Two", 3: "Three", 4: "Four", 5: "Five", 6: "Six"}.get(len(unbounded), str(len(unbounded))),
    "K8S_OLD_LIST": run_list(unbounded),
    "K8S_NEW_COUNT": str(len(bounded)),
    "K8S_NEW_LIST": run_list(bounded),
    "K8S_NEW_MAX_GAP": f"{max(reports[k]['rolling']['facts']['longest_gap_between_acks_ms'] for k in bounded):,}",
    "M5_DATE": str(get("kubernetes-rolling-ci:meta.date"))[:10],
    "STALL_REPORT": stall,
    "STALL_RUN": str(reports[stall]["meta"]["ci_run"]),
    "STALL_SHA": str(reports[stall]["meta"]["ci_sha"])[:7],
    "STALL_GAP_MS": f"{sf['longest_gap_between_acks_ms']:,}",
    "STALL_ACKED": f"{sf['records_acknowledged']:,}",
    "STALL_BUCKETS": ", ".join(f"{b:,}" for b in sf["acks_per_10s"]),
})

# Every recorded run of the chaos-partitions job (reports/chaos-partitions-ci*.json, the
# latest without a run number): all passed, and the README lists them.
cp = "legs.heartwood.extras.chaos-partitions"
cp_runs = sorted((k for k in reports if k.startswith("chaos-partitions-ci")), key=lambda k: get(k + ":" + cp + ".meta.date"))
assert cp_runs[-1] == "chaos-partitions-ci", "reports/chaos-partitions-ci.json must be the latest run"
assert len({get(k + ":" + cp + ".meta.ci_run") for k in cp_runs}) == len(cp_runs), "a chaos-partitions run is committed twice"
for k in cp_runs:
    c = get(k + ":" + cp)
    assert c["status"] == "pass" and c["acknowledged_records_lost"] == 0 and c["duplicates"] == 0, k
values.update({
    "CP_RUNS": str(len(cp_runs)),
    "CP_RUN_LIST": "; ".join(
        f"run {get(k + ':' + cp + '.meta.ci_run')} at `{str(get(k + ':' + cp + '.meta.ci_sha'))[:7]}`, "
        f"{get(k + ':' + cp + '.records_acknowledged'):,} records acknowledged" for k in cp_runs),
})


# The commit each local report was made at, for the results table's last column.
def at(*paths):
    shas = []
    for path in paths:
        sha = str(get(path))[:7]
        if sha not in shas:
            shas.append(sha)
    return ", ".join(f"`{s}`" for s in shas)


values.update({
    "AT_MATRIX": at("matrix:legs.kafka.meta.git_commit", "matrix:legs.heartwood.meta.git_commit"),
    "AT_MATRIX_HW": at("matrix:legs.heartwood.meta.git_commit"),
    "AT_CHAOS": at(hw + "chaos.meta.git_commit"),
    "AT_PROTOCOL": at("protocol:meta.git_commit"),
    "AT_STORAGE": at("storage-recovery:meta.git_commit"),
    "AT_CORE": at("core:meta.git_commit"),
    "AT_SIM": at("sim:meta.git_commit"),
    "AT_ROLL": at("rolling-local:meta.git_commit"),
    "AT_WASM": at("wasm:meta.git_commit"),
})
for name in ("protocol", "storage-recovery", "core", "sim", "rolling-local", "wasm", "quickstart"):
    assert str(get(name + ":meta.git_dirty")).lower() == "false", f"{name}: made from a dirty tree"
for leg in ("kafka", "heartwood"):
    assert get(f"matrix:legs.{leg}.meta.git_dirty") is False
assert get(hw + "chaos.meta.git_dirty") is False
# The stall's investigation (BUILD_NOTES 26): runs of the k8s-stall workflow, each the
# repeated rolling restart, summarised by scripts/k8s-stall-evidence.py, before and
# after the peer-link fix (reports/kubernetes-stall-{before,after}-<run>.json).
for phase in ("before", "after"):
    runs = sorted(k for k in reports if k.startswith(f"kubernetes-stall-{phase}-"))
    assert runs, f"no reports/kubernetes-stall-{phase}-*.json"
    ev = [reports[k]["evidence"] for k in runs]
    P = "STALL_" + phase.upper() + "_"
    values.update({
        P + "RUNS": ", ".join(str(reports[k]["meta"]["analysed_ci_run"]) for k in runs),
        P + "REPS": str(sum(e["repetitions"] for e in ev)),
        P + "STALLED": str(sum(e["stalled"] for e in ev)),
        P + "MAX_GAP_MS": f"{max(e['max_longest_gap_ms'] for e in ev):,}",
        P + "KEPT": str(sum(e["reps_with_a_link_kept_over_1s_after_its_peer_closed"] for e in ev)),
        P + "KEPT_MAX_S": f"{max(e['longest_kept_after_peer_closed_s'] for e in ev):.0f}",
        P + "LOST": str(sum(e["acknowledged_records_lost"] for e in ev)),
        P + "DUP": str(sum(e["duplicates"] for e in ev)),
    })
    # Seconds from one pod's deletion to the next (not the last pod's wait to the end).
    steps = [x for e in ev for r in e["reps"] for x in r["seconds_between_replacements"][:2]]
    values.update({
        P + "STEPS": str(len(steps)),
        P + "SLOW_STEPS": str(sum(1 for x in steps if x >= 10)),
        P + "STEP_S": f"{max(steps):.1f}",
    })
    for e in ev:
        assert e["bound_ms"] == ev[0]["bound_ms"]
    values["GAP_BOUND_S"] = str(ev[0]["bound_ms"] // 1000)
assert values["STALL_AFTER_STALLED"] == "0" and values["STALL_AFTER_LOST"] == "0" and values["STALL_AFTER_DUP"] == "0", \
    "the README says the fixed build never exceeded the bound and lost nothing"
assert all(reports[k]["ci_report"]["passed"] is True for k in reports if k.startswith("kubernetes-stall-after-"))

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
assert get("chaos-partitions-ci:legs.heartwood.extras.chaos-partitions.status") == "pass"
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

# Gate G4: the head-to-head table and the three fixed targets, from reports/bench.json.
bench = reports["bench"]
assert bench["complete"] is True, "the README reports a finished benchmark"


def stat(key, metric):
    return bench["results"][key]["stats"][metric]


def cell(key, metric, digits=0):
    s = stat(key, metric)
    return f"{s['median']:,.{digits}f} ({s['min']:,.{digits}f} to {s['max']:,.{digits}f})"


bench_rows = [
    ("Producer, acks=1: records/s", "produce_acks1_records_per_sec", 0),
    ("Producer, acks=1: MB/s", "produce_acks1_mb_per_sec", 1),
    ("Producer, acks=1: p99 latency, ms", "produce_acks1_latency_p99_ms", 0),
    ("Producer, acks=all: records/s", "produce_acksall_records_per_sec", 0),
    ("Producer, acks=all: p99 latency, ms", "produce_acksall_latency_p99_ms", 0),
    ("Consumer: records/s", "consume_records_per_sec", 0),
    ("End to end, acks=1: average latency, ms", "e2e_latency_avg_ms", 2),
    ("End to end, acks=1: p99 latency, ms", "e2e_latency_p99_ms", 0),
    ("Broker CPU seconds per million records produced, acks=1", "produce_acks1_broker_cpu_s_per_million_records", 1),
    ("Start-up to ready, ms", "startup_ms", 0),
    ("Memory idle, MiB", "idle_rss_mib", 0),
    ("Memory after the load, MiB", "loaded_rss_mib", 0),
    ("Memory peak, MiB", "peak_rss_mib", 0),
]
keys = ["kafka", "heartwood", "heartwood_fsync"]
rows = ["| | " + " | ".join(bench["results"][k]["name"] for k in keys) + " |", "|---|" + "---|" * len(keys)]
for label, metric, digits in bench_rows:
    rows.append(f"| {label} | " + " | ".join(cell(k, metric, digits) for k in keys) + " |")
values["BENCH_TABLE"] = "\n".join(rows)
values["BENCH_RUNS"] = str(bench["settings"]["runs"])
values["BENCH_SHA"] = str(bench["meta"]["git_commit"])[:7]
values["BENCH_DATE"] = str(bench["meta"]["date"])[:10]
values["OPT_A_SHA"] = str(reports["optimisation-pipelining"]["meta"]["git_commit"])[:7]
values["OPT_B_SHA"] = str(reports["optimisation-coalesced-writes"]["meta"]["git_commit"])[:7]
values["BENCH_RECORDS"] = f"{bench['settings']['records_per_test']:,}"
loads = [s["cpu_load_percent_30s_before"] for s in bench["sessions"]]
quiet = bench["settings"]["quiet_cpu_load_percent"]
values["BENCH_LOAD_MIN"], values["BENCH_LOAD_MAX"] = f"{min(loads):.0f}", f"{max(loads):.0f}"
values["BENCH_LOAD_MEDIAN"] = f"{sorted(loads)[len(loads) // 2]:.0f}"
values["BENCH_QUIET"] = f"{quiet:g}"
values["BENCH_SESSIONS"] = str(len(loads))
values["BENCH_LOAD_ABOVE"] = str(sum(1 for x in loads if x > quiet))

# Every session on its own line, so that a slow stretch of the machine is visible
# rather than folded into a median.
by_run = {}
for s in bench["sessions"]:
    by_run.setdefault(s["run"], {})[s["contender"]] = s
rows = ["| Run | " + " | ".join(bench["results"][k]["name"] + ": load before, produce acks=1, consume" for k in keys) + " |",
        "|---|" + "---|" * len(keys)]
for run in sorted(by_run):
    cells = []
    for k in keys:
        s = by_run[run][k]
        m = s["metrics"]
        cells.append(f"{s['cpu_load_percent_30s_before']:.0f}%, {m['produce_acks1_records_per_sec']:,.0f}, {m['consume_records_per_sec']:,.0f}")
    rows.append(f"| {run} | " + " | ".join(cells) + " |")
values["BENCH_RUN_TABLE"] = "\n".join(rows)


def target(name, ratio, wanted, better):
    met = ratio >= wanted if better == "at least" else ratio < wanted
    return f"| {name} | {better} {wanted:g} | {ratio:.3g} | {'met' if met else 'MISSED'} |"


thr = stat("heartwood", "produce_acks1_records_per_sec")["median"] / stat("kafka", "produce_acks1_records_per_sec")["median"]
start = stat("heartwood", "startup_ms")["median"] / stat("kafka", "startup_ms")["median"]
mem = stat("heartwood", "idle_rss_mib")["median"] / stat("kafka", "idle_rss_mib")["median"]
values["BENCH_TARGETS"] = "\n".join([
    "| Target (fixed before building) | Wanted | Measured (ratio of medians) | |", "|---|---|---|---|",
    target("Producer throughput at acks=1, Heartwood / Kafka", thr, 0.5, "at least"),
    target("Start-up time, Heartwood / Kafka", start, 0.1, "under"),
    target("Idle memory, Heartwood / Kafka", mem, 0.2, "under"),
])
dl = bench["download"]
values["DL_KAFKA_MB"] = f"{dl['kafka_tgz_bytes'] / 1e6:,.1f}"
values["DL_HW_MB"] = f"{dl['heartwood_binary_bytes'] / 1e6:,.1f}"

# The optimisation table: each change measured against the build before it
# (reports/optimisation-*.json, written by hw-matrix -bench -bench-before). A change
# whose report is not there has no row; the template says what is unmeasured.
optimisations = [
    ("optimisation-pipelining", "Consecutive Produce requests of a connection go to the core together, so one sync covers several", "kept"),
    ("optimisation-coalesced-writes", "One write call per batch of events instead of one per record batch", "not merged"),
]
rows = ["| Change | Verdict | Configuration | acks=1 records/s, before -> after | acks=1 p99 ms, before -> after | Broker CPU s per million records, before -> after |",
        "|---|---|---|---|---|---|"]
for name, what, verdict in optimisations:
    if name not in reports:
        continue
    r = reports[name]
    assert r["complete"] is True, f"{name}: the README reports a finished measurement"
    for label, before, after in (("`--fsync always`", "before_fsync", "heartwood_fsync"), ("`--fsync never`", "before", "heartwood")):
        if before not in r["results"]:
            continue
        b, a = r["results"][before]["stats"], r["results"][after]["stats"]

        def pair(metric, digits=0):
            lo = f"{b[metric]['median']:,.{digits}f} ({b[metric]['min']:,.{digits}f} to {b[metric]['max']:,.{digits}f})"
            hi = f"{a[metric]['median']:,.{digits}f} ({a[metric]['min']:,.{digits}f} to {a[metric]['max']:,.{digits}f})"
            return f"{lo} -> {hi}"

        change = a["produce_acks1_records_per_sec"]["median"] / b["produce_acks1_records_per_sec"]["median"]
        rows.append(f"| {what} | {verdict} | {label} | {pair('produce_acks1_records_per_sec')}, x{change:.2f} | "
                    f"{pair('produce_acks1_latency_p99_ms')} | {pair('produce_acks1_broker_cpu_s_per_million_records', 1)} |")
values["OPT_TABLE"] = "\n".join(rows)
if "optimisation-coalesced-writes" in reports:
    r = reports["optimisation-coalesced-writes"]
    gains = []
    for before, after in (("before_fsync", "heartwood_fsync"), ("before", "heartwood")):
        b = r["results"][before]["stats"]["produce_acks1_records_per_sec"]
        a = r["results"][after]["stats"]["produce_acks1_records_per_sec"]
        assert a["min"] <= b["max"] and b["min"] <= a["max"], "the note below says the ranges overlap"
        gains.append(100 * (a["median"] / b["median"] - 1))
    r_loads = [s["cpu_load_percent_30s_before"] for s in r["sessions"]]
    values["OPT_B_NOTE"] = (
        "The second change came from a CPU profile of the broker, taken once and not kept as a report, in which\n"
        "the write call per record batch was among the largest items. Its rows compare the build that already has the first change with the same\n"
        f"build plus this one. The medians rose by {min(gains):.1f} and {max(gains):.1f} per cent and the ranges overlap in both\n"
        f"configurations, on a machine at {min(r_loads):.0f}% to {max(r_loads):.0f}% load. A gain that small may be real, but this\n"
        "benchmark cannot tell it from noise. It is not merged, and the build measured everywhere else in\n"
        "this README does not contain it (`docs/DESIGN.md`, section 13.3).")
else:
    values["OPT_B_NOTE"] = (
        "A second change, one write call per batch of events instead of one per record batch, was written\n"
        "because a CPU profile pointed at it (taken once and not kept as a report; the write call per record\n"
        "batch was among its largest items). It has not been measured on a quiet machine, so it is not merged, it is not in\n"
        "the build measured here, and no effect is claimed for it.")
values["OPT_A_RUNS"] = str(reports["optimisation-pipelining"]["settings"]["runs"])
values["OPT_A_RECORDS"] = f"{reports['optimisation-pipelining']['settings']['records_per_test']:,}"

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
