#!/usr/bin/env python3
"""Summarise the evidence of repeated Kubernetes rolling restarts (BUILD_NOTES 26).

    scripts/k8s-stall-evidence.py EVIDENCE_DIR OUT.json [--bound-ms 15000] [--label TEXT]

EVIDENCE_DIR is what scripts/ci-k8s-rolling.sh keeps (one rep-N directory per
repetition; the k8s-stall workflow uploads it as k8s-evidence.tgz). For each
repetition this writes the client's verdict and longest gap between
acknowledgements, and for the longest gap: what each broker's /readyz said, what
the cluster DNS answered for each broker's name next to the pod's real IP, the
peer-link events and Raft leadership lines the brokers logged around it, and the
peer sockets that pointed at an IP no pod had any more. A repetition whose gap
exceeds the bound is counted as stalled.
"""
import datetime
import glob
import json
import os
import re
import sys


def parse_time(day, hms):
    """HH:MM:SS.mmm on the given date (UTC)."""
    h, m, rest = hms.split(":")
    s, _, frac = rest.partition(".")
    return day.replace(hour=int(h), minute=int(m), second=int(s), microsecond=int((frac or "0").ljust(6, "0")[:6]))


def iso(ts):
    ts = ts.rstrip("Z")
    if "." in ts:
        head, frac = ts.split(".", 1)
        ts = head + "." + frac[:6]
    return datetime.datetime.fromisoformat(ts).replace(tzinfo=datetime.timezone.utc)


def fmt(t):
    return t.strftime("%H:%M:%S.%f")[:-3]


def pod_ips(path, day):
    """(time, pod, ip) from pods-watch.txt."""
    out = []
    if not os.path.exists(path):
        return out
    for line in open(path, encoding="utf-8", errors="replace"):
        parts = line.split()
        if len(parts) < 8 or not parts[2].startswith("heartwood-"):
            continue
        ip = parts[7]
        if re.match(r"^\d+\.\d+\.\d+\.\d+$", ip):
            out.append((parse_time(day, parts[0]), parts[2], ip, parts[4]))
    return out


def broker_lines(rep_dir):
    """Every JSON log line of every broker container, deduplicated, in time order."""
    seen, out = set(), []
    for path in sorted(glob.glob(os.path.join(rep_dir, "pod-*.log")) + glob.glob(os.path.join(rep_dir, "final-*.log"))):
        pod = re.search(r"(heartwood-\d)", os.path.basename(path)).group(1)
        for line in open(path, encoding="utf-8", errors="replace"):
            line = line.rstrip("\n")
            stamp, _, rest = line.partition(" ")
            if not rest.startswith("{") or (pod, line) in seen:
                continue
            seen.add((pod, line))
            try:
                rec = json.loads(rest)
                out.append((iso(stamp), pod, rec))
            except ValueError:
                pass
    out.sort(key=lambda x: x[0])
    return out


INTERESTING = re.compile(r"peer link|peer dial|leader for term|no longer leader|lost contact|heartwood started")


def sockets(path, day):
    """Samples: (time, pod, [(state, sendq, local, peer)])."""
    out, cur = [], None
    if not os.path.exists(path):
        return out
    for line in open(path, encoding="utf-8", errors="replace"):
        if line.startswith("== "):
            parts = line.split()
            # "== HH:MM:SS.mmm pod pid=N"; the pod name is missing when the process
            # exited between the two reads.
            pod = parts[2] if len(parts) == 4 else "?"
            cur = (parse_time(day, parts[1]), pod, [])
            out.append(cur)
            continue
        parts = line.split()
        if cur is None or len(parts) < 5 or parts[0] in ("State", "Netid"):
            continue
        if parts[0] in ("ESTAB", "CLOSE-WAIT", "SYN-SENT", "FIN-WAIT-1", "FIN-WAIT-2", "LAST-ACK", "TIME-WAIT", "CLOSING"):
            cur[2].append((parts[0], int(parts[2]), parts[3], parts[4]))
    return out


def summarise(rep_dir, bound_ms):
    rolling = json.load(open(os.path.join(rep_dir, "rolling.json")))
    rep = {"rep": int(rep_dir.rsplit("-", 1)[1])}
    if not rolling:
        rep["verdict"] = "no report"
        return rep
    f = rolling["facts"]
    rep["client_status"], rep["client_detail"] = rolling["status"], rolling.get("detail", "")
    rep["records_acknowledged"], rep["acknowledged_records_lost"], rep["duplicates"] = (
        f.get("records_acknowledged"), f.get("acknowledged_records_lost"), f.get("duplicates"))
    rep["longest_gap_ms"] = f.get("longest_gap_between_acks_ms")
    rep["acks_per_10s"] = f.get("acks_per_10s")
    rep["stalled"] = rep["longest_gap_ms"] is not None and rep["longest_gap_ms"] > bound_ms
    day = iso(rolling["started"]).replace(hour=0, minute=0, second=0, microsecond=0)
    lines = broker_lines(rep_dir)
    rep["stale_links"] = stale_links(os.path.join(rep_dir, "sockets.txt"), day, lines)
    rollout = os.path.join(rep_dir, "rollout.txt")
    steps = []
    if os.path.exists(rollout):
        rep["rollout"] = [l.strip() for l in open(rollout, encoding="utf-8", errors="replace") if l.strip()]
        steps = replacements(rep["rollout"], day)
        # Seconds from one pod's deletion to the next: the StatefulSet deletes the next
        # pod once the replacement is Ready, so a peer link held open on a dead address
        # (which keeps a group leaderless, failing /readyz) shows up here.
        rep["seconds_between_replacements"] = [round((b - a).total_seconds(), 1) for a, b in zip(steps, steps[1:])]
    if "longest_gap_from" not in f:
        return rep
    g0, g1 = iso(f["longest_gap_from"]), iso(f["longest_gap_to"])
    rep["gap"] = {"from": fmt(g0), "to": fmt(g1)}
    # Pod deletions inside the gap (from 1 s before its first missing ack): more than
    # one means several leader losses were waited out back to back.
    rep["replacements_in_gap"] = sum(1 for t in steps[:-1] if g0 - datetime.timedelta(seconds=1) <= t <= g1)
    ips = pod_ips(os.path.join(rep_dir, "pods-watch.txt"), day)
    rep["pod_ips"] = sorted({f"{p} {ip}" for _, p, ip, _ in ips})

    def ip_of(pod, t):
        cur = None
        for at, p, ip, _ in ips:
            if p == pod and at <= t:
                cur = ip
        return cur

    # What /readyz said and what DNS answered, through the gap.
    readyz, dns = {}, {}
    client = os.path.join(rep_dir, "client.log")
    for line in open(client, encoding="utf-8", errors="replace") if os.path.exists(client) else []:
        if not line.startswith("TIMELINE "):
            continue
        tl = json.loads(line[9:])
        t = iso(tl["t"])
        if not (g0 - datetime.timedelta(seconds=5) <= t <= g1 + datetime.timedelta(seconds=2)):
            continue
        for b in tl["brokers"]:
            pod = re.search(r"(heartwood-\d)", b["host"]).group(1)
            key = ("ready" if b["ready"] else "not ready") + ": " + b["reason"]
            readyz.setdefault(pod, []).append((fmt(t), key))
            real = ip_of(pod, t)
            ans = ",".join(b.get("dns") or [])
            dns.setdefault(pod, []).append((fmt(t), ans, real))
    rep["readyz_in_gap"] = {p: collapse(v) for p, v in readyz.items()}
    rep["dns_in_gap"] = {p: collapse([(t, f"dns {a} / pod {r}") for t, a, r in v]) for p, v in dns.items()}
    # What the brokers logged from 15 s before the gap to 2 s after it.
    events = []
    for t, pod, rec in lines:
        if g0 - datetime.timedelta(seconds=15) <= t <= g1 + datetime.timedelta(seconds=2) and INTERESTING.search(rec.get("msg", "")):
            extra = {k: v for k, v in rec.items() if k not in ("time", "level", "msg", "node")}
            events.append(f"{fmt(t)} {pod} node {rec.get('node')}: {rec['msg']} {json.dumps(extra, separators=(',', ':'))}")
    rep["broker_events_around_gap"] = events
    # Peer sockets whose remote IP belonged to no pod at that moment, during the gap.
    stale = {}
    for t, pod, socks in sockets(os.path.join(rep_dir, "sockets.txt"), day):
        if not (g0 <= t <= g1):
            continue
        live = {ip_of(p, t) for p in ("heartwood-0", "heartwood-1", "heartwood-2")}
        for state, sendq, local, peer in socks:
            rip, _, rport = peer.rpartition(":")
            if rport != "9192" or rip in live:
                continue
            k = f"{pod} {local} -> {peer}"
            s = stale.setdefault(k, {"first": fmt(t), "last": fmt(t), "states": [], "max_send_q": 0})
            s["last"] = fmt(t)
            if state not in s["states"]:
                s["states"].append(state)
            s["max_send_q"] = max(s["max_send_q"], sendq)
    rep["stale_peer_sockets_in_gap"] = stale
    return rep


def replacements(rollout, day):
    """When each pod was deleted (the restart, then each "N pods at revision" step)
    and, last, when the rollout completed."""
    out = []
    for l in rollout:
        m = re.match(r"(\d\d:\d\d:\d\d\.\d+) (rollout restart|waiting for statefulset rolling update to complete [1-9]\d* pods|statefulset rolling update complete)", l)
        if m:
            out.append(parse_time(day, m.group(1)))
    return out


def stale_links(path, day, lines):
    """Outgoing peer links whose far end had closed (the socket in CLOSE-WAIT: a FIN
    arrived) while the broker still held them: when that was first sampled, the most
    bytes waiting unacknowledged in its send queue, and when and how the broker gave
    the link up (its "peer link down" line, matched by the local address)."""
    found = {}
    for t, pod, socks in sockets(path, day):
        for state, sendq, local, peer in socks:
            if not peer.endswith(":9192") or local.endswith(":9192") or state not in ("CLOSE-WAIT", "LAST-ACK"):
                continue
            k = (pod, local)
            s = found.setdefault(k, {"pod": pod, "local": local, "remote": peer, "first_close_wait_sample": None,
                                     "max_send_q": 0, "down_at": None, "down_error": None})
            if state == "CLOSE-WAIT" and s["first_close_wait_sample"] is None:
                s["first_close_wait_sample"] = fmt(t)
                s["_t0"] = t
            s["max_send_q"] = max(s["max_send_q"], sendq)
    for t, pod, rec in lines:
        if rec.get("msg") != "peer link down":
            continue
        local = rec.get("local")
        if not local:
            m = re.search(r"tcp (\S+)->", rec.get("error", ""))
            local = m.group(1) if m else None
        s = found.get((pod, local))
        if s and s["down_at"] is None:
            s["down_at"], s["down_error"] = fmt(t), rec.get("error")
            if "_t0" in s:
                s["seconds_from_first_close_wait_sample_to_down"] = round((t - s["_t0"]).total_seconds(), 3)
    out = []
    for s in found.values():
        s.pop("_t0", None)
        out.append(s)
    return sorted(out, key=lambda s: s["first_close_wait_sample"] or "")


def collapse(seq):
    """Runs of the same value: [first time, last time, value]."""
    out = []
    for t, v in seq:
        if out and out[-1][2] == v:
            out[-1][1] = t
        else:
            out.append([t, t, v])
    return out


def main(argv):
    if len(argv) < 3:
        sys.exit(__doc__)
    ev, out = argv[1], argv[2]
    bound_ms, label = 20000, ""
    if "--bound-ms" in argv:
        bound_ms = int(argv[argv.index("--bound-ms") + 1])
    if "--label" in argv:
        label = argv[argv.index("--label") + 1]
    reps = [summarise(d, bound_ms) for d in sorted(glob.glob(os.path.join(ev, "rep-*")), key=lambda d: int(d.rsplit("-", 1)[1]))]
    gaps = [r["longest_gap_ms"] for r in reps if r.get("longest_gap_ms") is not None]
    doc = {
        "label": label,
        "bound_ms": bound_ms,
        "repetitions": len(reps),
        "stalled": sum(1 for r in reps if r.get("stalled")),
        "longest_gaps_ms": gaps,
        "max_longest_gap_ms": max(gaps) if gaps else None,
        "acknowledged_records_lost": sum(r.get("acknowledged_records_lost") or 0 for r in reps),
        "duplicates": sum(r.get("duplicates") or 0 for r in reps),
        # A link held open for more than one election timeout (1 s) after its far end
        # closed is the condition behind the stall; how often each run had one:
        "reps_with_a_link_kept_over_1s_after_its_peer_closed": sum(
            1 for r in reps if any((x.get("seconds_from_first_close_wait_sample_to_down") or 0) > 1 for x in r.get("stale_links", []))),
        "longest_kept_after_peer_closed_s": max(
            [x.get("seconds_from_first_close_wait_sample_to_down") or 0 for r in reps for x in r.get("stale_links", [])] or [0]),
        "longest_seconds_between_replacements": max(
            [x for r in reps for x in r.get("seconds_between_replacements", [])] or [0]),
        "reps_with_two_or_more_replacements_in_the_longest_gap": sum(1 for r in reps if r.get("replacements_in_gap", 0) >= 2),
        "reps": reps,
    }
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1)
        fh.write("\n")
    print(f"{len(reps)} repetitions, {doc['stalled']} stalled (> {bound_ms} ms), longest gaps {gaps}; "
          f"{doc['reps_with_a_link_kept_over_1s_after_its_peer_closed']} with a link kept > 1 s after its peer closed "
          f"(longest {doc['longest_kept_after_peer_closed_s']} s)")


if __name__ == "__main__":
    main(sys.argv)
