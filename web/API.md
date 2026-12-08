# The simulator in the browser: API

Heartwood's deterministic cluster simulator (`internal/sim`, docs/DESIGN.md 9) built for
`GOOS=js GOARCH=wasm`. Same code as the native simulator, same results: the check in
`scripts/wasm.sh` replays native runs through this API under Node and requires every
call's result and the verdict to be identical.

```sh
scripts/wasm.sh                          # builds web/dist/sim.wasm and runs the check
python -m http.server -d web 8000        # any static server; the page fetches the .wasm
# open http://localhost:8000/lab.html?seed=7&profile=manual-3   (add &plant=ack-before-quorum)
# the demo page, web/index.html, runs the build in a Web Worker (web/app/worker.js)
```

The build is **6,944,905 bytes, 1,813,121 gzipped**[^size]. Most of it is the generated Kafka
codec (`kmsg`) and `fmt`, which the simulated brokers and clients use as the real ones do.

## Loading

```html
<script src="dist/wasm_exec.js"></script>   <!-- copied from Go's lib/wasm by scripts/wasm.sh -->
<script type="module">
  import { loadSim } from "./sim.js";
  const sim = await loadSim("dist/");
  const s = sim.create("7", "manual-3");
  s.run(1000); s.crash(2, "torn"); s.run(500); s.restart(2); s.finish();
  console.log(s.verdict().passed);
</script>
```

`web/sim.js` is a thin wrapper. Underneath, the Go program installs one global object,
`heartwoodSim`, whose functions take and return strings:

| Function | Returns |
|---|---|
| `create(seed, profile, plant)` | `{"id": n, "info": {...}}` or `{"error": "..."}` |
| `call(id, op, argsJSON)` | the call's result as JSON, or `{"error": "..."}` |
| `close(id)` | `{}`; forgets the session |
| `profiles()`, `plants()` | what `create` accepts |
| `exit()` | lets the Go program end (Node scripts call it last) |

Seeds are unsigned 64-bit decimal strings and hashes 16 hex digits: a JavaScript number
cannot hold 64 bits exactly. Every result is one JSON string, parsed once by the caller.
All calls are synchronous: a long `run` holds the page's thread for its duration, so the
test page (`web/lab.html`) advances in slices of 25 virtual ms; the demo page
(`web/index.html`) makes its calls from a Web Worker so the page never waits on one.

## Sessions

`create` builds a cluster of the profile: every node booted on an empty simulated disk,
the simulated clients (an admin creating the data topic, producers, fetchers, offset
committers and readers) about to begin, no event delivered yet.

Profiles: `manual-3` and `manual-5` have clients and no scheduled faults, so every fault
is yours; `calm-3` is the healthy baseline; `crashes-3`, `network-3`, `everything-5` and
`clocks-3` are the campaign's profiles, which also inject faults of their own, drawn from
the seed. Planted bugs: the seven of the campaign's negative control plus `map-order`, the
determinism check's control (with it, two runs of one seed can differ).

A session is a pure function of its seed, profile, planted bug and **input log**: the
calls that change the run, in order. `call(id, "inputs")` returns the log; replaying it
into a new session with the same seed, profile and plant gives the same run, in the
browser or natively (`internal/simapi.Replay`). Calls that only read change nothing; a
test makes every read call between every input and compares hashes.

## Calls that change the run

Each returns where the run is: `{"now_ms", "events", "delivered", "hash", "finished"}`;
`events` counts events delivered since the start, `delivered` those this call delivered,
and `hash` is the running FNV-1a hash over every event delivered and every output
produced (after `finish`, the final hash, which also covers every disk byte).

| op | arguments | what it does | cost |
|---|---|---|---|
| `step` | `{"n": 1}` | delivers the next n events | n events |
| `run` | `{"ms": 100, "max_events": 0}` | delivers every event due in the next `ms` virtual milliseconds and leaves the clock at the end of that span (or stops after `max_events`) | the events in the span: a `calm-3` cluster delivers about 3,800 per virtual second[^rate] |
| `run_to_end` | none | the profile's own fault phase from where the run is, then `finish`: with no call before it, exactly the run `sim.Run` makes | the profile's whole run (16,396 events for `calm-3` seed 1[^rate]) |
| `finish` | none | ends the fault phase: heals every link, restarts every node, lets every clock run, stops new client work, waits up to 20 virtual seconds for the cluster to converge, reads every partition back and judges | up to 20 virtual seconds of events, plus reading every log on every node |
| `crash` | `{"node": 2, "mode": "power"}` | kills a node. Its disk keeps what was synced and, of the rest: `power` an arbitrary part (drawn from the seed), `torn` the same with garbage after it, `lose-unsynced` none of it | the node's files |
| `restart` | `{"node": 2}` | boots a crashed node on what its disk kept (recovery runs) | the node's logs |
| `partition` | `{"nodes": [1], "one_way": false}` | the listed nodes stop hearing the others and the others them (with `one_way`, only what the listed nodes send is lost); adds to any cut in place | constant |
| `heal` | none | every link restored | constant |
| `slow_disk` | `{"node": 1, "ms": 300}` | the node handles nothing for `ms`, then everything that arrived, in order | constant |
| `stall_clock` | `{"node": 3, "ms": 800}` | the node's clock stands still for `ms` while it goes on handling messages; afterwards it stays behind by that much | constant |
| `network` | `{"drop_pct": 5, "dup_pct": 5, "max_delay_ms": 20}` | from now on, that share of messages is lost or delivered twice, and each is delayed by 1 ms to `max_delay_ms` | constant |

A refused call (a node that is already down, an unknown mode) returns an error, changes
nothing and is not logged. After `finish` every call that changes the run is refused.

## Calls that only read

| op | arguments | returns | cost |
|---|---|---|---|
| `state` | `{"messages": 50}` | virtual time, events, hash; per node: up or down, incarnation, its own clock, slow disk or stalled clock, and per Raft group its role, leader, term, log start and end, synced offset, high watermark and size; cut links; network settings; the number of messages in flight and the first `messages` of them in delivery order; client and fault counters | sorts the event queue: proportional to the events queued (a few hundred) |
| `events` | `{"since": 0, "limit": 500}` | delivered events with index above `since`, each with its virtual time, kind, node, sender and a description; `next` is the `since` of the following read | proportional to `limit` |
| `ops` | `{"since": 0, "limit": 500}` | client operations (request, node, when sent, when answered, outcome) with id above `since`, and the ids still pending, whose outcome a later read fills in | proportional to `limit` plus all operations, for the pending list |
| `log` | `{"node": 1, "group": "sim-data-0", "from": 0, "limit": 200}` | the records of one Raft group's log on one node: offset, leader epoch, key, value size (groups: `metadata`, `sim-data-N`, `__consumer_offsets-N`) | reads the log from `from` |
| `verdict` | `{"context": 25, "limit": 50}` | `finished`, `converged`, `passed`, the violations, and the first `limit` invariant flags (`flags_total` counts all), each with the event it is about (for an acknowledged record missing from the final log, the event in which the acknowledgement arrived), the event at which it was found, and the `context` events up to the first | proportional to `limit` times `context` |
| `info` | none | seed, profile parameters, planted bug | constant |
| `inputs` | none | the input log | proportional to its length |

Largest results seen in the check's runs[^sizes]: `state` with 50 messages 4,794 bytes,
`events` with 500 events 51,758 bytes, `ops` with 500 operations 98,805 bytes, and
`verdict` 142,305 bytes for a run with the planted bug (the first 50 of its flags, each
with 25 events of context), against at most 90 bytes for any call that changes the run.

There are no wall-clock timings here: in this project timings are taken only through
`scripts/bench.sh`, under its machine-load rules, and the browser build has not been
through it. The costs above are what each call does, in events and bytes.

## The check

`scripts/wasm.sh` (also run by `scripts/test.sh` and by the `wasm` CI job):

1. builds `web/dist/sim.wasm` and copies `wasm_exec.js` from the Go installation;
2. plays `web/test/scenarios.json` natively with `cmd/simreplay`: two whole profile
   runs whose hashes are pinned in `internal/sim/golden_test.go`, a script with every
   kind of manual fault cut into slices of 7, 50 and 500 ms, and a script cutting off
   each node in turn with a stalled clock and a crash, with and without the planted bug
   `ack-before-quorum` (which must break invariant 1), each at two slice sizes;
3. has Node (`web/test/determinism.mjs`) replay every input through this API and
   compare every result and the verdict with the native ones.

Last run: 9 of 9 runs identical, native and WebAssembly[^same].

[^size]: `reports/wasm.json`: `wasm_bytes`, `wasm_gzip_bytes`.
[^rate]: `reports/wasm.json`: `native_vs_wasm.runs[0]` (16,396 events in 4,282 virtual ms).
[^sizes]: `reports/wasm.json`: `native_vs_wasm.result_sizes`.
[^same]: `reports/wasm.json`: `native_vs_wasm.runs_same`, `native_vs_wasm.runs_different`.
