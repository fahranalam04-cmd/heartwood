// A thin JavaScript face for the simulator's WebAssembly build (web/API.md).
//
//   import { loadSim } from "./sim.js";
//   const sim = await loadSim("dist/");          // needs dist/wasm_exec.js loaded first
//   const s = sim.create("7", "manual-3", "");   // seed as a string: it is 64-bit
//   s.run(500); s.crash(2, "torn"); s.run(500); s.restart(2); s.finish();
//   s.verdict().passed
//
// Every method is synchronous and returns parsed JSON; a refused call throws.

export async function loadSim(base = "dist/") {
  if (!globalThis.Go) throw new Error("load wasm_exec.js before sim.js");
  const go = new globalThis.Go();
  const ready = new Promise((resolve) => { globalThis.onHeartwoodSimReady = resolve; });
  const source = fetch(base + "sim.wasm");
  const { instance } = WebAssembly.instantiateStreaming
    ? await WebAssembly.instantiateStreaming(source, go.importObject)
    : await WebAssembly.instantiate(await (await source).arrayBuffer(), go.importObject);
  go.run(instance);
  await ready;
  const api = globalThis.heartwoodSim;
  return {
    profiles: () => JSON.parse(api.profiles()),
    plants: () => JSON.parse(api.plants()),
    create(seed, profile, plant = "") {
      const r = JSON.parse(api.create(String(seed), profile, plant));
      if (r.error) throw new Error(r.error);
      return new Session(api, r.id, r.info);
    },
  };
}

export class Session {
  constructor(api, id, info) { this.api = api; this.id = id; this.info = info; }
  call(op, args) {
    const r = JSON.parse(this.api.call(this.id, op, args === undefined ? "" : JSON.stringify(args)));
    if (r && r.error) throw new Error(`${op}: ${r.error}`);
    return r;
  }
  // Calls that change the run; each returns {now_ms, events, delivered, hash, finished}.
  step(n = 1) { return this.call("step", { n }); }
  run(ms, maxEvents = 0) { return this.call("run", { ms, max_events: maxEvents }); }
  runToEnd() { return this.call("run_to_end"); }
  finish() { return this.call("finish"); }
  crash(node, mode = "power") { return this.call("crash", { node, mode }); }
  restart(node) { return this.call("restart", { node }); }
  partition(nodes, oneWay = false) { return this.call("partition", { nodes, one_way: oneWay }); }
  heal() { return this.call("heal"); }
  slowDisk(node, ms) { return this.call("slow_disk", { node, ms }); }
  stallClock(node, ms) { return this.call("stall_clock", { node, ms }); }
  network(dropPct, dupPct, maxDelayMs) { return this.call("network", { drop_pct: dropPct, dup_pct: dupPct, max_delay_ms: maxDelayMs }); }
  // Calls that only read.
  state(messages = 50) { return this.call("state", { messages }); }
  events(since = 0, limit = 500) { return this.call("events", { since, limit }); }
  ops(since = 0, limit = 500) { return this.call("ops", { since, limit }); }
  log(node, group, from = 0, limit = 200) { return this.call("log", { node, group, from, limit }); }
  verdict(context = 25, limit = 50) { return this.call("verdict", { context, limit }); }
  inputs() { return this.call("inputs"); }
  close() { this.api.close(this.id); }
}
