// The browser build replays the native runs: for every scenario cmd/simreplay
// played natively (every input with the result it got), run the same inputs
// through the WebAssembly build's JavaScript API and require the same result for
// every call and the same verdict. Run by scripts/wasm.sh.
//
//   node web/test/determinism.mjs <dist dir> <played.json> <out.json>
//
// The Go program is driven from here rather than by Go's wasm_exec_node.js, which
// treats a Go program that waits for calls as deadlocked when Node has nothing
// left to do; this script ends it with heartwoodSim.exit().
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";

const [dist, playedPath, outPath] = process.argv.slice(2);
if (!outPath) {
  console.error("usage: node determinism.mjs <dist dir> <played.json> <out.json>");
  process.exit(2);
}
createRequire(import.meta.url)(path.resolve(dist, "wasm_exec.js")); // defines globalThis.Go

const go = new globalThis.Go();
const ready = new Promise((resolve) => { globalThis.onHeartwoodSimReady = resolve; });
const { instance } = await WebAssembly.instantiate(fs.readFileSync(path.join(dist, "sim.wasm")), go.importObject);
const finished = go.run(instance);
await ready;
const sim = globalThis.heartwoodSim;

// Both sides go through JSON.parse and JSON.stringify here, so number formatting
// cannot differ between them.
const norm = (v) => JSON.stringify(typeof v === "string" ? JSON.parse(v) : v);

const played = JSON.parse(fs.readFileSync(playedPath, "utf8"));
const results = [];
let failures = 0;
const resultBytes = {};
for (const p of played) {
  const created = JSON.parse(sim.create(p.seed, p.profile, p.plant || ""));
  if (created.error) throw new Error(`${p.name}: ${created.error}`);
  const id = created.id;
  let mismatches = 0;
  let firstMismatch = null;
  p.inputs.forEach((input, i) => {
    const out = sim.call(id, input.op, input.args ? JSON.stringify(input.args) : "");
    (resultBytes[input.op] ??= []).push(out.length);
    if (norm(out) !== norm(p.results[i])) {
      mismatches++;
      firstMismatch ??= { input: i, op: input.op, native: p.results[i], wasm: JSON.parse(out) };
    }
  });
  const verdict = sim.call(id, "verdict", "");
  (resultBytes.verdict ??= []).push(verdict.length);
  for (const [op, args] of [["state", '{"messages":50}'], ["events", '{"limit":500}'], ["ops", '{"limit":500}']]) {
    (resultBytes[op] ??= []).push(sim.call(id, op, args).length);
  }
  const v = JSON.parse(verdict);
  const verdictSame = norm(verdict) === norm(p.verdict);
  const ok = mismatches === 0 && verdictSame && v.hash === p.hash;
  if (!ok) failures++;
  results.push({ name: p.name, slice_ms: p.slice_ms, inputs: p.inputs.length, events: v.stats.Events, virtual_ms: v.stats.VirtualMs,
    native_hash: p.hash, wasm_hash: v.hash, calls_differing: mismatches, verdict_same: verdictSame, same: ok,
    ...(firstMismatch ? { first_difference: firstMismatch } : {}) });
  console.log(`${ok ? "same" : "DIFFERENT"}  ${p.name}, slices ${p.slice_ms} ms: ${p.inputs.length} calls, ` +
    `${v.stats.Events} events, native ${p.hash}, wasm ${v.hash}`);
  sim.close(id);
}
sim.exit();
await finished;

const summary = {};
for (const [op, sizes] of Object.entries(resultBytes)) {
  summary[op] = { calls: sizes.length, max_result_bytes: Math.max(...sizes) };
}
fs.writeFileSync(outPath, JSON.stringify({ node: process.version, runs: results, runs_same: results.length - failures,
  runs_different: failures, result_sizes: summary }, null, 2) + "\n");
if (failures > 0) {
  console.error(`${failures} of ${results.length} runs differ between the native and the WebAssembly build`);
} else {
  console.log(`all ${results.length} runs identical in the native and the WebAssembly build`);
}
// Exit now: the Go runtime may still have a timer armed, which would try to resume
// the program that has just ended.
process.exit(failures > 0 ? 1 : 0);
