// The simulator's WebAssembly build, run in a Web Worker so that a long call never
// holds the page's thread. Every call of the build is synchronous (web/API.md); this
// worker answers one request at a time and the page never has more than one tick
// outstanding, so the page keeps animating while the simulation advances in slices.
//
// Protocol: the page posts {id, type, ...args}; the worker answers {id, ok: true, r}
// or {id, ok: false, error}. While loading or replaying it also posts
// {type: "progress", phase, done, total} with no id.
//
// It is a classic worker because wasm_exec.js (copied from the Go distribution) is a
// classic script that defines globalThis.Go.
"use strict";
importScripts("../dist/wasm_exec.js");

let api = null; // globalThis.heartwoodSim once the Go program is running
let S = null; // the live session

const EVENTS_PER_FRAME = 700;

function parse(text) {
  const r = JSON.parse(text);
  if (r && r.error) throw new Error(r.error);
  return r;
}
function call(id, op, args) {
  try {
    return parse(api.call(id, op, args === undefined ? "" : JSON.stringify(args)));
  } catch (e) {
    throw new Error(`${op}: ${e.message}`);
  }
}

async function load({ total }) {
  const post = (done) => postMessage({ type: "progress", phase: "download", done, total });
  const res = await fetch("../dist/sim.wasm");
  if (!res.ok) throw new Error(`could not fetch the simulator (dist/sim.wasm): HTTP ${res.status}`);
  let done = 0;
  let last = 0;
  const counted = res.body.pipeThrough(new TransformStream({
    transform(chunk, ctl) {
      done += chunk.byteLength;
      const now = Date.now();
      if (now - last > 40) { last = now; post(done); }
      ctl.enqueue(chunk);
    },
  }));
  const go = new self.Go();
  const ready = new Promise((resolve) => { self.onHeartwoodSimReady = resolve; });
  let instance;
  const fresh = new Response(counted, { headers: { "Content-Type": "application/wasm" } });
  if (WebAssembly.instantiateStreaming) {
    ({ instance } = await WebAssembly.instantiateStreaming(fresh, go.importObject));
  } else {
    ({ instance } = await WebAssembly.instantiate(await fresh.arrayBuffer(), go.importObject));
  }
  post(done);
  postMessage({ type: "progress", phase: "start", done, total });
  go.run(instance);
  await ready;
  api = self.heartwoodSim;
  return { profiles: JSON.parse(api.profiles()), plants: JSON.parse(api.plants()), bytes: done };
}

// A session, with what the worker remembers between frames so each frame carries
// only what is new.
function open(seed, profile, plant) {
  const created = parse(api.create(String(seed), profile, plant || ""));
  return { id: created.id, info: created.info, seed: String(seed), profile, plant: plant || "",
    counts: [], lastEvent: 0, opsNext: 0, pending: [], flags: 0 };
}

function create({ seed, profile, plant }) {
  if (S) api.close(S.id);
  S = null;
  S = open(seed, profile, plant);
  return { info: S.info, frame: frame({ ops: true }) };
}

// Every call that changes the run goes through here, so the worker knows how many
// events had been delivered after each input (the time-travel view needs it).
function mutate(sess, op, args) {
  const r = call(sess.id, op, args);
  sess.counts.push(r.events);
  return r;
}

function frame(opts = {}) {
  const st = call(S.id, "state", { messages: 120 });
  const out = { state: st };
  // Events delivered since the last frame. If more arrived than a frame carries,
  // the frame carries the latest and says how many it skipped.
  const since = Math.max(S.lastEvent, st.events - EVENTS_PER_FRAME);
  const ev = call(S.id, "events", { since, limit: EVENTS_PER_FRAME });
  out.events = ev.events || [];
  out.skipped = since - S.lastEvent;
  S.lastEvent = ev.next;
  if (opts.ops) {
    // New operations, plus the recent ones still waiting for an answer.
    const oldestPending = S.pending.length ? Math.min(...S.pending) - 1 : S.opsNext;
    const from = Math.max(Math.min(oldestPending, S.opsNext), S.opsNext - 300, 0);
    const ops = call(S.id, "ops", { since: from, limit: 600 });
    out.ops = ops.ops || [];
    S.opsNext = Math.max(S.opsNext, ops.next);
    S.pending = ops.pending || [];
  }
  if (opts.logs) out.logs = readLogs(S, st, opts.logs.group, opts.logs.window || 40);
  if (st.invariant_flags !== S.flags || opts.verdict) {
    S.flags = st.invariant_flags;
    out.verdict = call(S.id, "verdict", { context: 12, limit: 40 });
  }
  return out;
}

function readLogs(sess, st, group, window) {
  let maxEnd = 0;
  for (const n of st.nodes) for (const g of n.groups || []) if (g.name === group) maxEnd = Math.max(maxEnd, g.log_end);
  const from = Math.max(0, maxEnd - window);
  const logs = {};
  for (const n of st.nodes) {
    try {
      logs[n.id] = call(sess.id, "log", { node: n.id, group, from, limit: window }).records || [];
    } catch (e) {
      logs[n.id] = null; // a node that is down has no open log
    }
  }
  return { group, from, to: maxEnd, nodes: logs };
}

function input({ op, args, view }) {
  const res = mutate(S, op, args);
  return { res, frame: frame(view || { ops: true }) };
}

function tick({ ms, step, view }) {
  const res = step ? mutate(S, "step", { n: step }) : mutate(S, "run", { ms });
  return { res, frame: frame(view) };
}

// Replays an input log (a shared link) into the live session, without reading
// anything between inputs.
// A frame without advancing the run (for a panel that needs fresh reads).
function look({ view }) {
  return { frame: frame(view || {}) };
}

function replay({ inputs, view }) {
  let res = null;
  inputs.forEach((inp, i) => {
    res = mutate(S, inp.op, inp.args);
    if (i % 50 === 0) postMessage({ type: "progress", phase: "replay", done: i, total: inputs.length });
  });
  return { res, frame: frame(view || { ops: true }) };
}

function finish({ view }) {
  const res = mutate(S, "finish");
  const f = frame(Object.assign({}, view, { ops: true }));
  return { res, frame: f, verdict: call(S.id, "verdict", { context: 25, limit: 50 }) };
}

function verdict({ context = 25, limit = 50 }) {
  return call(S.id, "verdict", { context, limit });
}

function events({ since, limit }) {
  return call(S.id, "events", { since, limit });
}

// What the e2e test and the "download" button export: the input log as the
// simulator itself records it, and the verdict with the default arguments (what
// cmd/simreplay records natively).
function exportRun() {
  const inputs = call(S.id, "inputs");
  const st = call(S.id, "state", { messages: 0 });
  return { seed: inputs.seed, profile: inputs.profile, plant: inputs.plant, inputs: inputs.inputs || [],
    hash: st.hash, finished: st.finished, now_ms: st.now_ms, events: st.events,
    verdict: st.finished ? call(S.id, "verdict") : null };
}

// Time travel: the run is a pure function of its inputs, so the state just after
// event `event` is rebuilt by replaying the inputs into a scratch session and
// stepping to that event. The live session is not touched.
function peek({ event, group, window }) {
  const inputs = call(S.id, "inputs").inputs || [];
  const counts = S.counts;
  let j = 0;
  while (j < counts.length && counts[j] < event) j++;
  const P = open(S.seed, S.profile, S.plant);
  try {
    for (let i = 0; i < j && i < inputs.length; i++) {
      mutate(P, inputs[i].op, inputs[i].args);
      if (i % 50 === 0) postMessage({ type: "progress", phase: "rewind", done: i, total: j });
    }
    let exact = true;
    let st = call(P.id, "state", { messages: 0 });
    if (j < inputs.length && st.events < event) {
      const op = inputs[j].op;
      if (op === "run" || op === "step") {
        // One step can deliver more than one event (web/API.md says n events; the
        // count is of the simulator's loop turns), so step one at a time.
        let at = st.events;
        for (let guard = 0; at < event && guard < 100000; guard++) at = mutate(P, "step", { n: 1 }).events;
      } else {
        mutate(P, op, inputs[j].args); // the event was delivered inside finish: show where finish ended
        exact = false;
      }
    }
    st = call(P.id, "state", { messages: 120 });
    const around = call(P.id, "events", { since: Math.max(0, st.events - 30), limit: 30 });
    return { state: st, events: around.events || [], logs: readLogs(P, st, group, window || 40), exact, event };
  } finally {
    api.close(P.id);
  }
}

const handlers = { load, create, input, tick, look, replay, finish, verdict, events, export: exportRun, peek };

self.onmessage = async (e) => {
  const { id, type } = e.data;
  try {
    if (type !== "load" && !api) throw new Error("the simulator is not loaded yet");
    if (type !== "load" && type !== "create" && !S) throw new Error("no session");
    const r = await handlers[type](e.data);
    postMessage({ id, ok: true, r });
  } catch (err) {
    postMessage({ id, ok: false, error: String((err && err.message) || err) });
  }
};
