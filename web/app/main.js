// Heartwood's demo page: drives the simulator (in a worker, see worker.js) and draws
// what it returns. Nothing on the stage is scripted animation of a pretend cluster:
// every frame is a `state` and the `events` delivered since the last one.
import { Engine } from "./engine.js";
import { Scene } from "./scene.js";
import { Timeline } from "./timeline.js";
import { LogView, Feed, Ops } from "./panels.js";
import { renderVerdict, INVARIANTS } from "./verdict.js";
import { SCENARIOS } from "./scenarios.js";
import { runURL, readFragment, toScenario } from "./share.js";

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const fmt = (n) => Number(n).toLocaleString("en");

// Speeds are virtual milliseconds per real second (real time is 1000), and each
// tick runs a fixed slice so the input log stays regular.
const SPEEDS = [
  { label: "1/100", vms: 10, slice: 1 },
  { label: "1/40", vms: 25, slice: 1 },
  { label: "1/20", vms: 50, slice: 2 },
  { label: "1/10", vms: 100, slice: 4 },
  { label: "1/4", vms: 250, slice: 10 },
  { label: "1×", vms: 1000, slice: 25 },
];
const DEFAULT_SPEED = 2;
const SCENARIO_SPEED = 3;
const LAG_S = 0.45; // the stage runs this far (real seconds) behind the simulation so drops can travel
const CAP_MS = 45000; // a manual run grows the simulator's memory with every event it traces
const CRASH_LABEL = { power: "power cut", torn: "torn write", "lose-unsynced": "lost every unsynced write" };

const reduced = () => matchMedia("(prefers-reduced-motion: reduce)").matches;

const app = {
  engine: null, profiles: [], plants: [], facts: null,
  run: null, playing: false, speed: DEFAULT_SPEED, frames: [], simNow: 0, dispNow: 0,
  st: null, inflight: null, scenario: null, hold: 0, peek: null, plugMode: "power", focus: "sim-data-0",
  ticks: 0, lastURL: "", urlTimer: 0, verdictOpen: false,
};

// ------------------------------------------------------------------ setup
const stage = $("stage");
const scene = new Scene($("scene"), $("hits"), {
  menu: (id, byKey) => openMenu(id, byKey),
  plug: (id) => crash(id, app.plugMode),
  isolate: (id) => doInput("partition", { nodes: [id], one_way: $("oneway").checked }),
  shake: () => { stage.classList.remove("shake"); void stage.offsetWidth; stage.classList.add("shake"); },
  background: () => closeMenu(),
});
const timeline = new Timeline($("timeline"), $("tltip"), (m) => {
  if (m.event) peek(m.event, m.label);
});
const logs = new LogView($("logs"));
const feed = new Feed($("feed"), $("evfilters"), (i) => peek(i, `event ${i}`));
const ops = new Ops($("ops"), $("opstats"));

function toast(text, bad = false, ms = 2600) {
  const t = $("toast");
  t.textContent = text;
  t.classList.toggle("bad", bad);
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), ms);
}

function loaderText(html) { $("ltext").innerHTML = html; }

// ------------------------------------------------------------------ boot
async function boot() {
  buildSpeeds();
  buildScenarioCards();
  wireControls();
  app.engine = new Engine();
  app.engine.onfatal = (e) => fail(e);
  app.engine.onprogress = (p) => {
    if (p.phase === "download") {
      const f = p.total ? p.done / p.total : 0;
      window.__loader?.set(Math.min(0.95, f));
      loaderText(`<b>Growing the simulator</b><br>${(p.done / 1048576).toFixed(1)} MB${p.total ? ` of ${(p.total / 1048576).toFixed(1)} MB` : ""} of WebAssembly`);
    } else if (p.phase === "start") {
      window.__loader?.set(1);
      loaderText("<b>Starting the Go runtime</b><br>in a Web Worker");
    } else if (p.phase === "replay" || p.phase === "rewind") {
      const msg = p.phase === "replay" ? "Replaying the shared run" : "Rewinding: replaying the input log";
      loaderText(`<b>${msg}</b><br>input ${fmt(p.done)} of ${fmt(p.total)}`);
      if (p.phase === "rewind") $("peekbar").textContent = `${msg}… ${fmt(p.done)} of ${fmt(p.total)}`;
    }
  };
  const [facts, manifest] = await Promise.all([getJSON("facts.json"), getJSON("dist/manifest.json")]);
  app.facts = facts;
  renderFacts();
  const total = (manifest && manifest.wasm_bytes) || (facts && facts.facts.wasm_bytes.value) || 0;
  let loaded;
  try {
    loaded = await app.engine.call("load", { total });
  } catch (e) {
    return fail(e);
  }
  app.profiles = loaded.profiles;
  app.plants = loaded.plants;
  fillSelects();
  const shared = await readFragment(location.hash).catch((e) => { toast("Could not read the shared run: " + e.message, true, 5000); return null; });
  if (shared) {
    await startRun({ ...shared, autoplay: false, shared: true });
  } else {
    await startRun({ seed: "7", profile: "manual-3", plant: "", autoplay: !reduced() });
    scene.hintUntil = performance.now() + 16000;
  }
  $("loader").classList.add("gone");
  requestAnimationFrame(loop);
}

async function getJSON(path) {
  try {
    const r = await fetch(path);
    return r.ok ? await r.json() : null;
  } catch {
    return null;
  }
}

function fail(e) {
  console.warn(e);
  $("loader").classList.remove("gone");
  loaderText(`<b>The simulator could not start</b><div class="lerr">${esc(e.message || e)}</div>`);
}

// ------------------------------------------------------------------ runs
async function startRun({ seed, profile, plant, inputs = [], autoplay = true, scenario = null, shared = false, focus }) {
  closeMenu();
  hideVerdict();
  endPeek(false);
  setPlaying(false);
  scene.hintUntil = 0;
  await idle();
  app.scenario = scenario ? { def: scenario, step: 0, mem: {}, done: false } : null;
  app.run = { seed: String(seed), profile, plant: plant || "", runSum: 0, finished: false, n: 0, flags: new Set(), verdict: null };
  app.frames = [];
  app.simNow = 0;
  app.dispNow = 0;
  app.hold = 0;
  feed.reset(); ops.reset(); timeline.reset();
  let r;
  try {
    r = await call("create", { seed: app.run.seed, profile, plant: app.run.plant });
  } catch (e) {
    toast(e.message, true, 5000);
    return;
  }
  app.run.n = r.info.profile.Nodes;
  scene.setCluster(app.run.n);
  app.focus = focus || (scenario && scenario.focus) || "sim-data-0";
  scene.setFocus(app.focus);
  $("seed").value = app.run.seed;
  $("profile").value = profile;
  $("plant").value = app.run.plant;
  describePlant();
  buildSplit();
  renderRunId();
  frame(r.frame, true);
  if (inputs.length) {
    $("loader").classList.remove("gone");
    try {
      const rr = await call("replay", { inputs, view: view(true) });
      for (const inp of inputs) if (inp.op === "run") app.run.runSum += inp.args.ms;
      noteReplayed(inputs);
      frame(rr.frame, true);
      if (rr.res && rr.res.finished) {
        app.run.finished = true;
        const v = await call("verdict", { context: 25, limit: 50 });
        showVerdict(v);
      }
      if (shared) toast(`Replayed ${fmt(inputs.length)} inputs from the link: hash ${rr.res.hash}`, false, 4000);
    } catch (e) {
      toast("The shared run could not be replayed: " + e.message, true, 6000);
    }
    $("loader").classList.add("gone");
  }
  setCaption();
  scheduleURL(true);
  if (autoplay) setPlaying(true);
}

function noteReplayed(inputs) {
  let t = 0;
  for (const inp of inputs) {
    if (inp.op === "run") { t += inp.args.ms; continue; }
    if (inp.op === "step") continue;
    timeline.add({ t, kind: "input", op: inp.op, label: describeInput(inp.op, inp.args) });
    feed.note(describeInput(inp.op, inp.args), t);
  }
}

// Every worker call goes through here so the page knows when the worker is busy.
function call(type, args) {
  const p = app.engine.call(type, args);
  const settled = p.then(() => {}, () => {}).then(() => { if (app.inflight === settled) app.inflight = null; });
  app.inflight = settled;
  return p;
}
async function idle() { while (app.inflight) await app.inflight; }

function view(force) {
  const tab = activeTab();
  app.ticks++;
  const v = {};
  if (force || tab === "ops" || app.ticks % 4 === 0) v.ops = true;
  if (force || (tab === "logs" && app.ticks % 2 === 0)) v.logs = { group: app.focus, window: logWindow() };
  return v;
}
const logWindow = () => (innerWidth < 560 ? 24 : 40);

// A frame from the worker: its events become travelling drops now; its state is
// applied when the stage's clock reaches it.
function frame(f, instant = false) {
  if (!f) return;
  const st = f.state;
  app.simNow = st.now_ms;
  app.latest = st;
  if (!app.st) app.st = st;
  if (f.events && f.events.length) {
    feed.push(f.events);
    if (!instant) scene.addEvents(f.events, travel());
  }
  if (f.ops) { ops.push(f.ops); scene.clientKinds = ops.kinds(); }
  if (f.verdict) liveFlags(f.verdict);
  if (f.logs) app.pendingLogs = f.logs;
  if (instant || reduced()) {
    app.frames = [];
    app.dispNow = app.simNow;
    apply(st, !instant);
  } else {
    app.frames.push(st);
  }
}

function travel() { return Math.max(1, SPEEDS[app.speed].vms * LAG_S * 0.92); }

function apply(st, fx = true) {
  app.st = st;
  if (app.peek) return;
  const evs = scene.update(st, fx) || [];
  for (const e of evs) {
    if (e.kind === "elected") {
      timeline.add({ t: st.now_ms, kind: "elect", label: `node ${e.node} elected leader of ${e.group}, term ${e.term}`, event: st.events });
      toast(`Node ${e.node} elected leader of ${e.group} · term ${e.term}`);
    }
  }
  $("vtime").textContent = `${fmt(Math.round(st.now_ms))} ms`;
  $("vsub").textContent = `${fmt(st.events)} events · ${st.messages_in_flight} in flight`;
  $("hash").textContent = st.hash;
  if (app.pendingLogs) { logs.render(app.pendingLogs, st); app.pendingLogs = null; }
  ops.render(st);
  syncNetwork(st);
  if (st.nodes) fillFocus(st);
}

function liveFlags(v) {
  for (const f of v.flags || []) {
    const key = f.event + ":" + f.text;
    if (app.run.flags.has(key)) continue;
    app.run.flags.add(key);
    timeline.add({ t: f.t_ms, kind: "flag", label: `invariant ${f.invariant}: ${(INVARIANTS[f.invariant] || ["?"])[0]}`, event: f.event });
    feed.flag(f);
    if (app.run.flags.size === 1 && !app.run.finished) toast(`⚑ The checker flagged invariant ${f.invariant} at event ${f.event}`, true, 4000);
  }
  renderRunId(v.flags_total);
}

// ------------------------------------------------------------------ the loop
let lastT = performance.now();
function loop(t) {
  requestAnimationFrame(loop);
  const dt = Math.min(100, t - lastT);
  lastT = t;
  const sp = SPEEDS[app.speed];
  const lagV = sp.vms * LAG_S;
  if (reduced()) app.dispNow = app.simNow;
  else if (app.playing && !app.hold) app.dispNow += (dt * sp.vms) / 1000;
  else app.dispNow += Math.max((dt * sp.vms) / 1000, (app.simNow - app.dispNow) * Math.min(1, dt / 160));
  if (app.dispNow > app.simNow) app.dispNow = app.simNow;
  if (app.simNow - app.dispNow > lagV * 3) app.dispNow = app.simNow - lagV;
  while (app.frames.length && app.frames[0].now_ms <= app.dispNow + 1e-6) apply(app.frames.shift());
  if (app.hold && t > app.hold) app.hold = 0;
  pump(lagV);
  scene.draw(app.dispNow, dt);
  timeline.now = Math.max(app.simNow, timeline.now);
  timeline.disp = app.peek ? app.dispNow : app.dispNow;
  timeline.draw(scene.col, scene.fontMono);
  if (t - (loop.feedT || 0) > 250) { loop.feedT = t; if (activeTab() === "events") feed.render(); if (activeTab() === "ops") ops.render(app.st); }
}

function pump(lagV) {
  if (!app.run || app.inflight || app.peek || app.run.finished || app.hold) return;
  const sc = app.scenario;
  const next = sc && !sc.done ? sc.def.steps[sc.step] : null;
  if (next && next.at <= app.run.runSum) { scenarioStep(); return; }
  if (!app.playing) return;
  if (app.simNow - app.dispNow > lagV) return;
  let ms = SPEEDS[app.speed].slice;
  if (next) ms = Math.min(ms, next.at - app.run.runSum);
  if (app.run.runSum + ms > CAP_MS) {
    setPlaying(false);
    toast(`This run has reached ${CAP_MS / 1000} virtual seconds: finish and judge it, or start a new one.`, false, 5000);
    return;
  }
  tick(ms);
}

async function tick(ms, step) {
  try {
    const r = await call("tick", step ? { step, view: view() } : { ms, view: view() });
    if (!step) app.run.runSum += ms;
    frame(r.frame);
  } catch (e) {
    setPlaying(false);
    toast(e.message, true, 5000);
  }
}

function setPlaying(on) {
  if (on && (!app.run || app.run.finished)) on = false;
  app.playing = on;
  $("play").setAttribute("aria-label", on ? "Pause (space)" : "Play (space)");
  $("playicon").setAttribute("d", on ? "M5 4h3.5v12H5zM11.5 4H15v12h-3.5z" : "M6 4l10 6-10 6z");
  if (!on) scheduleURL();
}

// ------------------------------------------------------------------ inputs
function describeInput(op, a = {}) {
  switch (op) {
    case "crash": return `pulled the plug on node ${a.node} (${CRASH_LABEL[a.mode] || a.mode})`;
    case "restart": return `restarted node ${a.node}`;
    case "partition": return `cut off node${a.nodes.length > 1 ? "s" : ""} ${a.nodes.join(", ")}${a.one_way ? " (one way: what they send is lost)" : ""}`;
    case "heal": return "mended every link";
    case "slow_disk": return `slowed node ${a.node}'s disk for ${a.ms} ms`;
    case "stall_clock": return `stopped node ${a.node}'s clock for ${a.ms} ms`;
    case "network": return `network: ${a.drop_pct}% lost, ${a.dup_pct}% duplicated, up to ${a.max_delay_ms} ms delay`;
    case "finish": return "finished: healed, settled and judged";
    default: return op;
  }
}

async function doInput(op, args, quiet = false) {
  if (!app.run) return null;
  if (app.run.finished) { toast("This run has been judged. Start a new run to break something else."); return null; }
  if (app.peek) endPeek();
  await idle();
  try {
    const r = await call("input", { op, args, view: view(true) });
    const label = describeInput(op, args);
    timeline.add({ t: r.res.now_ms, kind: "input", op, label, event: r.res.events });
    feed.note(label, r.res.now_ms, undefined);
    if (op === "crash") { const nd = scene.nodes.get(args.node); if (nd) nd.downMode = CRASH_LABEL[args.mode]; }
    if (!quiet) toast(label.charAt(0).toUpperCase() + label.slice(1));
    frame(r.frame, false);
    scheduleURL();
    return r;
  } catch (e) {
    toast(e.message.replace(/^\w+: /, ""), true);
    return null;
  }
}
const crash = (node, mode) => doInput("crash", { node, mode });

async function step() {
  if (!app.run || app.run.finished) return;
  setPlaying(false);
  await idle();
  await tick(0, 1);
}

async function judge() {
  if (!app.run) return;
  if (app.run.finished) { if (app.run.verdict) showVerdict(app.run.verdict); return; }
  setPlaying(false);
  if (app.peek) endPeek();
  await idle();
  $("judge").disabled = true;
  $("judge").textContent = "Healing, settling, judging…";
  try {
    const r = await call("finish", { view: view(true) });
    app.run.finished = true;
    timeline.add({ t: r.res.now_ms, kind: "finish", op: "finish", label: "finish: heal, settle, read back, judge", event: r.res.events });
    feed.note(describeInput("finish"), r.res.now_ms);
    frame(r.frame, true);
    liveFlags(r.verdict);
    showVerdict(r.verdict);
    scheduleURL(true);
  } catch (e) {
    toast(e.message, true, 5000);
  } finally {
    $("judge").disabled = false;
    $("judge").textContent = "Finish and judge";
  }
}

// ------------------------------------------------------------------ scenarios
function buildScenarioCards() {
  const box = document.querySelector(".scenarios");
  SCENARIOS.forEach((s, i) => {
    const b = document.createElement("button");
    b.type = "button";
    b.className = "scn" + (s.bug ? " bug" : "");
    b.dataset.scn = s.id;
    b.innerHTML = `<i>${i + 1}</i><b>${esc(s.title)}</b><span>${esc(s.teaser)}</span>
      <em class="tag${s.bug ? "" : " ok"}">${s.bug ? "planted bug: " + esc(s.plant) : "no bug: should pass"}</em>`;
    b.addEventListener("click", () => playScenario(s));
    box.appendChild(b);
  });
}

async function playScenario(def, plantOverride) {
  const d = plantOverride === undefined ? def : { ...def, plant: plantOverride, cleanOf: def.id };
  document.querySelectorAll(".scn").forEach((b) => b.classList.toggle("on", b.dataset.scn === def.id));
  setSpeed(Math.max(app.speed, SCENARIO_SPEED) === 5 ? 5 : SCENARIO_SPEED);
  await startRun({ seed: d.seed, profile: d.profile, plant: d.plant, scenario: d, autoplay: true, focus: d.focus });
  stage.scrollIntoView({ behavior: reduced() ? "auto" : "smooth", block: "nearest" });
}

async function scenarioStep() {
  const sc = app.scenario;
  const s = sc.def.steps[sc.step];
  sc.step++;
  if (s.finish) {
    sc.done = true;
    setCaption(s.say, sc);
    await judge();
    return;
  }
  if (s.act) {
    const [op, args] = s.act(app.latest, sc.mem);
    const r = await doInput(op, args, true);
    if (!r) { sc.done = true; return; }
  }
  setCaption(typeof s.say === "function" ? s.say(sc.mem) : s.say, sc);
  if (s.act && !reduced()) app.hold = performance.now() + 1400;
  if (sc.step >= sc.def.steps.length) sc.done = true;
}

function setCaption(html, sc = app.scenario) {
  const el = $("caption");
  if (!html) {
    html = `This is a live three-broker cluster, simulated in your browser. <b>Click a broker</b> to crash it, restart it or stop its clock; <b>pull its plug</b> out by dragging; <b>drag a broker away</b> to cut it off. Plant a bug under <b>Break it</b>, then press <b>Finish and judge</b>.`;
    sc = null;
  }
  const dots = sc ? `<div class="steps" aria-hidden="true">${sc.def.steps.map((_, i) => `<i class="${i < sc.step ? "done" : ""}"></i>`).join("")}</div>` : "";
  el.innerHTML = `<span class="badge">${sc ? esc(sc.def.title.split(":")[0]) : "how to play"}</span><div><p>${html}</p>${dots}</div>`;
  el.classList.remove("fresh"); void el.offsetWidth; el.classList.add("fresh");
}

// ------------------------------------------------------------------ verdict
function showVerdict(v) {
  app.run.verdict = v;
  const sc = app.scenario;
  let why = "";
  let replayOther = "";
  if (sc) {
    const def = sc.def;
    const caught = Object.keys(groupBroken(v)).map((k) => `${k} (${(INVARIANTS[k] || ["?"])[0].toLowerCase()})`);
    if (def.plant && !v.passed) {
      why = `The planted bug <b>${esc(def.plant)}</b> broke invariant${caught.length > 1 ? "s" : ""} ${esc(caught.join(", "))}. Same seed, same faults, same moments, without the bug: the run should pass.`;
      replayOther = "Same scenario, bug switched off";
    } else if (def.plant && v.passed) {
      why = `This run passed even with <b>${esc(def.plant)}</b> planted.`;
    } else if (def.cleanOf) {
      why = v.passed ? "Without the bug the same scenario passes: the checker is not simply failing everything that has faults." : "";
      replayOther = "Put the bug back";
    } else {
      why = v.passed ? "A crash of the leader cost nothing acknowledged: it was on a majority before anyone was told." : "";
    }
  } else if (app.run.plant) {
    why = v.passed ? `The bug <b>${esc(app.run.plant)}</b> was planted, but these faults did not expose it. Try cutting off the leader, or a guided scenario.` : "";
  }
  if (sc) setCaption((why || (v.passed ? "Passed." : "Caught.")) + ` Same inputs, same hash: <code>${esc(v.hash)}</code>, in this page and in the native Go build.`, { ...sc, step: sc.def.steps.length });
  renderVerdict($("verdict"), v, { why, replayOther });
  app.verdictOpen = true;
  if (!v.passed) {
    stage.classList.remove("shake"); void stage.offsetWidth; if (!reduced()) stage.classList.add("shake");
    stage.classList.add("broken");
    scene.shatter();
  } else {
    scene.celebrate();
  }
  $("verdict").querySelector("[data-close]")?.focus({ preventScroll: true });
}
function groupBroken(v) {
  const b = {};
  for (const t of v.violations || []) b[t.split(":")[0]] = 1;
  for (const f of v.flags || []) b[f.invariant] = 1;
  return b;
}
function hideVerdict() { $("verdict").hidden = true; app.verdictOpen = false; stage.classList.remove("broken"); }

$("verdict").addEventListener("click", (e) => {
  const t = e.target.closest("button");
  if (e.target === $("verdict")) return hideVerdict();
  if (!t) return;
  if (t.dataset.close !== undefined) hideVerdict();
  else if (t.dataset.peek) peek(Number(t.dataset.peek), `flag at event ${t.dataset.peek}`);
  else if (t.dataset.copy !== undefined) copyLink(t);
  else if (t.dataset.again !== undefined) { hideVerdict(); startRun({ seed: String(Math.floor(Math.random() * 1e6)), profile: app.run.profile, plant: app.run.plant }); }
  else if (t.dataset.other !== undefined && app.scenario) {
    const def = app.scenario.def.cleanOf ? SCENARIOS.find((s) => s.id === app.scenario.def.cleanOf) : app.scenario.def;
    playScenario(def, app.scenario.def.cleanOf ? undefined : "");
  }
});

// ------------------------------------------------------------------ time travel
async function peek(event, label) {
  if (!app.run || !event) return;
  setPlaying(false);
  await idle();
  const reopen = app.verdictOpen;
  hideVerdict();
  app.peekReopen = reopen || app.peekReopen;
  const bar = $("peekbar");
  bar.hidden = false;
  bar.textContent = "Rewinding…";
  try {
    const p = await call("peek", { event, group: app.focus, window: logWindow() });
    app.peek = p;
    scene.peeking = true;
    scene.parts = [];
    scene.update(p.state, false);
    stage.classList.add("peeking");
    logs.render(p.logs, p.state, { still: true });
    feed.highlight(event);
    timeline.peek = p.state.now_ms;
    $("vtime").textContent = `${fmt(p.state.now_ms)} ms`;
    $("vsub").textContent = `rewound to event ${fmt(p.state.events)}`;
    $("hash").textContent = p.state.hash;
    bar.innerHTML = `<span>${p.exact ? `Rewound to just after event <b>${fmt(event)}</b> (${esc(label)}) at ${fmt(p.state.now_ms)} ms` : `Event ${fmt(event)} happened while finishing; showing the end of finish`}, by replaying this run's inputs in a second session.</span><button type="button" id="unpeek">${app.peekReopen ? "Back to the verdict" : "Back to now"}</button>`;
    $("unpeek").onclick = () => endPeek();
    $("unpeek").focus({ preventScroll: true });
  } catch (e) {
    bar.hidden = true;
    toast(e.message, true);
  }
}

function endPeek(restore = true) {
  if (!app.peek && $("peekbar").hidden) return;
  app.peek = null;
  scene.peeking = false;
  stage.classList.remove("peeking");
  $("peekbar").hidden = true;
  timeline.peek = null;
  if (restore && app.st) {
    scene.update(app.st, false);
    apply(app.st, false);
    if (app.peekReopen && app.run.verdict) showVerdict(app.run.verdict);
  }
  app.peekReopen = false;
}

// ------------------------------------------------------------------ node menu
function openMenu(id, byKey = false) {
  closeMenu();
  app.menuByKey = byKey;
  if (!app.st || app.peek) return;
  const n = app.st.nodes.find((x) => x.id === id);
  if (!n) return;
  const g = (n.groups || []).find((x) => x.name === app.focus);
  const a = scene.anchor(id);
  const m = document.createElement("div");
  m.className = "menu";
  m.id = "menu";
  m.setAttribute("role", "dialog");
  m.setAttribute("aria-label", `Node ${id}`);
  const done = app.run.finished;
  m.innerHTML = `<button class="close" type="button" aria-label="Close">×</button>
    <h3>Node ${id}</h3><div class="sub">${n.up ? `${g ? `${g.role} of ${esc(app.focus)}, term ${g.term}` : "starting"} · incarnation ${n.incarnation}` : "down"}</div>
    ${done ? `<div class="sub">This run has been judged; start a new run to change it.</div>` : n.up ? `
    <div class="grp"><span>Pull the plug</span><div class="btns">
      <button class="sbtn warn" data-crash="power" title="Its disk keeps what was synced and an arbitrary part of the rest">Power cut</button>
      <button class="sbtn warn" data-crash="torn" title="Like a power cut, with garbage after the part kept">Torn write</button>
      <button class="sbtn warn" data-crash="lose-unsynced" title="Every unsynced write is lost">Lose unsynced</button></div></div>
    <div class="grp"><span>Network</span><div class="btns">
      <button class="sbtn" data-cut="0">Cut it off</button><button class="sbtn" data-cut="1" title="What it sends is lost; it still hears the others">Mute it (one way)</button></div></div>
    <div class="grp"><span>Slow it down</span><div class="btns">
      <button class="sbtn" data-slow="300">Disk 300 ms</button><button class="sbtn" data-slow="1000">Disk 1 s</button>
      <button class="sbtn" data-stall="800">Clock 800 ms</button><button class="sbtn" data-stall="1500">Clock 1.5 s</button></div></div>`
    : `<div class="grp"><div class="btns"><button class="sbtn go" data-restart>Restart: recover from its disk</button></div></div>`}`;
  stage.appendChild(m);
  const W = stage.clientWidth, H = stage.clientHeight;
  const mw = Math.min(250, W - 20);
  m.style.width = mw + "px";
  let left = a.x + a.R + 14;
  if (left + mw > W - 8) left = a.x - a.R - 14 - mw;
  if (left < 8) left = Math.max(8, Math.min(W - mw - 8, a.x - mw / 2));
  const mh = m.offsetHeight;
  let top = Math.max(8, Math.min(H - mh - 8, a.y - mh / 2));
  m.style.left = left + "px";
  m.style.top = top + "px";
  m.style.setProperty("--ox", `${a.x - left}px`);
  m.style.setProperty("--oy", `${a.y - top}px`);
  m.addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (!b) return;
    closeMenu(true);
    if (b.classList.contains("close")) return;
    if (b.dataset.crash) { app.plugMode = b.dataset.crash; crash(id, b.dataset.crash); }
    else if (b.dataset.cut) doInput("partition", { nodes: [id], one_way: b.dataset.cut === "1" });
    else if (b.dataset.slow) doInput("slow_disk", { node: id, ms: Number(b.dataset.slow) });
    else if (b.dataset.stall) doInput("stall_clock", { node: id, ms: Number(b.dataset.stall) });
    else if (b.dataset.restart !== undefined) doInput("restart", { node: id });
  });
  m.addEventListener("keydown", (e) => { if (e.key === "Escape") closeMenu(true); });
  app.menuFor = id;
  if (byKey) (m.querySelector(".btns button") || m.querySelector("button")).focus({ preventScroll: true });
}
function closeMenu(refocus) {
  const m = $("menu");
  if (!m) return;
  m.remove();
  if (refocus && app.menuByKey && app.menuFor) scene.nodes.get(app.menuFor)?.hit.focus({ preventScroll: true });
  app.menuFor = null;
}

// ------------------------------------------------------------------ controls
function buildSpeeds() {
  const box = $("speeds");
  box.innerHTML = SPEEDS.map((s, i) => `<button type="button" data-i="${i}" aria-pressed="${i === app.speed}" title="${s.vms} virtual ms per second${s.vms === 1000 ? ": real time" : ""}">${s.label}</button>`).join("");
  box.addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) setSpeed(Number(b.dataset.i)); });
}
function setSpeed(i) {
  app.speed = Math.max(0, Math.min(SPEEDS.length - 1, i));
  $("speeds").querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", Number(b.dataset.i) === app.speed));
}

function fillSelects() {
  $("profile").innerHTML = app.profiles.map((p) => `<option value="${esc(p.Name)}">${esc(p.Name)}: ${p.Nodes} brokers${/^manual/.test(p.Name) ? ", faults are yours" : ", plus the campaign's own faults"}</option>`).join("");
  $("plant").innerHTML = `<option value="">no bug: the real broker</option>` + app.plants.map((p) => `<option value="${esc(p.name)}">${esc(p.name)}</option>`).join("");
  $("plant").addEventListener("change", describePlant);
}
function describePlant() {
  const name = $("plant").value;
  const p = app.plants.find((x) => x.name === name);
  const f = app.facts && app.facts.plants[name];
  $("plantwhat").innerHTML = !p ? "The broker as it is. Every invariant should hold whatever you do to it."
    : `${esc(p.what)}.${f ? ` <span class="src">The campaign caught it in ${fmt(f.caught)} of ${fmt(f.seeds)} seeds (${esc(f.source)}).</span>` : name === "map-order" ? ' <span class="src">The determinism check\'s control: two runs of one seed can differ, so a shared link may not replay.</span>' : ""}`;
}
function fillFocus(st) {
  const names = [];
  for (const n of st.nodes) for (const g of n.groups || []) if (!names.includes(g.name)) names.push(g.name);
  if (!names.includes(app.focus)) names.push(app.focus);
  if (names.length === $("focus").options.length) return;
  $("focus").innerHTML = names.map((g) => `<option value="${esc(g)}">group ${esc(g)}</option>`).join("");
  $("focus").value = names.includes(app.focus) ? app.focus : names[0];
}
function buildSplit() {
  $("splitnodes").innerHTML = Array.from({ length: app.run.n }, (_, i) => `<button class="nchip" type="button" aria-pressed="false" data-n="${i + 1}" aria-label="node ${i + 1}">${i + 1}</button>`).join("");
  $("focus").innerHTML = "";
}
function renderRunId(flags) {
  if (!app.run) return;
  if (flags !== undefined) app.run.flagsTotal = flags;
  const r = app.run;
  $("runid").innerHTML = `<span class="pill${r.plant ? " bug" : ""}"><span class="dot"></span>${r.plant ? "bug planted: " + esc(r.plant) : "no bug planted"}</span>
    <span class="pill">seed ${esc(r.seed)} · ${esc(r.profile)}</span>
    ${r.flagsTotal ? `<span class="pill bug">⚑ ${fmt(r.flagsTotal)} invariant flag${r.flagsTotal === 1 ? "" : "s"}</span>` : ""}`;
}
let netBusy = false;
function syncNetwork(st) {
  if (netBusy || !st.network) return;
  const n = st.network;
  for (const [id, v, suf] of [["drop", n.drop_pct, "%"], ["dup", n.dup_pct, "%"], ["delay", n.max_delay_ms, " ms"]]) {
    if (document.activeElement !== $(id)) { $(id).value = v; $(id + "v").textContent = v + suf; }
  }
}

function activeTab() {
  const t = document.querySelector('.tablist [aria-selected="true"]');
  return t ? t.id.slice(2) : "logs";
}

function wireControls() {
  $("play").addEventListener("click", () => setPlaying(!app.playing));
  $("step").addEventListener("click", step);
  $("judge").addEventListener("click", judge);
  $("copy").addEventListener("click", (e) => copyLink(e.currentTarget));
  $("dl").addEventListener("click", exportRun);
  $("newrun").addEventListener("click", () => {
    const seed = $("seed").value.trim() || String(Math.floor(Math.random() * 1e6));
    document.querySelectorAll(".scn").forEach((b) => b.classList.remove("on"));
    startRun({ seed, profile: $("profile").value, plant: $("plant").value });
  });
  $("focus").addEventListener("change", () => {
    app.focus = $("focus").value;
    scene.setFocus(app.focus);
    if (app.st) scene.update(app.st, false);
    app.pendingLogs = null;
    if (app.peek) peek(app.peek.event, "the same moment"); else refreshLogs();
  });
  for (const id of ["drop", "dup", "delay"]) {
    const el = $(id);
    el.addEventListener("input", () => { netBusy = true; $(id + "v").textContent = el.value + (id === "delay" ? " ms" : "%"); });
    el.addEventListener("change", async () => {
      await doInput("network", { drop_pct: Number($("drop").value), dup_pct: Number($("dup").value), max_delay_ms: Number($("delay").value) });
      netBusy = false;
    });
  }
  $("splitnodes").addEventListener("click", (e) => {
    const b = e.target.closest(".nchip");
    if (b) b.setAttribute("aria-pressed", b.getAttribute("aria-pressed") !== "true");
  });
  $("cut").addEventListener("click", () => {
    const nodes = [...document.querySelectorAll('#splitnodes [aria-pressed="true"]')].map((b) => Number(b.dataset.n));
    if (!nodes.length) return toast("Pick the nodes to cut off first");
    doInput("partition", { nodes, one_way: $("oneway").checked });
    document.querySelectorAll("#splitnodes .nchip").forEach((b) => b.setAttribute("aria-pressed", "false"));
  });
  $("heal").addEventListener("click", () => doInput("heal"));
  $("theme").addEventListener("click", () => {
    const cur = document.documentElement.getAttribute("data-theme");
    const dark = cur ? cur === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
    const next = dark ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    try { localStorage.setItem("heartwood-theme", next); } catch { /* not saved */ }
    scene.readColors();
  });
  matchMedia("(prefers-color-scheme: dark)").addEventListener?.("change", () => scene.readColors());
  // tabs
  const tabs = [...document.querySelectorAll('.tablist [role="tab"]')];
  const select = (t) => {
    for (const x of tabs) {
      const on = x === t;
      x.setAttribute("aria-selected", on);
      x.tabIndex = on ? 0 : -1;
      $(x.getAttribute("aria-controls")).hidden = !on;
    }
    if (t.id === "t-logs") refreshLogs();
    if (t.id === "t-events") { feed.dirty = true; feed.render(); }
    if (t.id === "t-ops") { ops.dirty = true; ops.render(app.st); }
  };
  tabs.forEach((t, i) => {
    t.addEventListener("click", () => select(t));
    t.addEventListener("keydown", (e) => {
      const d = e.key === "ArrowRight" ? 1 : e.key === "ArrowLeft" ? -1 : 0;
      if (d) { const n = tabs[(i + d + tabs.length) % tabs.length]; n.focus(); select(n); }
    });
  });
  document.addEventListener("keydown", (e) => {
    if (e.target.closest("input, select, textarea") || e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.key === " " && !e.target.closest("button")) { e.preventDefault(); setPlaying(!app.playing); }
    else if (e.key === ".") step();
    else if (e.key === "Escape") { closeMenu(true); if (app.peek) endPeek(); else hideVerdict(); }
    else if (/^[1-6]$/.test(e.key)) setSpeed(Number(e.key) - 1);
  });
  window.addEventListener("hashchange", async () => {
    if (location.href === app.lastURL) return;
    const shared = await readFragment(location.hash).catch(() => null);
    if (shared) startRun({ ...shared, autoplay: false, shared: true });
  });
}

async function refreshLogs() {
  if (!app.run || app.inflight || app.peek) return;
  try {
    const r = await call("look", { view: { logs: { group: app.focus, window: logWindow() } } }).catch(() => null);
    if (r) { app.pendingLogs = r.frame.logs; logs.render(r.frame.logs, r.frame.state); app.pendingLogs = null; }
  } catch { /* the next frame brings them */ }
}

// ------------------------------------------------------------------ sharing
async function currentURL() {
  const ex = await call("export");
  return runURL(location.href, ex);
}
function scheduleURL(now) {
  clearTimeout(app.urlTimer);
  app.urlTimer = setTimeout(async () => {
    if (!app.run) return;
    try {
      await idle();
      const url = await currentURL();
      if (url !== location.href) { app.lastURL = url; history.replaceState(null, "", url); }
    } catch { /* the URL stays as it was */ }
  }, now ? 50 : 900);
}
async function copyLink(btn) {
  await idle();
  const url = await currentURL();
  app.lastURL = url;
  history.replaceState(null, "", url);
  let ok = false;
  try { await navigator.clipboard.writeText(url); ok = true; } catch { /* clipboard blocked */ }
  if (!ok) { window.prompt("Copy this link:", url); }
  btn.classList.add("done");
  const was = btn.textContent;
  btn.textContent = ok ? "copied" : was;
  setTimeout(() => { btn.classList.remove("done"); btn.textContent = was; }, 1600);
  toast("Same link, same inputs, same hash: in this page and in the native Go build.");
}
async function exportRun() {
  await idle();
  const ex = await call("export");
  const doc = { format: "heartwood-run/1", note: "Replays with the same seed, profile and plant through web/API.md, or natively: cmd/simreplay on [scenario].", ...ex,
    scenario: toScenario(ex) };
  const blob = new Blob([JSON.stringify(doc, null, 2) + "\n"], { type: "application/json" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = `heartwood-seed${ex.seed}-${ex.profile}${ex.plant ? "-" + ex.plant : ""}.json`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(a.href), 2000);
}

// ------------------------------------------------------------------ facts
function renderFacts() {
  const f = app.facts && app.facts.facts;
  if (!f) { $("facts").innerHTML = ""; return; }
  const card = (val, what, src) => `<div class="fact"><b>${val}</b><span>${what}</span><small>${esc(src)}</small></div>`;
  $("facts").innerHTML = [
    card(fmt(f.sim_seeds.value), `seeds of the campaign over ${fmt(f.sim_profiles.value)} cluster profiles, with ${fmt(f.sim_faults.value)} faults injected and ${fmt(f.sim_operations.value)} client operations`, `${f.sim_seeds.source}; ${f.sim_faults.source}`),
    card(fmt(f.sim_violations.value), `seeds with an invariant violation in that campaign, and ${fmt(f.sim_not_converged.value)} that did not converge after healing`, `${f.sim_violations.source}; ${f.sim_not_converged.source}`),
    card(`${fmt(f.determinism_differing.value)} of ${fmt(f.determinism_pairs.value)}`, "(profile, seed) pairs whose two runs differed: same seed, same hash, same disk bytes", `${f.determinism_differing.source}`),
    card(`${fmt(f.wasm_runs_same.value)} of ${fmt(f.wasm_runs.value)}`, "scripted runs where this WebAssembly build gave the same result for every call as the native build", `${f.wasm_runs_same.source}`),
    card(`${fmt(f.matrix_passed.value)} of ${fmt(f.matrix_total.value)}`, `client-matrix cells passed by ${fmt(f.matrix_clients.value)} unmodified Kafka clients and tools, each also against real Apache Kafka; ${fmt(f.matrix_failed.value)} failed, ${fmt(f.matrix_not_applicable.value)} not applicable`, `${f.matrix_passed.source}; ${f.matrix_clients.source}`),
    card(`${(f.wasm_gzip_bytes.value / 1e6).toFixed(1)} MB`, `the simulator, gzipped (${(f.wasm_bytes.value / 1e6).toFixed(1)} MB unpacked): most of it the generated Kafka codec`, `${f.wasm_gzip_bytes.source}`),
  ].join("");
}

boot();
