// The living cluster diagram, drawn on a canvas. Each broker is a cross-section of a
// tree: the dark heartwood core is the committed log of the Raft group in focus (its
// radius grows with the high watermark, on one scale for every node, so a lagging
// follower has a smaller core), the pale sapwood band outside it is what the node
// has written but not committed, the bark is the node. Messages are drops of sap
// travelling along the links; a crash cracks the bark.
//
// Everything drawn comes from the simulator's `state` and `events` results. Two
// things are drawn by inference and say so here: a delivered response event names
// its client but not the node that sent it, so it is drawn from the node that
// client last sent a request to; and when the dropped-message counter rises, sparks
// are drawn on a cut link (or, with no cut, on a random link), since a lost message
// is never delivered and so never appears as an event.

const TAU = Math.PI * 2;
const GROUP_RE = /(metadata|sim-data-\d+|__consumer_offsets-\d+)/;
const ease = (t) => 1 - Math.pow(1 - Math.min(1, Math.max(0, t)), 3);
const back = (t) => { t = Math.min(1, Math.max(0, t)); const c = 1.9; return 1 + (c + 1) * Math.pow(t - 1, 3) + c * Math.pow(t - 1, 2); };
const lerp = (a, b, t) => a + (b - a) * t;

function rng(seed) { // small deterministic noise for organic shapes
  let s = seed >>> 0 || 1;
  return () => ((s = (s * 1664525 + 1013904223) >>> 0) / 4294967296);
}

export const ROLE_LABEL = { leader: "leader", follower: "follower", candidate: "candidate", "pre-candidate": "pre-candidate" };

export class Scene {
  constructor(canvas, hits, cb) {
    this.c = canvas;
    this.ctx = canvas.getContext("2d");
    this.hits = hits;
    this.cb = cb; // {menu(id, x, y), plug(id), isolate(id)}
    this.nodes = new Map();
    this.clients = new Map();
    this.clientKinds = {};
    this.lastReq = {};
    this.parts = [];
    this.fx = [];
    this.focus = "sim-data-0";
    this.scale = 200; // records that fill a core
    this.reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
    matchMedia("(prefers-reduced-motion: reduce)").addEventListener?.("change", (e) => { this.reduced = e.matches; });
    this.cut = new Set();
    this.dropped = 0;
    this.drag = null;
    this.peeking = false;
    this.readColors();
    this.bindPointer();
    new ResizeObserver(() => this.resize()).observe(canvas.parentElement);
    this.resize();
  }

  readColors() {
    const cs = getComputedStyle(document.documentElement);
    this.col = {};
    for (const k of ["paper", "paper-2", "paper-3", "card", "ink", "ink-2", "ink-dim", "line", "line-2", "heart", "heart-2", "sap", "sap-hi", "sapwood",
      "leaf", "leaf-2", "ember", "frost", "mud", "bark", "ash"]) this.col[k] = cs.getPropertyValue("--" + k).trim() || "#888";
    this.dark = (cs.getPropertyValue("color-scheme") || "").includes("dark");
    this.fontMono = cs.getPropertyValue("--mono").trim() || "monospace";
    this.fontDisplay = cs.getPropertyValue("--display").trim() || "serif";
  }

  resize() {
    const r = this.c.parentElement.getBoundingClientRect();
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    this.w = Math.max(10, r.width);
    this.h = Math.max(10, r.height);
    this.c.width = Math.round(this.w * dpr);
    this.c.height = Math.round(this.h * dpr);
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.layout();
  }

  setCluster(n) {
    for (const nd of this.nodes.values()) nd.hit.remove();
    this.nodes.clear();
    this.clients.clear();
    this.clientKinds = {};
    this.lastReq = {};
    this.parts = [];
    this.fx = [];
    this.cut = new Set();
    this.dropped = 0;
    for (let id = 1; id <= n; id++) {
      const r = rng(id * 7919 + 13);
      const bark = Array.from({ length: 48 }, () => r());
      const cracks = Array.from({ length: 4 }, (_, k) => {
        const a0 = (k / 4) * TAU + r() * 1.1;
        const pts = [];
        let a = a0;
        for (let s = 0; s <= 6; s++) { pts.push([a, s / 6]); a += (r() - 0.5) * 0.35; }
        return pts;
      });
      const hit = document.createElement("button");
      hit.className = "hit";
      hit.type = "button";
      hit.dataset.node = id;
      hit.addEventListener("click", (e) => { if (e.detail === 0) this.cb.menu(id, true); });
      this.hits.appendChild(hit);
      this.nodes.set(id, { id, hit, bark, cracks, st: null, g: null, up: true, core: 0, sap: 0, crack: 0, gray: 0, crown: 0,
        crownT: -1e9, pulseT: -1e9, beatT: -1e9, truncT: -1e9, restartT: -1e9, off: [0, 0], iso: 0, dragOff: null, lastBeat: 0 });
    }
    this.n = n;
    this.layout();
  }

  layout() {
    if (!this.n) return;
    const { w, h } = this;
    const small = w < 560;
    this.cx = w / 2;
    const span = Math.min(w, h);
    this.ringR = span * (this.n === 5 ? 0.33 : 0.3);
    this.cy = h * 0.5 + this.ringR * (this.n === 3 ? 0.2 : 0.08);
    this.R = Math.max(small ? 26 : 36, Math.min(84, span * (this.n === 5 ? (small ? 0.085 : 0.092) : (small ? 0.105 : 0.118))));
    let k = 0;
    for (const nd of this.nodes.values()) {
      const a = -Math.PI / 2 + (k++ / this.n) * TAU + (this.n === 3 ? 0 : 0);
      nd.a = a;
      nd.hx = this.cx + Math.cos(a) * this.ringR * (this.n === 3 ? 1.08 : 1);
      nd.hy = this.cy + Math.sin(a) * this.ringR * (this.n === 3 ? 0.98 : 0.95);
      const s = this.R * 2.1;
      Object.assign(nd.hit.style, { width: s + "px", height: s + "px" });
    }
    this.layoutClients();
  }

  // Clients sit at the sides: writers (admin, producers, committers) on the left,
  // readers (fetchers, hunters) on the right, so request drops cross the stage.
  layoutClients() {
    const ids = [...this.clients.keys()].sort((a, b) => a - b);
    if (this.w < 560) return this.layoutClientsRows(ids);
    const left = [], right = [];
    for (const id of ids) (/fetch|hunt|read/.test(this.clientKinds[id] || "") ? right : left).push(id);
    if (!ids.some((id) => this.clientKinds[id])) { left.length = 0; right.length = 0; ids.forEach((id, i) => (i % 2 ? right : left).push(id)); }
    const minDx = this.ringR * (this.n === 3 ? 0.94 : 0.95) + this.R + 26;
    if (minDx > this.w / 2 - 22) return this.layoutClientsRows(ids);
    const place = (list, side) => {
      const n = list.length;
      const rx = Math.min(this.w * 0.46, Math.max(this.ringR * 1.75, this.w * 0.43));
      const ry = Math.min(this.h * 0.34, this.ringR * 1.2);
      list.forEach((id, i) => {
        const c = this.clients.get(id);
        const f = n > 1 ? i / (n - 1) : 0.5;
        const a = (side < 0 ? Math.PI : 0) + (-0.8 + f * 1.6) * (side < 0 ? -1 : 1);
        // never sweep in over the brokers: keep each pod outside the outermost node
        c.tx = this.cx + side * Math.max(minDx, Math.abs(Math.cos(a)) * rx);
        c.ty = this.cy + Math.sin(a) * ry;
        if (c.x === undefined || c.x === this.cx) { c.x = c.tx; c.y = c.ty; }
      });
    };
    place(left, -1);
    place(right, 1);
  }
  // On a phone the sides are too narrow: writers along the top, readers along the bottom.
  layoutClientsRows(ids) {
    const top = [], bottom = [];
    for (const id of ids) (/fetch|hunt|read/.test(this.clientKinds[id] || "") ? bottom : top).push(id);
    if (!ids.some((id) => this.clientKinds[id])) { top.length = 0; bottom.length = 0; ids.forEach((id, i) => (i % 2 ? bottom : top).push(id)); }
    for (const [list, y] of [[top, 22], [bottom, this.h - 22]]) {
      list.forEach((id, i) => {
        const c = this.clients.get(id);
        c.tx = (this.w * (i + 1)) / (list.length + 1);
        c.ty = y;
        if (c.x === undefined) { c.x = c.tx; c.y = c.ty; }
      });
    }
  }
  set clientKinds(k) {
    const changed = JSON.stringify(k) !== JSON.stringify(this._kinds || {});
    this._kinds = k;
    if (changed && this.clients) this.layoutClients();
  }
  get clientKinds() { return this._kinds || {}; }

  client(id) {
    let c = this.clients.get(id);
    if (!c) {
      c = { id, x: undefined, y: undefined, flash: -1e9 };
      this.clients.set(id, c);
      this.layoutClients();
    }
    return c;
  }

  pos(nd) {
    const iso = nd.iso;
    const ox = Math.cos(nd.a) * iso * this.R * 0.55;
    const oy = Math.sin(nd.a) * iso * this.R * 0.55;
    const d = nd.dragOff || [0, 0];
    return [nd.hx + ox + d[0] + nd.off[0], nd.hy + oy + d[1] + nd.off[1]];
  }

  // ---------------------------------------------------------------- state
  // Applies a state result. With fx false (time travel, replays) nothing animates.
  update(st, fx = true, now = performance.now()) {
    if (!st) return;
    const prevCut = this.cut;
    this.cut = new Set((st.cut_links || []).map(([a, b]) => a + ">" + b));
    if (fx) {
      for (const k of this.cut) if (!prevCut.has(k)) { const [a, b] = k.split(">").map(Number); this.tear(a, b, now); }
      if (prevCut.size && !this.cut.size) this.mend(now);
    }
    let maxHw = 0;
    for (const n of st.nodes) for (const g of n.groups || []) if (g.name === this.focus) maxHw = Math.max(maxHw, g.log_end);
    this.scaleTarget = Math.max(120, maxHw * 1.25);
    if (!fx) this.scale = this.scaleTarget;
    const events = [];
    for (const n of st.nodes) {
      const nd = this.nodes.get(n.id);
      if (!nd) continue;
      const g = (n.groups || []).find((x) => x.name === this.focus) || null;
      const was = nd.st;
      const wasG = nd.g;
      nd.st = n;
      nd.g = g;
      nd.groups = n.groups || [];
      if (!fx || !was) {
        nd.up = n.up;
        nd.gray = n.up ? 0 : 1;
        nd.crack = n.up ? 0 : 1;
        nd.core = g ? g.high_watermark : nd.core;
        nd.sap = g ? g.log_end - g.high_watermark : 0;
        nd.crown = g && g.role === "leader" ? 1 : 0;
        continue;
      }
      if (was.up && !n.up) { this.crash(nd, now); events.push({ kind: "crash", node: n.id }); }
      if (!was.up && n.up) { nd.restartT = now; events.push({ kind: "restart", node: n.id }); }
      nd.up = n.up;
      if (g && wasG) {
        if (g.high_watermark > wasG.high_watermark) nd.pulseT = now;
        if (g.log_end < wasG.log_end && n.incarnation === was.incarnation) { nd.truncT = now; this.debris(nd, now, this.col.ember, 10); }
        if (g.role === "leader" && (wasG.role !== "leader" || g.term > wasG.term)) {
          nd.crownT = now;
          this.burst(nd, now);
          events.push({ kind: "elected", node: n.id, term: g.term, group: g.name });
        }
      }
      // elections in the other groups: a small flash on that group's badge
      for (const og of n.groups || []) {
        const pg = (was.groups || []).find((x) => x.name === og.name);
        if (pg && og.role === "leader" && (pg.role !== "leader" || og.term > pg.term) && og.name !== this.focus) {
          (nd.badgeT ||= {})[og.name] = now;
        }
      }
    }
    // isolation: a node cut off both ways from every other node drifts outward
    for (const nd of this.nodes.values()) {
      let all = true;
      for (const o of this.nodes.values()) if (o !== nd && !(this.cut.has(nd.id + ">" + o.id) && this.cut.has(o.id + ">" + nd.id))) all = false;
      nd.isoTarget = all && this.n > 1 ? 1 : 0;
      if (!fx) nd.iso = nd.isoTarget;
    }
    const dropped = (st.stats && st.stats.Dropped) || 0;
    if (fx && dropped > this.dropped) this.sparks(Math.min(8, dropped - this.dropped), now);
    this.dropped = dropped;
    this.net = st.network;
    this.now = st.now_ms;
    this.updateHits();
    return events;
  }

  updateHits() {
    for (const nd of this.nodes.values()) {
      const [x, y] = this.pos(nd);
      const s = this.R * 2.1;
      nd.hit.style.left = x - s / 2 + "px";
      nd.hit.style.top = y - s / 2 + "px";
      const g = nd.g;
      const label = !nd.up ? `Node ${nd.id}, down. Open its menu to restart it.`
        : `Node ${nd.id}, ${g ? ROLE_LABEL[g.role] || g.role : "starting"} of ${this.focus}${g ? `, term ${g.term}, log end ${g.log_end}, high watermark ${g.high_watermark}` : ""}. Open its fault menu.`;
      if (nd.hit.getAttribute("aria-label") !== label) nd.hit.setAttribute("aria-label", label);
    }
  }

  setFocus(group) { this.focus = group; }

  // Delivered events become particles that arrive at the event's virtual time.
  addEvents(events, travel, budget = 140) {
    if (this.reduced) {
      for (const e of events) this.glowFor(e);
      return;
    }
    let n = 0;
    const step = events.length > budget ? events.length / budget : 1;
    for (let i = 0; i < events.length; i += step) {
      const e = events[Math.floor(i)];
      const p = this.particleFor(e, travel);
      if (p) { this.parts.push(p); n++; }
    }
    if (this.parts.length > 900) this.parts.splice(0, this.parts.length - 900);
    return n;
  }

  classify(e) {
    const t = e.text || "";
    if (e.kind === "peer") {
      const m = GROUP_RE.exec(t);
      const group = m ? m[1] : "";
      if (/^(PreVote|RequestVote|pre-vote reply|vote reply)/.test(t)) return { color: this.col.ember, r: 3.2, group, vote: true };
      if (/^AppendEntries reply/.test(t)) return { color: this.col["sap-hi"], r: 2.2, group };
      if (/^AppendEntries/.test(t)) {
        const beat = /\b0 bytes of batches/.test(t);
        return { color: this.col.sap, r: beat ? 2.4 : 3.6, group, beat };
      }
      return { color: this.col["ink-dim"], r: 2, group };
    }
    if (e.kind === "request") return { color: this.col.leaf, r: /^Produce/.test(t) ? 3.2 : 2.4, client: true };
    if (e.kind === "response") return { color: this.col["leaf-2"], r: 2.2, client: true };
    return null;
  }

  particleFor(e, travel) {
    const k = this.classify(e);
    if (!k) return null;
    let from, to;
    if (e.kind === "peer") {
      from = { n: e.from }; to = { n: e.node };
    } else if (e.kind === "request") {
      this.lastReq[e.client] = e.node;
      this.client(e.client);
      from = { c: e.client }; to = { n: e.node };
    } else if (e.kind === "response") {
      const node = this.lastReq[e.client];
      if (!node) return null;
      this.client(e.client);
      from = { n: node }; to = { c: e.client };
    }
    if (from.n && !this.nodes.has(from.n)) return null;
    if (to.n && !this.nodes.has(to.n)) return null;
    const dim = k.group && k.group !== this.focus;
    return { from, to, tA: e.t_ms, dur: travel, color: k.color, r: k.r * (dim ? 0.75 : 1), alpha: dim ? 0.38 : 1,
      beat: k.beat && !dim, vote: k.vote, started: false, wob: Math.random() * TAU };
  }

  glowFor(e) {
    if (e.kind === "peer" && e.from) {
      const nd = this.nodes.get(e.from);
      if (nd) nd.glow = performance.now();
    }
  }

  // ---------------------------------------------------------------- effects
  crash(nd, now) {
    nd.crashT = now;
    this.fx.push({ type: "stamp", nd, t0: now, dur: 1700, text: (nd.downMode || "crash").toUpperCase() });
    this.fx.push({ type: "shock", nd, t0: now, dur: 700, color: this.col.ember });
    this.debris(nd, now, this.col.bark, 18);
    this.debris(nd, now, this.col.sap, 8);
    if (!this.reduced) this.cb.shake?.();
  }
  burst(nd, now) {
    this.fx.push({ type: "shock", nd, t0: now, dur: 900, color: this.col["sap-hi"] });
    if (this.reduced) return;
    for (let i = 0; i < 16; i++) {
      const a = (i / 16) * TAU + Math.random() * 0.3;
      const v = 0.06 + Math.random() * 0.08;
      this.fx.push({ type: "leaf", nd, t0: now, dur: 1100 + Math.random() * 500, a, v, rot: Math.random() * TAU, color: i % 3 ? this.col.sap : this.col.leaf });
    }
  }
  debris(nd, now, color, n) {
    if (this.reduced) return;
    for (let i = 0; i < n; i++) {
      const a = Math.random() * TAU;
      this.fx.push({ type: "shard", nd, t0: now, dur: 700 + Math.random() * 600, a, v: 0.08 + Math.random() * 0.16, rot: Math.random() * TAU, color, size: 2 + Math.random() * 4 });
    }
  }
  tear(a, b, now) {
    const na = this.nodes.get(a), nb = this.nodes.get(b);
    if (!na || !nb) return;
    this.fx.push({ type: "tear", a: na, b: nb, t0: now, dur: 700 });
    if (!this.reduced) for (let i = 0; i < 10; i++) this.fx.push({ type: "spark", a: na, b: nb, t0: now, dur: 500 + Math.random() * 400, ang: Math.random() * TAU, v: 0.05 + Math.random() * 0.12 });
  }
  mend(now) { this.fx.push({ type: "mend", t0: now, dur: 900 }); }
  // The verdict lands: leaves for a pass, splinters for a violation.
  celebrate(now = performance.now()) {
    for (const nd of this.nodes.values()) {
      this.fx.push({ type: "shock", nd, t0: now, dur: 1200, color: this.col.leaf });
      if (this.reduced) continue;
      for (let i = 0; i < 22; i++) this.fx.push({ type: "leaf", nd, t0: now + Math.random() * 250, dur: 1400 + Math.random() * 700, a: Math.random() * TAU, v: 0.05 + Math.random() * 0.09, rot: Math.random() * TAU, color: i % 2 ? this.col.leaf : this.col["leaf-2"] });
    }
  }
  shatter(now = performance.now()) {
    for (const nd of this.nodes.values()) {
      this.fx.push({ type: "shock", nd, t0: now, dur: 900, color: this.col.ember });
      this.debris(nd, now, this.col.ember, 10);
    }
  }
  sparks(n, now) {
    const links = [];
    for (const k of this.cut) { const [a, b] = k.split(">").map(Number); links.push([this.nodes.get(a), this.nodes.get(b)]); }
    if (!links.length) {
      const ids = [...this.nodes.keys()];
      for (let i = 0; i < ids.length; i++) for (let j = i + 1; j < ids.length; j++) links.push([this.nodes.get(ids[i]), this.nodes.get(ids[j])]);
    }
    if (this.reduced || !links.length) return;
    for (let i = 0; i < n; i++) {
      const [a, b] = links[Math.floor(Math.random() * links.length)];
      if (a && b) this.fx.push({ type: "spark", a, b, t0: now + i * 40, dur: 380, ang: Math.random() * TAU, v: 0.04 + Math.random() * 0.06, small: true });
    }
  }

  // ---------------------------------------------------------------- pointer
  bindPointer() {
    const stage = this.c.parentElement;
    const at = (e) => { const r = stage.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
    stage.addEventListener("pointerdown", (e) => {
      this.hintUntil = 0;
      if (e.button !== 0 || this.peeking || !this.n) return;
      if (e.target.closest(".menu, .verdict, .peekbar, .hud > *, .loader")) return;
      const [x, y] = at(e);
      const hit = this.hitTest(x, y);
      if (!hit) { this.cb.background?.(); return; }
      e.preventDefault();
      stage.setPointerCapture(e.pointerId);
      this.drag = { ...hit, x0: x, y0: y, moved: false, id: e.pointerId };
    });
    stage.addEventListener("pointermove", (e) => {
      const [x, y] = at(e);
      if (!this.drag) {
        const h = this.hitTest(x, y);
        stage.style.cursor = h ? (h.kind === "plug" ? "grab" : "pointer") : "";
        return;
      }
      const d = this.drag;
      const dx = x - d.x0, dy = y - d.y0;
      if (Math.hypot(dx, dy) > 7) d.moved = true;
      if (!d.moved) return;
      stage.style.cursor = "grabbing";
      const nd = this.nodes.get(d.node);
      if (d.kind === "plug") d.plug = [dx, dy];
      else if (nd.up) {
        const len = Math.hypot(dx, dy);
        const k = len > 0 ? Math.min(len, 150) * 0.85 / len : 0;
        nd.dragOff = [dx * k, dy * k];
      }
    });
    const end = (e, cancel) => {
      const d = this.drag;
      if (!d || e.pointerId !== d.id) return;
      this.drag = null;
      stage.style.cursor = "";
      const nd = this.nodes.get(d.node);
      if (!d.moved) {
        if (!cancel) this.cb.menu(d.node);
        nd.dragOff = null;
        return;
      }
      if (d.kind === "plug") {
        const pulled = d.plug && Math.hypot(...d.plug) > this.R * 0.9;
        d.plug = null;
        if (pulled && !cancel) this.cb.plug(d.node);
        return;
      }
      const off = nd.dragOff || [0, 0];
      nd.dragOff = null;
      if (Math.hypot(...off) > this.R * 1.1 && !cancel) {
        nd.springFrom = off; nd.springT = performance.now();
        this.cb.isolate(d.node);
      } else {
        nd.springFrom = off; nd.springT = performance.now();
      }
    };
    stage.addEventListener("pointerup", (e) => end(e, false));
    stage.addEventListener("pointercancel", (e) => end(e, true));
  }

  plugPos(nd) {
    const [x, y] = this.pos(nd);
    const a = nd.hx < this.cx - 2 ? Math.PI - 0.4 : 0.4; // on the outer side, clear of the labels
    const r = this.R + 18;
    let px = x + Math.cos(a) * r, py = y + Math.sin(a) * r;
    if (!nd.up) { px += Math.cos(a) * 16; py += Math.sin(a) * 16 + 10; }
    return [px, py, a];
  }

  hitTest(x, y) {
    for (const nd of this.nodes.values()) {
      if (nd.up) {
        const [px, py] = this.plugPos(nd);
        if (Math.hypot(x - px, y - py) < 15) return { kind: "plug", node: nd.id };
      }
    }
    for (const nd of this.nodes.values()) {
      const [nx, ny] = this.pos(nd);
      if (Math.hypot(x - nx, y - ny) < this.R * 1.05) return { kind: "node", node: nd.id };
    }
    return null;
  }

  anchor(id) {
    const nd = this.nodes.get(id);
    const [x, y] = this.pos(nd);
    return { x, y, R: this.R };
  }

  // ---------------------------------------------------------------- drawing
  draw(vnow, dtReal) {
    const ctx = this.ctx;
    const now = performance.now();
    const { w, h } = this;
    ctx.clearRect(0, 0, w, h);
    if (!this.n) return;
    this.scale = lerp(this.scale, this.scaleTarget || this.scale, Math.min(1, dtReal / 600));
    for (const nd of this.nodes.values()) {
      const k = Math.min(1, dtReal / 220);
      const g = nd.g;
      nd.core = lerp(nd.core, g ? g.high_watermark : nd.core, k);
      nd.sap = lerp(nd.sap, g ? Math.max(0, g.log_end - g.high_watermark) : 0, k);
      nd.gray = lerp(nd.gray, nd.up ? 0 : 1, Math.min(1, dtReal / 380));
      nd.crack = nd.up ? Math.max(0, nd.crack - dtReal / 700) : Math.min(1, nd.crack + dtReal / 260);
      nd.crown = lerp(nd.crown, g && nd.up && g.role === "leader" ? 1 : 0, Math.min(1, dtReal / 260));
      nd.iso = lerp(nd.iso, nd.isoTarget || 0, Math.min(1, dtReal / 500));
      // the shake of a crash and the spring back after a drag
      nd.off = [0, 0];
      if (nd.crashT && now - nd.crashT < 500 && !this.reduced) {
        const t = (now - nd.crashT) / 500;
        nd.off = [Math.sin(t * 60) * 7 * (1 - t), Math.cos(t * 47) * 4 * (1 - t)];
      }
      if (nd.springFrom && !nd.dragOff) {
        const t = (now - nd.springT) / 600;
        if (t >= 1) nd.springFrom = null;
        else { const s = Math.exp(-5 * t) * Math.cos(t * 14); nd.off = [nd.off[0] + nd.springFrom[0] * s, nd.off[1] + nd.springFrom[1] * s]; }
      }
    }
    this.drawBackdrop(ctx);
    this.drawLinks(ctx, now);
    this.drawClients(ctx, now);
    this.drawParticles(ctx, vnow, now);
    for (const nd of this.nodes.values()) this.drawNode(ctx, nd, now, vnow);
    this.drawFx(ctx, now);
    if (this.drag || [...this.nodes.values()].some((n) => n.springFrom || n.iso !== n.isoTarget)) this.updateHits();
  }

  // The stage is itself a cross-section: faint rings around the cluster.
  drawBackdrop(ctx) {
    const r0 = this.ringR * 0.35;
    const max = Math.hypot(this.w, this.h) * 0.6;
    ctx.lineWidth = 1;
    let k = 0;
    for (let r = r0; r < max; r += 18 + (k % 3) * 7, k++) {
      ctx.beginPath(); ctx.ellipse(this.cx, this.cy, r * 1.08, r, 0, 0, TAU);
      ctx.strokeStyle = withA(this.col.mud, k % 4 === 0 ? 0.1 : 0.05); ctx.stroke();
    }
  }

  linkGeom(a, b) {
    const [ax, ay] = this.pos(a), [bx, by] = this.pos(b);
    const mx = (ax + bx) / 2, my = (ay + by) / 2;
    const ox = mx - this.cx, oy = my - this.cy;
    const ol = Math.hypot(ox, oy) || 1;
    const bow = this.R * 0.35;
    return { ax, ay, bx, by, qx: mx + (ox / ol) * bow, qy: my + (oy / ol) * bow };
  }
  qpt(g, t, lane = 0) {
    const u = 1 - t;
    let x = u * u * g.ax + 2 * u * t * g.qx + t * t * g.bx;
    let y = u * u * g.ay + 2 * u * t * g.qy + t * t * g.by;
    if (lane) {
      const dx = 2 * u * (g.qx - g.ax) + 2 * t * (g.bx - g.qx);
      const dy = 2 * u * (g.qy - g.ay) + 2 * t * (g.by - g.qy);
      const l = Math.hypot(dx, dy) || 1;
      x += (-dy / l) * lane; y += (dx / l) * lane;
    }
    return [x, y];
  }

  drawLinks(ctx, now) {
    const ids = [...this.nodes.keys()];
    const mendT = this.fx.find((f) => f.type === "mend");
    for (let i = 0; i < ids.length; i++) for (let j = i + 1; j < ids.length; j++) {
      const a = this.nodes.get(ids[i]), b = this.nodes.get(ids[j]);
      const g = this.linkGeom(a, b);
      const ab = this.cut.has(a.id + ">" + b.id), ba = this.cut.has(b.id + ">" + a.id);
      const stretch = Math.max(Math.hypot(...(a.dragOff || [0, 0])), Math.hypot(...(b.dragOff || [0, 0]))) / (this.R * 1.1);
      ctx.lineCap = "round";
      if (ab && ba) {
        // severed: two stubs with ragged ends and an ember mark in the gap
        for (const [t0, t1] of [[0, 0.4], [0.6, 1]]) {
          ctx.beginPath();
          for (let s = 0; s <= 16; s++) { const [x, y] = this.qpt(g, lerp(t0, t1, s / 16)); s ? ctx.lineTo(x, y) : ctx.moveTo(x, y); }
          ctx.strokeStyle = this.col["line-2"]; ctx.lineWidth = 2.5; ctx.setLineDash([]); ctx.stroke();
        }
        for (const t of [0.4, 0.6]) {
          const [x, y] = this.qpt(g, t);
          ctx.beginPath();
          for (let s = 0; s < 4; s++) { const aa = (s / 4) * TAU + t * 9; ctx.moveTo(x, y); ctx.lineTo(x + Math.cos(aa) * 5, y + Math.sin(aa) * 5); }
          ctx.strokeStyle = this.col.ember; ctx.lineWidth = 1.4; ctx.stroke();
        }
        const [mx, my] = this.qpt(g, 0.5);
        ctx.font = `600 13px ${this.fontMono}`; ctx.fillStyle = this.col.ember; ctx.textAlign = "center"; ctx.textBaseline = "middle";
        ctx.fillText("✕", mx, my);
        continue;
      }
      ctx.beginPath();
      ctx.moveTo(g.ax, g.ay); ctx.quadraticCurveTo(g.qx, g.qy, g.bx, g.by);
      ctx.setLineDash(a.up && b.up ? [] : [2, 6]);
      ctx.strokeStyle = stretch > 0.05 ? mix(this.col["line-2"], this.col.ember, Math.min(1, stretch)) : this.col["line-2"];
      ctx.lineWidth = Math.max(1, 3 - stretch * 1.6);
      ctx.stroke();
      if (mendT) {
        const t = (now - mendT.t0) / mendT.dur;
        ctx.globalAlpha = Math.max(0, 1 - t); ctx.strokeStyle = this.col.leaf; ctx.lineWidth = 5; ctx.stroke(); ctx.globalAlpha = 1;
      }
      // one way: the lane in the cut direction is dashed ember with a stop bar
      for (const [cutDir, lane, from, to] of [[ab, 4, a, b], [ba, -4, b, a]]) {
        if (!cutDir) continue;
        const gg = from === a ? g : this.linkGeom(b, a);
        ctx.beginPath();
        for (let s = 0; s <= 20; s++) { const [x, y] = this.qpt(gg, s / 20, from === a ? lane : -lane); s ? ctx.lineTo(x, y) : ctx.moveTo(x, y); }
        ctx.setLineDash([4, 5]); ctx.strokeStyle = this.col.ember; ctx.lineWidth = 1.6; ctx.stroke(); ctx.setLineDash([]);
        const [sx, sy] = this.qpt(gg, 0.72, from === a ? lane : -lane);
        ctx.beginPath(); ctx.arc(sx, sy, 5, 0, TAU); ctx.fillStyle = this.col.card; ctx.fill();
        ctx.strokeStyle = this.col.ember; ctx.lineWidth = 1.5; ctx.stroke();
        ctx.beginPath(); ctx.moveTo(sx - 3, sy + 3); ctx.lineTo(sx + 3, sy - 3); ctx.stroke();
      }
    }
  }

  drawClients(ctx, now) {
    const kindLetter = { admin: "A", producer: "P", fetcher: "F", committer: "C", hunter: "H", reader: "R" };
    for (const c of this.clients.values()) {
      if (c.tx !== undefined) { c.x = lerp(c.x, c.tx, 0.08); c.y = lerp(c.y, c.ty, 0.08); }
      const kind = this.clientKinds[c.id] || "";
      const flash = Math.max(0, 1 - (now - c.flash) / 400);
      ctx.beginPath(); ctx.arc(c.x, c.y, 10 + flash * 3, 0, TAU);
      ctx.fillStyle = this.col.card; ctx.fill();
      ctx.strokeStyle = flash > 0 ? this.col.leaf : this.col["line-2"]; ctx.lineWidth = 1.5 + flash; ctx.stroke();
      ctx.fillStyle = this.col["ink-2"]; ctx.font = `600 10px ${this.fontMono}`; ctx.textAlign = "center"; ctx.textBaseline = "middle";
      ctx.fillText(kindLetter[kind] || "·", c.x, c.y + 0.5);
    }
  }

  endpoint(e) {
    if (e.n) { const nd = this.nodes.get(e.n); const [x, y] = this.pos(nd); return [x, y, nd]; }
    const c = this.clients.get(e.c);
    return c ? [c.x, c.y, null] : null;
  }

  drawParticles(ctx, vnow, now) {
    const keep = [];
    ctx.save();
    ctx.globalCompositeOperation = this.dark ? "lighter" : "source-over";
    for (const p of this.parts) {
      const p0 = this.endpoint(p.from), p1 = this.endpoint(p.to);
      if (!p0 || !p1) continue;
      const t = 1 - (p.tA - vnow) / p.dur;
      if (t >= 1) {
        // arrival: a small splash on the receiver
        if (p.to.c !== undefined) { const c = this.clients.get(p.to.c); if (c) c.flash = now; }
        else if (p.alpha > 0.5) this.fx.push({ type: "splash", x: p1[0], y: p1[1], nd: p1[2], t0: now, dur: 380, color: p.color });
        continue;
      }
      keep.push(p);
      if (t <= 0) continue;
      if (!p.started) {
        p.started = true;
        if (p.beat && p0[2]) { const nd = p0[2]; if (now - nd.beatT > 220) { nd.beatT = now; this.fx.push({ type: "beat", nd, t0: now, dur: 900 }); } }
      }
      const tt = ease(t);
      let x, y;
      if (p.from.n && p.to.n) {
        const a = this.nodes.get(p.from.n), b = this.nodes.get(p.to.n);
        const lo = Math.min(a.id, b.id) === a.id;
        const g = lo ? this.linkGeom(a, b) : this.linkGeom(b, a);
        [x, y] = this.qpt(g, lo ? tt : 1 - tt, lo ? 4 : -4);
        // trim to the bark so a drop leaves and enters the edge of the trunk
      } else {
        const R0 = p0[2] ? this.R : 10, R1 = p1[2] ? this.R : 10;
        const dx = p1[0] - p0[0], dy = p1[1] - p0[1], l = Math.hypot(dx, dy) || 1;
        const sx = p0[0] + (dx / l) * R0, sy = p0[1] + (dy / l) * R0, ex = p1[0] - (dx / l) * R1, ey = p1[1] - (dy / l) * R1;
        const bend = Math.sin(tt * Math.PI) * 10 * Math.sin(p.wob);
        x = lerp(sx, ex, tt) + (-dy / l) * bend; y = lerp(sy, ey, tt) + (dx / l) * bend;
      }
      ctx.globalAlpha = p.alpha;
      ctx.beginPath(); ctx.arc(x, y, p.r * 2.4, 0, TAU); ctx.fillStyle = withA(p.color, 0.18); ctx.fill();
      ctx.beginPath(); ctx.arc(x, y, p.r, 0, TAU); ctx.fillStyle = p.color; ctx.fill();
    }
    ctx.restore();
    this.parts = keep;
  }

  drawNode(ctx, nd, now, vnow) {
    const [x, y] = this.pos(nd);
    const R = this.R;
    const col = this.col;
    const g = nd.g;
    const gray = nd.gray;
    const wood = (c) => mix(c, col.ash, gray * 0.85);
    // plug and cord (drawn under the trunk)
    this.drawPlug(ctx, nd, x, y);
    // leader halo
    if (nd.crown > 0.02) {
      const pulse = 0.5 + 0.5 * Math.sin(now / 520);
      ctx.beginPath(); ctx.arc(x, y, R + 8 + pulse * 2, 0, TAU);
      ctx.fillStyle = withA(col["sap-hi"], 0.16 * nd.crown); ctx.fill();
    }
    // shadow
    ctx.beginPath(); ctx.ellipse(x + 3, y + R * 0.92, R * 0.9, R * 0.18, 0, 0, TAU);
    ctx.fillStyle = withA(this.dark ? "#000000" : "#3a2010", this.dark ? 0.45 : 0.13); ctx.fill();
    // bark
    ctx.beginPath();
    const nb = nd.bark.length;
    for (let i = 0; i <= nb; i++) {
      const a = (i / nb) * TAU;
      const r = R * (1 + (nd.bark[i % nb] - 0.5) * 0.035);
      const px = x + Math.cos(a) * r, py = y + Math.sin(a) * r;
      i ? ctx.lineTo(px, py) : ctx.moveTo(px, py);
    }
    ctx.closePath();
    ctx.fillStyle = wood(col.bark); ctx.fill();
    // wood: light outer (unwritten capacity), pale sapwood (uncommitted), dark heartwood (committed)
    const Rw = R - 5;
    const full = Rw * 0.9;
    const coreR = Math.max(2, full * Math.sqrt(Math.min(1, nd.core / this.scale)));
    const sapR = Math.min(Rw - 1, coreR + Math.min(14, nd.sap * 2.2) + (nd.sap > 0.3 ? 1.5 : 0));
    const grd = ctx.createRadialGradient(x - R * 0.25, y - R * 0.3, 2, x, y, Rw);
    grd.addColorStop(0, wood(mix(col.sapwood, col.card, 0.45)));
    grd.addColorStop(1, wood(mix(col.sapwood, col["paper-3"], 0.35)));
    ctx.beginPath(); ctx.arc(x, y, Rw, 0, TAU); ctx.fillStyle = grd; ctx.fill();
    // the grain: faint rings all the way out (texture, not data)
    ctx.lineWidth = 0.8;
    for (let rr = 5, k = 0; rr < Rw - 1; rr += 4.2, k++) {
      ctx.beginPath();
      for (let s2 = 0; s2 <= 36; s2++) {
        const a = (s2 / 36) * TAU;
        const wob = 1 + (nd.bark[(s2 + k * 5) % nb] - 0.5) * 0.05;
        const px = x + Math.cos(a) * rr * wob, py = y + Math.sin(a) * rr * wob;
        s2 ? ctx.lineTo(px, py) : ctx.moveTo(px, py);
      }
      ctx.strokeStyle = withA(wood(col.mud), 0.13);
      ctx.stroke();
    }
    // fresh sap: what the node has written but not yet committed
    if (sapR > coreR + 0.5) {
      ctx.beginPath(); ctx.arc(x, y, sapR, 0, TAU); ctx.fillStyle = withA(wood(col.sap), 0.55); ctx.fill();
    }
    const hg = ctx.createRadialGradient(x, y, 0, x, y, coreR);
    hg.addColorStop(0, wood(mix(col.heart, col.bark, 0.45))); hg.addColorStop(0.8, wood(col.heart)); hg.addColorStop(1, wood(col["heart-2"]));
    ctx.beginPath(); ctx.arc(x, y, coreR, 0, TAU); ctx.fillStyle = hg; ctx.fill();
    // growth rings: one per `unit` committed records, same scale on every node
    const unit = niceUnit(this.scale / 12);
    const rings = Math.floor(nd.core / unit);
    ctx.lineWidth = 1;
    const first = Math.max(1, rings - 30);
    for (let k = first; k <= rings; k++) {
      const rr = full * Math.sqrt((k * unit) / this.scale);
      if (rr > coreR) break;
      ctx.beginPath();
      for (let s = 0; s <= 40; s++) {
        const a = (s / 40) * TAU;
        const wob = 1 + (nd.bark[(s + k * 3) % nb] - 0.5) * 0.035;
        const px = x + Math.cos(a) * rr * wob, py = y + Math.sin(a) * rr * wob;
        s ? ctx.lineTo(px, py) : ctx.moveTo(px, py);
      }
      ctx.strokeStyle = withA(wood(col.sapwood), k % 2 ? 0.42 : 0.24);
      ctx.stroke();
    }
    // the pith
    ctx.beginPath(); ctx.arc(x + 1, y - 1, Math.min(4, coreR * 0.3), 0, TAU); ctx.fillStyle = wood(col.bark); ctx.globalAlpha = 0.5; ctx.fill(); ctx.globalAlpha = 1;
    // commit pulse: the edge of the core glows when the high watermark moves
    const pt = (now - nd.pulseT) / 500;
    if (pt < 1 && nd.up) { ctx.beginPath(); ctx.arc(x, y, coreR, 0, TAU); ctx.strokeStyle = withA(col["sap-hi"], 0.9 * (1 - pt)); ctx.lineWidth = 2.5; ctx.stroke(); }
    // truncation: the core edge flashes ember
    const tt = (now - nd.truncT) / 1200;
    if (tt < 1) { ctx.beginPath(); ctx.arc(x, y, sapR + 2, 0, TAU); ctx.strokeStyle = withA(col.ember, 1 - tt); ctx.lineWidth = 3; ctx.setLineDash([3, 3]); ctx.stroke(); ctx.setLineDash([]); }
    // reduced motion: a static glow instead of travelling drops
    if (nd.glow && now - nd.glow < 300) { ctx.beginPath(); ctx.arc(x, y, R + 3, 0, TAU); ctx.strokeStyle = withA(col.sap, 0.5); ctx.lineWidth = 2; ctx.stroke(); }
    // cracks
    if (nd.crack > 0.01) {
      ctx.strokeStyle = this.dark ? "#000" : col.bark; ctx.lineWidth = 2; ctx.lineJoin = "round";
      for (const cr of nd.cracks) {
        ctx.beginPath();
        const upto = Math.ceil(cr.length * nd.crack);
        for (let s = 0; s < upto; s++) {
          const [a, f] = cr[s];
          const r = lerp(R * 0.08, R * 1.02, f);
          const px = x + Math.cos(a) * r, py = y + Math.sin(a) * r;
          s ? ctx.lineTo(px, py) : ctx.moveTo(px, py);
        }
        ctx.stroke();
      }
    }
    // recovering after restart: a sweep around the bark
    const rt = (now - nd.restartT) / 1100;
    if (rt < 1) {
      ctx.beginPath(); ctx.arc(x, y, R + 4, -Math.PI / 2, -Math.PI / 2 + TAU * ease(rt));
      ctx.strokeStyle = withA(col.leaf, 1 - rt * 0.6); ctx.lineWidth = 3; ctx.stroke();
    }
    // candidate: a dashed orbit that turns
    if (g && nd.up && (g.role === "candidate" || g.role === "pre-candidate")) {
      ctx.save(); ctx.translate(x, y); ctx.rotate(now / 600);
      ctx.beginPath(); ctx.arc(0, 0, R + 7, 0, TAU); ctx.setLineDash([5, 7]);
      ctx.strokeStyle = withA(col.ember, g.role === "candidate" ? 0.95 : 0.55); ctx.lineWidth = 2; ctx.stroke(); ctx.restore(); ctx.setLineDash([]);
    }
    const st = nd.st;
    const vn = this.now ?? vnow;
    // stalled clock: frost over the trunk and a clock whose hands have stopped
    if (st && st.up && st.clock_stalled_until_ms > vn) {
      ctx.beginPath(); ctx.arc(x, y, R - 2, 0, TAU); ctx.fillStyle = withA(col.frost, 0.28); ctx.fill();
      for (let i = 0; i < 8; i++) {
        const a = (i / 8) * TAU + 0.2;
        ctx.beginPath(); ctx.moveTo(x + Math.cos(a) * (R - 2), y + Math.sin(a) * (R - 2)); ctx.lineTo(x + Math.cos(a) * (R + 6), y + Math.sin(a) * (R + 6));
        ctx.strokeStyle = withA(col.frost, 0.8); ctx.lineWidth = 1.5; ctx.stroke();
      }
      this.badgeTimer(ctx, x + R * 0.78, y - R * 0.78, "clock", (st.clock_stalled_until_ms - vn), col.frost);
    }
    if (st && st.up && st.slow_disk_until_ms > vn) {
      ctx.save(); ctx.translate(x, y); ctx.rotate(now / 2400);
      ctx.beginPath(); ctx.arc(0, 0, R + 5, 0, TAU); ctx.setLineDash([2, 6]); ctx.strokeStyle = col.mud; ctx.lineWidth = 4; ctx.stroke(); ctx.restore(); ctx.setLineDash([]);
      this.badgeTimer(ctx, x - R * 0.78, y - R * 0.78, "disk", (st.slow_disk_until_ms - vn), col.mud);
    }
    // crown for the leader of the group in focus
    if (nd.crown > 0.02) {
      const ct = (now - nd.crownT) / 700;
      const s = ct < 1 ? back(ct) : 1;
      const cy = y - R - 13 - (ct < 1 ? (1 - ease(ct)) * 30 : 0);
      ctx.save(); ctx.translate(x, cy); ctx.scale(s * nd.crown, s * nd.crown);
      ctx.beginPath();
      ctx.moveTo(-11, 5); ctx.lineTo(-13, -6); ctx.lineTo(-5, 0); ctx.lineTo(0, -9); ctx.lineTo(5, 0); ctx.lineTo(13, -6); ctx.lineTo(11, 5); ctx.closePath();
      ctx.fillStyle = col.sap; ctx.fill(); ctx.strokeStyle = col.bark; ctx.lineWidth = 1.2; ctx.stroke();
      ctx.restore();
    }
    // badges: this node's role in every Raft group, in a small arc above it
    const groups = nd.groups || [];
    groups.forEach((gr, i) => {
      const a = -Math.PI / 2 + (i - (groups.length - 1) / 2) * 0.24 + (nd.crown > 0.5 ? 0 : 0);
      const br = R + (nd.crown > 0.5 ? 26 : 12);
      const bx = x + Math.cos(a) * br * (nd.crown > 0.5 ? 1.25 : 1), by = y + Math.sin(a) * br;
      if (nd.crown > 0.5 && Math.abs(bx - x) < 16) return; // the crown covers the middle badges
      const focus = gr.name === this.focus;
      const flash = nd.badgeT && nd.badgeT[gr.name] ? Math.max(0, 1 - (now - nd.badgeT[gr.name]) / 800) : 0;
      ctx.beginPath(); ctx.arc(bx, by, (focus ? 4.2 : 3.2) + flash * 3, 0, TAU);
      if (gr.role === "leader") { ctx.fillStyle = col.sap; ctx.fill(); }
      else if (gr.role === "candidate" || gr.role === "pre-candidate") { ctx.fillStyle = col.ember; ctx.fill(); }
      else { ctx.fillStyle = col.card; ctx.fill(); ctx.strokeStyle = col["ink-dim"]; ctx.lineWidth = 1; ctx.stroke(); }
      if (focus) { ctx.strokeStyle = col.ink; ctx.lineWidth = 1.2; ctx.stroke(); }
    });
    // labels
    ctx.textAlign = "center"; ctx.textBaseline = "alphabetic";
    const ly = y + R + 18;
    const role = !nd.up ? "down" : g ? ROLE_LABEL[g.role] || g.role : "starting";
    const roleCol = !nd.up ? col.ember : g && g.role === "leader" ? col.heart : g && /candidate/.test(g.role) ? col.ember : col["ink-2"];
    ctx.font = `600 ${this.R > 50 ? 17 : 14}px ${this.fontDisplay}`;
    ctx.fillStyle = col.ink;
    const name = `node ${nd.id}`;
    const nw = ctx.measureText(name + "  ").width;
    ctx.font = `600 ${this.R > 50 ? 11 : 10}px ${this.fontMono}`;
    const rl = role.toUpperCase();
    const rw = ctx.measureText(rl).width;
    const x0 = x - (nw + rw) / 2;
    ctx.textAlign = "left";
    ctx.font = `600 ${this.R > 50 ? 17 : 14}px ${this.fontDisplay}`; ctx.fillStyle = col.ink; ctx.fillText(name, x0, ly);
    ctx.font = `600 ${this.R > 50 ? 11 : 10}px ${this.fontMono}`; ctx.fillStyle = roleCol; ctx.fillText(rl, x0 + nw, ly);
    ctx.textAlign = "center";
    ctx.font = `500 ${this.R > 50 ? 11 : 9.5}px ${this.fontMono}`; ctx.fillStyle = col["ink-dim"];
    let sub = "";
    if (nd.up && g) sub = `term ${g.term} · log ${g.log_end} · hw ${g.high_watermark}`;
    else if (!nd.up) sub = nd.downMode ? nd.downMode : "pull the plug: crashed";
    else sub = "booting";
    ctx.fillText(sub, x, ly + 15);
  }

  badgeTimer(ctx, x, y, kind, left, color) {
    const col = this.col;
    ctx.beginPath(); ctx.arc(x, y, 11, 0, TAU); ctx.fillStyle = col.card; ctx.fill(); ctx.strokeStyle = color; ctx.lineWidth = 2; ctx.stroke();
    ctx.strokeStyle = color; ctx.lineWidth = 1.6;
    if (kind === "clock") { ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x, y - 6); ctx.moveTo(x, y); ctx.lineTo(x + 4, y + 2); ctx.stroke(); }
    else { ctx.beginPath(); ctx.ellipse(x, y - 3, 5, 2, 0, 0, TAU); ctx.moveTo(x - 5, y - 3); ctx.lineTo(x - 5, y + 3); ctx.moveTo(x + 5, y - 3); ctx.lineTo(x + 5, y + 3); ctx.stroke(); ctx.beginPath(); ctx.ellipse(x, y + 3, 5, 2, 0, 0, Math.PI); ctx.stroke(); }
    ctx.font = `600 10px ${this.fontMono}`; ctx.fillStyle = color; ctx.textAlign = "center";
    ctx.fillText(`${Math.ceil(left)} ms`, x, y + 24);
  }

  drawPlug(ctx, nd, x, y) {
    const col = this.col;
    let [px, py, a] = this.plugPos(nd);
    const d = this.drag && this.drag.node === nd.id && this.drag.kind === "plug" && this.drag.plug;
    if (d) { px += d[0]; py += d[1]; }
    const sx = x + Math.cos(a) * (this.R - 2), sy = y + Math.sin(a) * (this.R - 2);
    const taut = d ? Math.min(1, Math.hypot(...d) / (this.R * 0.9)) : 0;
    ctx.beginPath(); ctx.moveTo(sx, sy);
    const sag = nd.up ? 14 * (1 - taut) : 26;
    ctx.quadraticCurveTo((sx + px) / 2, (sy + py) / 2 + sag, px, py);
    ctx.strokeStyle = taut > 0.98 ? col.ember : mix(col["ink-dim"], col.ember, taut); ctx.lineWidth = 2; ctx.stroke();
    // the first time round, the leader's plug says what it is for
    if (nd.up && nd.crown > 0.5 && this.w >= 560 && this.hintUntil && performance.now() < this.hintUntil && !d) {
      const bob = Math.sin(performance.now() / 260) * 3;
      const right = Math.cos(a) > 0;
      const tx = px + (right ? 16 : -16) + (right ? bob : -bob);
      ctx.font = `600 11px ${this.fontMono}`; ctx.textAlign = right ? "left" : "right"; ctx.textBaseline = "middle";
      const label = "drag me: pull the plug";
      const tw = ctx.measureText(label).width;
      // keep the label on the stage: if it would run off an edge, slide it in and drop it under the plug
      let bx = right ? tx - 6 : tx - tw - 6, by = py - 11;
      const cl = Math.max(4, Math.min(this.w - tw - 16, bx));
      if (cl !== bx) { bx = cl; by = py + 16; }
      ctx.fillStyle = col.ink; ctx.beginPath();
      ctx.roundRect ? ctx.roundRect(bx, by, tw + 12, 22, 11) : ctx.rect(bx, by, tw + 12, 22);
      ctx.fill();
      ctx.textAlign = "left";
      ctx.fillStyle = col.paper; ctx.fillText(label, bx + 6, by + 11.5);
    }
    ctx.save(); ctx.translate(px, py); ctx.rotate(a + Math.PI / 2 + (nd.up ? 0 : 0.9));
    ctx.fillStyle = nd.up ? col.ink : col.ash;
    ctx.beginPath(); ctx.roundRect ? ctx.roundRect(-6, -5, 12, 11, 3) : ctx.rect(-6, -5, 12, 11); ctx.fill();
    ctx.fillRect(-4, 6, 2, 5); ctx.fillRect(2, 6, 2, 5);
    ctx.restore();
  }

  drawFx(ctx, now) {
    const keep = [];
    for (const f of this.fx) {
      const t = (now - f.t0) / f.dur;
      if (t < 0) { keep.push(f); continue; }
      if (t >= 1) continue;
      keep.push(f);
      if (f.type === "shock" || f.type === "beat") {
        const [x, y] = this.pos(f.nd);
        const r = this.R + (f.type === "beat" ? 4 + ease(t) * this.R * 0.9 : 6 + ease(t) * this.R * 1.6);
        ctx.beginPath(); ctx.arc(x, y, r, 0, TAU);
        ctx.strokeStyle = withA(f.type === "beat" ? this.col.sap : f.color, (1 - t) * (f.type === "beat" ? 0.55 : 0.9));
        ctx.lineWidth = f.type === "beat" ? 1.6 : 3 * (1 - t) + 1; ctx.stroke();
      } else if (f.type === "splash") {
        ctx.beginPath(); ctx.arc(f.x, f.y, 2 + t * 8, 0, TAU); ctx.strokeStyle = withA(f.color, 0.5 * (1 - t)); ctx.lineWidth = 1.2; ctx.stroke();
      } else if (f.type === "leaf" || f.type === "shard") {
        const [x, y] = this.pos(f.nd);
        const el = now - f.t0;
        const d = this.R * 0.6 + f.v * el;
        const px = x + Math.cos(f.a) * d, py = y + Math.sin(f.a) * d + (f.type === "shard" ? 0.00018 * el * el : 0.00005 * el * el);
        ctx.save(); ctx.translate(px, py); ctx.rotate(f.rot + el / 200); ctx.globalAlpha = 1 - t;
        ctx.fillStyle = f.color;
        if (f.type === "leaf") { ctx.beginPath(); ctx.ellipse(0, 0, 5, 2.4, 0, 0, TAU); ctx.fill(); }
        else { ctx.beginPath(); ctx.moveTo(-f.size, -f.size / 2); ctx.lineTo(f.size, 0); ctx.lineTo(-f.size / 3, f.size); ctx.closePath(); ctx.fill(); }
        ctx.restore();
      } else if (f.type === "spark") {
        const g = this.linkGeom(f.a, f.b);
        const [x, y] = this.qpt(g, 0.5);
        const el = now - f.t0;
        const d = f.v * el;
        ctx.beginPath(); ctx.moveTo(x + Math.cos(f.ang) * d * 0.6, y + Math.sin(f.ang) * d * 0.6); ctx.lineTo(x + Math.cos(f.ang) * d, y + Math.sin(f.ang) * d + 0.0002 * el * el);
        ctx.strokeStyle = withA(f.small ? this.col.sap : this.col.ember, 1 - t); ctx.lineWidth = f.small ? 1.2 : 2; ctx.stroke();
      } else if (f.type === "stamp") {
        const [x, y] = this.pos(f.nd);
        const s = t < 0.12 ? 1.7 - (t / 0.12) * 0.7 : 1;
        ctx.save(); ctx.translate(x, y); ctx.rotate(-0.16); ctx.scale(s, s);
        ctx.globalAlpha = t > 0.7 ? (1 - t) / 0.3 : 1;
        ctx.font = `700 ${Math.max(10, Math.round(this.R * 0.2))}px ${this.fontMono}`; ctx.textAlign = "center"; ctx.textBaseline = "middle";
        const tw = ctx.measureText(f.text).width + 14;
        const th = Math.max(16, this.R * 0.36);
        ctx.fillStyle = withA(this.col.card, 0.85); ctx.fillRect(-tw / 2, -th / 2, tw, th);
        ctx.strokeStyle = this.col.ember; ctx.lineWidth = 2.5; ctx.strokeRect(-tw / 2, -th / 2, tw, th);
        ctx.fillStyle = this.col.ember; ctx.fillText(f.text, 0, 1);
        ctx.restore();
      } else if (f.type === "tear") {
        const g = this.linkGeom(f.a, f.b);
        const [x, y] = this.qpt(g, 0.5);
        ctx.beginPath(); ctx.arc(x, y, 4 + ease(t) * 26, 0, TAU); ctx.strokeStyle = withA(this.col.ember, 1 - t); ctx.lineWidth = 2; ctx.stroke();
      }
    }
    this.fx = keep;
  }
}

function niceUnit(x) {
  const p = Math.pow(10, Math.floor(Math.log10(Math.max(1, x))));
  for (const m of [1, 2, 5, 10]) if (m * p >= x) return m * p;
  return 10 * p;
}

// colour helpers: the palette comes from CSS custom properties as hex or rgb()
const parsed = new Map();
function rgb(c) {
  if (parsed.has(c)) return parsed.get(c);
  let r = 128, g = 128, b = 128;
  const s = c.trim();
  if (s[0] === "#") {
    const h = s.length === 4 ? s.slice(1).split("").map((x) => x + x).join("") : s.slice(1, 7);
    r = parseInt(h.slice(0, 2), 16); g = parseInt(h.slice(2, 4), 16); b = parseInt(h.slice(4, 6), 16);
  } else {
    const m = s.match(/[\d.]+/g);
    if (m) [r, g, b] = m.map(Number);
  }
  const v = [r, g, b];
  parsed.set(c, v);
  return v;
}
export function withA(c, a) { const [r, g, b] = rgb(c); return `rgba(${r},${g},${b},${Math.max(0, Math.min(1, a)).toFixed(3)})`; }
export function mix(c1, c2, t) {
  const a = rgb(c1), b = rgb(c2);
  return `rgb(${Math.round(lerp(a[0], b[0], t))},${Math.round(lerp(a[1], b[1], t))},${Math.round(lerp(a[2], b[2], t))})`;
}
