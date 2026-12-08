// The side panels: per-node log strips, the event feed and the client operations.
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

// Leader epochs get colours along the wood: older epochs darker.
const EPOCH = ["#8a3219", "#b5532c", "#d9871f", "#6e8f3a", "#3f7a8a", "#7a4f8a", "#a8402e", "#c9a03a"];
export const epochColor = (e) => EPOCH[((e % EPOCH.length) + EPOCH.length) % EPOCH.length];

export class LogView {
  constructor(el) {
    this.el = el;
    this.prev = {};
  }
  // logs: {group, from, to, nodes: {id: records|null}}; st: a state result
  render(logs, st, opts = {}) {
    if (!logs || !st) return;
    const { group, from, to } = logs;
    const span = Math.max(1, to - from);
    const rows = [];
    // the record most nodes hold at each offset; a different one is a divergence
    const major = {};
    for (const recs of Object.values(logs.nodes)) for (const r of recs || []) {
      const k = r.offset;
      const v = r.epoch + "/" + r.key;
      (major[k] ||= {})[v] = (major[k][v] || 0) + 1;
    }
    const best = {};
    for (const [k, m] of Object.entries(major)) best[k] = Object.entries(m).sort((a, b) => b[1] - a[1])[0][0];
    for (const n of st.nodes) {
      const g = (n.groups || []).find((x) => x.name === group);
      const recs = logs.nodes[n.id];
      const prevEnd = this.prev[n.id];
      const cells = [];
      const w = 100 / span;
      if (recs && recs.length) {
        for (const r of recs) {
          const left = ((r.offset - from) / span) * 100;
          const unc = g && r.offset >= g.high_watermark;
          const div = best[r.offset] && best[r.offset] !== r.epoch + "/" + r.key;
          cells.push(`<div class="cell${unc ? " unc" : ""}${div ? " div" : ""}" style="left:${left}%;width:calc(${w}% - 1px);background:${epochColor(r.epoch)}" title="offset ${r.offset}, leader epoch ${r.epoch}, key ${esc(r.key)}, ${r.value_bytes} bytes${unc ? ", not committed" : ""}${div ? ", differs from the other nodes" : ""}"></div>`);
        }
      }
      // records this node had a frame ago and no longer has: truncated
      if (!opts.still && g && prevEnd !== undefined && prevEnd.inc === n.incarnation && g.log_end < prevEnd.end) {
        for (let o = Math.max(g.log_end, from); o < Math.min(prevEnd.end, to); o++) {
          cells.push(`<div class="cell gone" style="left:${((o - from) / span) * 100}%;width:calc(${w}% - 1px)"></div>`);
        }
      }
      if (g) this.prev[n.id] = { end: g.log_end, inc: n.incarnation };
      const marks = [];
      if (g && g.high_watermark >= from) marks.push(`<div class="mark hw" style="left:${Math.min(100, ((g.high_watermark - from) / span) * 100)}%" title="high watermark ${g.high_watermark}"></div>`);
      if (g && g.synced_to >= from && g.synced_to !== g.log_end) marks.push(`<div class="mark sync" style="left:${Math.min(100, ((g.synced_to - from) / span) * 100)}%" title="synced to ${g.synced_to}"></div>`);
      const empty = !n.up ? `<div class="empty">down: the log is on its disk until it restarts</div>` : recs && !recs.length ? `<div class="empty">no records in this window</div>` : "";
      rows.push(`<div class="lrow${n.up ? "" : " down"}"><div class="who">node ${n.id}<small>${g ? `${g.role} · t${g.term}` : n.up ? "" : "down"}</small></div>
        <div class="strip">${cells.join("")}${marks.join("")}${empty}</div></div>`);
    }
    this.el.innerHTML = `<div class="lgroup"><span>${esc(group)}: offsets ${from} to ${Math.max(from, to - 1)}</span><span>${opts.still ? "at the moment shown" : "live"}</span></div>
      ${rows.join("")}
      <div class="axis"><span></span><div><span>${from}</span><span>${to}</span></div></div>
      <div class="loglegend"><span><i style="background:${epochColor(1)}"></i>epoch 1</span><span><i style="background:${epochColor(2)}"></i>2</span><span><i style="background:${epochColor(3)}"></i>3 …</span>
      <span><i style="background:var(--ink-dim);opacity:.45"></i>not committed</span><span><i style="outline:2px solid var(--ember);background:transparent"></i>diverges</span>
      <span><i style="background:var(--leaf)"></i>high watermark</span><span><i style="border-left:2px dotted var(--frost)"></i>synced</span></div>`;
  }
}

const KINDS = [
  ["peer", "var(--sap)", "Raft"],
  ["request", "var(--leaf)", "requests"],
  ["response", "var(--leaf-2)", "responses"],
  ["tick", "var(--ink-dim)", "timers"],
  ["client-timer", "var(--line-2)", "client timers"],
  ["checkpoint", "var(--frost)", "checks"],
  ["conn-closed", "var(--ember)", "closed"],
  ["input", "var(--heart)", "your inputs"],
];
const KCOLOR = Object.fromEntries(KINDS.map(([k, c]) => [k, c]));

export class Feed {
  constructor(el, filtersEl, onPick) {
    this.el = el;
    this.onPick = onPick;
    this.items = [];
    this.on = new Set(["peer", "request", "response", "checkpoint", "conn-closed", "input"]);
    this.q = "";
    this.dirty = true;
    this.follow = true;
    this.hl = -1;
    filtersEl.innerHTML = KINDS.map(([k, c, label]) => `<button type="button" data-k="${k}" aria-pressed="${this.on.has(k)}"><span style="color:${c}">●</span> ${label}</button>`).join("") +
      `<input type="search" placeholder="filter text" aria-label="Filter events by text">`;
    filtersEl.addEventListener("click", (e) => {
      const b = e.target.closest("button[data-k]");
      if (!b) return;
      const k = b.dataset.k;
      this.on.has(k) ? this.on.delete(k) : this.on.add(k);
      b.setAttribute("aria-pressed", this.on.has(k));
      this.dirty = true;
      this.render();
    });
    filtersEl.querySelector("input").addEventListener("input", (e) => { this.q = e.target.value.toLowerCase(); this.dirty = true; this.render(); });
    el.addEventListener("scroll", () => { this.follow = el.scrollTop + el.clientHeight >= el.scrollHeight - 30; });
    el.addEventListener("click", (e) => {
      const row = e.target.closest(".ev");
      if (row && row.dataset.i) this.onPick(Number(row.dataset.i));
    });
  }
  reset() { this.items = []; this.dirty = true; this.hl = -1; }
  push(events) {
    for (const e of events) this.items.push(e);
    if (this.items.length > 6000) this.items.splice(0, this.items.length - 5000);
    this.dirty = true;
  }
  note(text, t, i) { this.items.push({ kind: "input", text, t_ms: t, i, input: true }); this.dirty = true; }
  flag(f) { this.items.push({ kind: "input", text: "⚑ " + f.text, t_ms: f.t_ms, i: f.event, flag: true }); this.dirty = true; }
  highlight(i) { this.hl = i; this.follow = false; this.dirty = true; this.render(); const r = this.el.querySelector(".hl"); r && r.scrollIntoView({ block: "center" }); }
  render() {
    if (!this.dirty) return;
    this.dirty = false;
    const q = this.q;
    const out = [];
    for (let k = this.items.length - 1; k >= 0 && out.length < 400; k--) {
      const e = this.items[k];
      if (!this.on.has(e.kind) && !(e.kind === "tick" && this.on.has("tick"))) continue;
      if (q && !(e.text || "").toLowerCase().includes(q)) continue;
      out.push(e);
    }
    out.reverse();
    this.el.innerHTML = out.map((e) => {
      const who = e.node ? "n" + e.node : e.client !== undefined ? "c" + e.client : "";
      const from = e.from ? `n${e.from}→` : "";
      return `<div class="ev${e.flag ? " flag" : e.input ? " input" : ""}${e.i === this.hl && !e.input ? " hl" : ""}" ${e.i ? `data-i="${e.i}"` : ""} title="${e.i ? "Rewind the cluster to just after this event" : ""}">
        <span class="i">${e.i ?? ""}</span><span class="t">${e.t_ms ?? ""}</span><span class="k" style="background:${KCOLOR[e.kind] || "var(--ink-dim)"}"></span>
        <span class="x">${esc(from + who)} ${esc(e.text)}</span></div>`;
    }).join("");
    if (this.follow) this.el.scrollTop = this.el.scrollHeight;
  }
}

export class Ops {
  constructor(el, statsEl) {
    this.el = el;
    this.statsEl = statsEl;
    this.map = new Map();
    this.dirty = true;
  }
  reset() { this.map.clear(); this.dirty = true; }
  push(ops) {
    for (const o of ops) this.map.set(o.id, o);
    if (this.map.size > 800) {
      const ids = [...this.map.keys()].sort((a, b) => a - b);
      for (const id of ids.slice(0, ids.length - 600)) this.map.delete(id);
    }
    if (ops.length) this.dirty = true;
  }
  kinds() {
    const k = {};
    for (const o of this.map.values()) k[o.client] = o.client_kind;
    return k;
  }
  render(st) {
    if (st && st.stats) {
      const s = st.stats;
      this.statsEl.innerHTML = `<div><b>${s.RecordsAcked.toLocaleString("en")}</b>records acked</div><div><b>${s.ProduceUnknown.toLocaleString("en")}</b>produce outcome unknown</div><div><b>${s.CommitsAcked.toLocaleString("en")}</b>offset commits acked</div>`;
    }
    if (!this.dirty) return;
    this.dirty = false;
    const ids = [...this.map.keys()].sort((a, b) => b - a).slice(0, 160);
    this.el.innerHTML = ids.map((id) => {
      const o = this.map.get(id);
      const cls = o.pending ? "pend" : /^acknowledged|^committed|^created|^coordinator|^producer|^controller|^\d+/.test(o.outcome) ? "ok" : /^no answer|unknown/.test(o.outcome) ? "unk" : "no";
      const out = o.pending ? "waiting…" : o.outcome;
      return `<div class="op"><span>${o.sent_ms}</span><span>${esc(o.client_kind)} ${o.client}</span><span class="o"><b>${esc(o.api)}</b> → n${o.node} <span class="${cls}">${esc(out)}</span></span></div>`;
    }).join("");
  }
}
