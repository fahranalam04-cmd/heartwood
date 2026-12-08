// The checker's verdict, as the simulator returns it from `verdict` after `finish`.
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

// docs/DESIGN.md section 9, numbered as in internal/sim/checker.go
export const INVARIANTS = {
  0: ["The cluster converged", "After every fault was healed, the cluster must answer and its logs must read back within the time allowed."],
  1: ["No acknowledged record is lost", "Every record a produce with acks=all was told succeeded is in the final log of its partition, at the offset the answer gave."],
  2: ["Offsets are gap-free and ordered as acknowledged", "Every offset up to the high watermark appears once, and a batch acknowledged before another was sent has the lower offsets."],
  3: ["No duplicates from an idempotent producer", "Each (producer id, epoch, sequence) appears at most once in the final log."],
  4: ["Committed offsets never regress", "An offset read returns at least the largest commit acknowledged before the read was sent."],
  5: ["At most one leader per group per term", "Observed on the nodes after every event."],
  6: ["Replicas' committed prefixes agree", "Below the smaller high watermark, any two nodes hold the same epochs and the same bytes."],
  7: ["A crash forgets nothing acknowledged", "After a restart a node is not behind any position it acknowledged to a leader, nor its term and vote behind what it sent."],
  8: ["Nodes pass their internal checks", "A node failed an internal consistency check, or could not start on its own disk."],
};

const RING_OK = `<svg viewBox="0 0 72 72" aria-hidden="true"><circle cx="36" cy="36" r="33" fill="var(--bark)"/><circle cx="36" cy="36" r="29" fill="var(--sapwood)"/>
  <circle cx="36" cy="36" r="24" fill="var(--heart)"/><circle cx="36" cy="36" r="18" fill="none" stroke="var(--sapwood)" stroke-opacity=".45"/><circle cx="36" cy="36" r="12" fill="none" stroke="var(--sapwood)" stroke-opacity=".45"/>
  <path d="M24 37l8 8 16-18" fill="none" stroke="#fff6e6" stroke-width="5" stroke-linecap="round" stroke-linejoin="round" pathLength="1" stroke-dasharray="1" stroke-dashoffset="1"><animate attributeName="stroke-dashoffset" to="0" dur=".5s" begin=".25s" fill="freeze"/></path></svg>`;
const RING_BAD = `<svg viewBox="0 0 72 72" aria-hidden="true"><circle cx="36" cy="36" r="33" fill="var(--bark)"/><circle cx="36" cy="36" r="29" fill="var(--ash)"/>
  <circle cx="36" cy="36" r="24" fill="var(--ember)"/><path d="M36 3 L31 20 L40 30 L33 44 L41 56 L37 69" fill="none" stroke="var(--bark)" stroke-width="3" stroke-linejoin="round"/>
  <path d="M5 30 L20 33 L28 40" fill="none" stroke="var(--bark)" stroke-width="2.4" stroke-linejoin="round"/></svg>`;

export function renderVerdict(el, v, ctx) {
  const broken = {};
  for (const text of v.violations || []) {
    const inv = text.split(":")[0];
    (broken[inv] ||= { texts: [], flags: [] }).texts.push(text.slice(inv.length + 1).trim());
  }
  for (const f of v.flags || []) (broken[f.invariant] ||= { texts: [], flags: [] }).flags.push(f);
  const invs = Object.keys(broken).sort();
  const s = v.stats || {};
  const pass = v.passed;
  const stat = (label, val) => `<div><b>${typeof val === "number" ? val.toLocaleString("en") : esc(val)}</b>${label}</div>`;
  const head = pass
    ? `<div class="vhead">${RING_OK}<div><h2>Passed</h2><p>The cluster converged and the checker found no invariant broken: ${(s.RecordsAcked || 0).toLocaleString("en")} acknowledged records, all in the final logs.</p></div></div>`
    : `<div class="vhead">${RING_BAD}<div><h2>Caught: ${invs.length === 1 ? "invariant " + invs[0] : invs.length + " invariants"} broken</h2>
       <p>${v.converged ? "The cluster converged, but" : "The cluster did not converge, and"} the checker found ${(v.flags_total || 0).toLocaleString("en")} flag${v.flags_total === 1 ? "" : "s"}${(v.violations || []).length ? ` and ${(v.violations || []).length} violation${v.violations.length === 1 ? "" : "s"} in the final logs` : ""}.</p></div></div>`;
  const stats = `<div class="vstats">${stat("events", s.Events || 0)}${stat("virtual ms", s.VirtualMs || 0)}${stat("records acked", s.RecordsAcked || 0)}${stat("elections", s.Elections || 0)}</div>`;
  const cards = invs.map((inv) => {
    const [name, what] = INVARIANTS[inv] || [`Invariant ${inv}`, ""];
    const b = broken[inv];
    const flags = b.flags.slice(0, 6).map((f) => {
      const ctxRows = (f.events || []).slice(-8).map((e) => `<div class="${e.i === f.event ? "me" : ""}">${e.i} · ${e.t_ms} ms · ${e.node ? "n" + e.node + " " : ""}${esc(e.text)}</div>`).join("");
      return `<div class="flag"><div><div class="ft">${esc(f.text.slice(inv.length + 1).trim())}</div>
        <div class="fm">about event ${f.event} at ${f.t_ms} ms${f.found_at_event !== f.event ? `, found at event ${f.found_at_event}` : ""}</div></div>
        <button class="sbtn" type="button" data-peek="${f.event}" data-t="${f.t_ms}">Show this moment</button>
        ${ctxRows ? `<details><summary>the events leading to it</summary>${ctxRows}</details>` : ""}</div>`;
    }).join("");
    const more = b.flags.length > 6 ? `<div class="fm">and ${b.flags.length - 6} more flags of this invariant in this list</div>` : "";
    const texts = !b.flags.length ? b.texts.slice(0, 4).map((t) => `<div class="flag"><div class="ft">${esc(t)}</div></div>`).join("") : "";
    return `<div class="inv"><h3><small>invariant ${esc(inv)}</small>${esc(name)}</h3><p>${esc(what)}</p><div class="flagl">${flags}${more}${texts}</div></div>`;
  }).join("");
  const why = ctx.why ? `<p class="why">${ctx.why}</p>` : "";
  const shown = (v.flags || []).length < (v.flags_total || 0) ? `<p class="fm">The first ${(v.flags || []).length} of ${v.flags_total} flags are listed.</p>` : "";
  el.innerHTML = `<div class="vcard ${pass ? "pass" : "fail"}" role="dialog" aria-modal="false" aria-labelledby="vh">
    <button class="close vclose ibtn" type="button" aria-label="Close the verdict" data-close>✕</button>
    ${head.replace("<h2>", '<h2 id="vh">')}${stats}<div class="vinv">${cards}</div>${shown}
    <div class="vfoot">${why}
      <span class="hashline">final hash <code>${esc(v.hash)}</code></span>
      <button class="sbtn go" type="button" data-copy>Copy link to this run</button>
      ${ctx.replayOther ? `<button class="sbtn${pass ? " warn" : ""}" type="button" data-other>${esc(ctx.replayOther)}</button>` : ""}
      <button class="sbtn" type="button" data-again>New run</button>
    </div></div>`;
  el.hidden = false;
}
