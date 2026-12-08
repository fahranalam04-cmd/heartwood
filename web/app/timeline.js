// The timeline under the stage: virtual time from 0 to now, with a mark for each of
// your inputs, each election in the group in focus, each invariant flag and the
// finish. Clicking a mark rewinds the cluster to that moment.
import { withA } from "./scene.js";

const GLYPH = { crash: "⏻", restart: "↻", partition: "✂", heal: "∞", slow_disk: "⧗", stall_clock: "❄", network: "≈", finish: "⚖", step: "·" };

export class Timeline {
  constructor(canvas, tip, onPick) {
    this.c = canvas;
    this.ctx = canvas.getContext("2d");
    this.tip = tip;
    this.onPick = onPick;
    this.marks = [];
    this.now = 0;
    this.disp = 0;
    this.hover = null;
    this.peek = null;
    new ResizeObserver(() => this.resize()).observe(canvas.parentElement);
    canvas.addEventListener("pointermove", (e) => { this.hover = this.at(e); this.showTip(); });
    canvas.addEventListener("pointerleave", () => { this.hover = null; this.showTip(); });
    canvas.addEventListener("click", (e) => { const m = this.at(e); if (m) this.onPick(m); });
    this.resize();
  }
  resize() {
    const r = this.c.parentElement.getBoundingClientRect();
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    this.w = r.width; this.h = r.height;
    this.c.width = Math.round(r.width * dpr); this.c.height = Math.round(r.height * dpr);
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  }
  reset() { this.marks = []; this.now = 0; this.disp = 0; this.peek = null; }
  add(m) { this.marks.push(m); }
  get span() { return Math.max(1000, Math.ceil((this.now * 1.08) / 500) * 500); }
  x(t) { return 10 + (t / this.span) * (this.w - 20); }
  at(e) {
    const r = this.c.getBoundingClientRect();
    const x = e.clientX - r.left, y = e.clientY - r.top;
    let best = null, bd = 9;
    for (const m of this.marks) {
      const d = Math.abs(this.x(m.t) - x) + (Math.abs(this.rowY(m) - y) > 12 ? 20 : 0);
      if (d < bd) { bd = d; best = m; }
    }
    return best;
  }
  rowY(m) { return m.kind === "flag" || m.kind === "elect" ? 8 : 20; }
  showTip() {
    const m = this.hover;
    this.tip.classList.toggle("show", !!m);
    this.c.style.cursor = m ? "pointer" : "default";
    if (!m) return;
    this.tip.textContent = `${m.t} ms · ${m.label}`;
    this.tip.style.left = Math.max(60, Math.min(this.w - 60, this.x(m.t))) + "px";
  }
  draw(col, font) {
    const { ctx, w, h } = this;
    ctx.clearRect(0, 0, w, h);
    // the trunk: a thin bar with a tick every 100 virtual ms
    const y0 = 20;
    ctx.fillStyle = col["paper-2"];
    ctx.beginPath(); ctx.roundRect ? ctx.roundRect(10, y0 - 4, w - 20, 8, 4) : ctx.rect(10, y0 - 4, w - 20, 8); ctx.fill();
    const span = this.span;
    const step = span > 20000 ? 2000 : span > 8000 ? 1000 : span > 3000 ? 500 : 100;
    ctx.font = `500 9.5px ${font}`; ctx.textAlign = "center"; ctx.textBaseline = "top";
    for (let t = 0; t <= span; t += step) {
      const x = this.x(t);
      ctx.fillStyle = col["line-2"]; ctx.fillRect(x, y0 + 5, 1, 4);
      if ((t / step) % (step >= 1000 ? 2 : 5) === 0) {
        ctx.fillStyle = col["ink-dim"];
        ctx.textAlign = t === 0 ? "left" : x > w - 30 ? "right" : "center";
        ctx.fillText(t >= 1000 ? t / 1000 + " s" : t + " ms", t === 0 ? x - 2 : x, y0 + 11);
      }
    }
    const xn = this.x(this.disp);
    ctx.save(); ctx.beginPath(); ctx.roundRect ? ctx.roundRect(10, y0 - 4, Math.max(0, xn - 10), 8, 4) : ctx.rect(10, y0 - 4, xn - 10, 8); ctx.clip();
    ctx.fillStyle = col.heart; ctx.fillRect(10, y0 - 4, xn, 8);
    for (let t = 100; t <= this.disp; t += 100) { ctx.fillStyle = withA(col.sapwood, (t / 100) % 10 === 0 ? 0.7 : 0.3); ctx.fillRect(this.x(t), y0 - 4, 1, 8); }
    ctx.restore();
    ctx.textBaseline = "middle";
    for (const m of this.marks) {
      const x = this.x(m.t);
      const hov = this.hover === m;
      if (m.kind === "flag") {
        ctx.fillStyle = col.ember;
        ctx.beginPath(); ctx.moveTo(x, 2); ctx.lineTo(x + 4.5, 7.5); ctx.lineTo(x, 13); ctx.lineTo(x - 4.5, 7.5); ctx.closePath(); ctx.fill();
      } else if (m.kind === "elect") {
        ctx.beginPath(); ctx.moveTo(x - 5, 11); ctx.lineTo(x - 5.5, 4); ctx.lineTo(x - 2, 7); ctx.lineTo(x, 3); ctx.lineTo(x + 2, 7); ctx.lineTo(x + 5.5, 4); ctx.lineTo(x + 5, 11); ctx.closePath();
        ctx.fillStyle = col.sap; ctx.fill();
      } else {
        ctx.beginPath(); ctx.arc(x, y0, hov ? 8 : 6.5, 0, Math.PI * 2);
        ctx.fillStyle = m.kind === "finish" ? col.leaf : col.ink; ctx.fill();
        ctx.strokeStyle = col.card; ctx.lineWidth = 1.5; ctx.stroke();
        ctx.fillStyle = col.paper; ctx.font = `600 8.5px ${font}`; ctx.textAlign = "center";
        ctx.fillText(GLYPH[m.op] || "•", x, y0 + 0.5);
      }
    }
    // playhead
    ctx.fillStyle = col.ink; ctx.fillRect(xn - 1, y0 - 9, 2, 18);
    if (this.peek !== null) {
      const xp = this.x(this.peek);
      ctx.strokeStyle = col.sap; ctx.lineWidth = 2; ctx.setLineDash([3, 3]);
      ctx.beginPath(); ctx.moveTo(xp, 2); ctx.lineTo(xp, h - 2); ctx.stroke(); ctx.setLineDash([]);
    }
  }
}
