// Heartwood console: plain JavaScript, no build step. It reads /api/overview every
// two seconds, tails a partition with /api/tail and produces with /api/produce.
"use strict";

const $ = (sel) => document.querySelector(sel);

function el(tag, attrs, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === "class") e.className = v; else e.setAttribute(k, v);
  }
  for (const c of children) e.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return e;
}

function fillTable(table, rows) {
  const body = table.querySelector("tbody");
  body.replaceChildren(...rows);
}

function num(v) { return el("td", { class: "num" }, v < 0 ? "–" : v.toLocaleString()); }
function bytes(n) {
  if (n < 1024) return n + " B";
  if (n < 1 << 20) return (n / 1024).toFixed(1) + " KiB";
  return (n / (1 << 20)).toFixed(1) + " MiB";
}

let last = null;

async function refresh() {
  let ov;
  try {
    const r = await fetch("/api/overview", { cache: "no-store" });
    ov = await r.json();
  } catch (e) {
    $("#errors").hidden = false;
    $("#errors").textContent = "Cannot reach the broker: " + e;
    return;
  }
  last = ov;
  if (ov.error) {
    $("#errors").hidden = false;
    $("#errors").textContent = ov.error;
    return;
  }
  $("#node").textContent = `node ${ov.node_id} · cluster ${ov.cluster_id || "?"} · ${ov.version} · overview in ${ov.took_ms} ms`;
  const ready = $("#ready");
  ready.textContent = ov.ready ? "ready" : "not ready";
  ready.className = "pill " + (ov.ready ? "ok" : "bad");
  ready.title = ov.ready_reason;
  $("#errors").hidden = !(ov.errors && ov.errors.length);
  $("#errors").textContent = (ov.errors || []).join("\n");

  fillTable($("#brokers"), (ov.brokers || []).map((b) =>
    el("tr", {}, el("td", {}, b.id + (b.id === ov.node_id ? " (this node)" : "")), el("td", { class: "num" }, `${b.host}:${b.port}`),
      el("td", {}, b.controller ? "controller (metadata leader)" : ""))));

  const showInternal = $("#show-internal").checked;
  const topicRows = [];
  for (const t of ov.topics || []) {
    if (t.internal && !showInternal) continue;
    t.partitions.forEach((p, i) => {
      const tail = el("button", { type: "button" }, "tail");
      tail.onclick = () => startTail(t.name, p.partition);
      topicRows.push(el("tr", {}, el("td", {}, i === 0 ? t.name + (t.error ? " (" + t.error + ")" : "") : ""),
        el("td", { class: "num" }, p.partition), el("td", { class: "num" }, p.leader < 0 ? "none" : p.leader),
        num(p.leader_epoch), el("td", { class: "num" }, (p.replicas || []).join(", ")), el("td", { class: "num" }, (p.isr || []).join(", ")),
        num(p.log_start), num(p.high_watermark), el("td", {}, p.error ? p.error : tail)));
    });
  }
  fillTable($("#topics"), topicRows);

  const groupRows = [];
  for (const g of ov.groups || []) {
    const offs = g.offsets && g.offsets.length ? g.offsets : [null];
    offs.forEach((o, i) => {
      groupRows.push(el("tr", {},
        el("td", {}, i === 0 ? g.id + (g.error ? " (" + g.error + ")" : "") : ""),
        el("td", {}, i === 0 ? g.state : ""), el("td", { class: "num" }, i === 0 ? g.coordinator : ""),
        el("td", {}, i === 0 ? (g.members || []).map((m) => m.client_id).join(", ") || "none" : ""),
        el("td", { class: "num" }, o ? `${o.topic}-${o.partition}` : "no commits"), o ? num(o.committed) : el("td"),
        o ? num(o.high_watermark) : el("td"), o ? num(o.lag) : el("td")));
    });
  }
  if (!groupRows.length) groupRows.push(el("tr", {}, el("td", { colspan: "8", class: "muted" }, "No consumer groups.")));
  fillTable($("#groups"), groupRows);

  fillTable($("#local"), (ov.local_raft_groups || []).map((g) => el("tr", {}, el("td", {}, g.name), el("td", {}, g.role),
    num(g.term), num(g.leader), num(g.high_watermark), num(g.log_end), el("td", { class: "num" }, bytes(g.size_bytes)), num(g.segments))));

  for (const id of ["#tail-topic", "#produce-topic"]) {
    const sel = $(id);
    const names = (ov.topics || []).filter((t) => !t.internal).map((t) => t.name);
    const current = sel.value;
    if (sel.options.length !== names.length || [...sel.options].some((o, i) => o.value !== names[i])) {
      sel.replaceChildren(...names.map((n) => el("option", { value: n }, n)));
      if (names.includes(current)) sel.value = current;
    }
  }
}

// ---- live tail
let tail = null; // {topic, partition, offset, stop}

function startTail(topic, partition) {
  $("#tail-topic").value = topic;
  $("#tail-partition").value = partition;
  stopTail();
  const t = { topic, partition, offset: -1, stop: false };
  tail = t;
  $("#tail").replaceChildren();
  $("#tail-button").textContent = "Stop";
  $("#tail-status").textContent = `Tailing ${topic}-${partition}…`;
  (async () => {
    while (!t.stop) {
      let res;
      try {
        const q = new URLSearchParams({ topic, partition, offset: t.offset });
        res = await (await fetch("/api/tail?" + q, { cache: "no-store" })).json();
      } catch (e) {
        res = { error: String(e) };
      }
      if (t.stop) return;
      if (res.error) {
        $("#tail-status").textContent = `${topic}-${partition}: ${res.error}; retrying`;
        await new Promise((r) => setTimeout(r, 1000));
        continue;
      }
      $("#tail-status").textContent = `Tailing ${topic}-${partition} from its leader at ${res.leader_address} · high watermark ${res.high_watermark}`;
      for (const rec of res.records || []) {
        const li = el("li", {}, el("span", { class: "off" }, rec.offset));
        if (rec.encoding === "compressed") li.append(el("span", { class: "muted" }, rec.note));
        else {
          if (rec.key) li.append(el("span", { class: "key" }, rec.key));
          li.append(rec.encoding === "null" ? el("span", { class: "muted" }, "null") : rec.value);
          if (rec.encoding === "hex") li.append(el("span", { class: "muted" }, " (hex)"));
        }
        $("#tail").append(li);
        while ($("#tail").children.length > 500) $("#tail").firstChild.remove();
        $("#tail").scrollTop = $("#tail").scrollHeight;
      }
      t.offset = res.next_offset;
    }
  })();
}

function stopTail() {
  if (tail) tail.stop = true;
  tail = null;
  $("#tail-button").textContent = "Start";
}

$("#tail-form").addEventListener("submit", (e) => {
  e.preventDefault();
  if (tail) { stopTail(); $("#tail-status").textContent = "Stopped."; return; }
  const topic = $("#tail-topic").value;
  if (topic) startTail(topic, Number($("#tail-partition").value));
});

// ---- produce
$("#produce-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const body = { topic: $("#produce-topic").value, partition: Number($("#produce-partition").value), value: $("#produce-value").value };
  if ($("#produce-key").value !== "") body.key = $("#produce-key").value;
  $("#produce-status").textContent = "Sending…";
  try {
    const res = await (await fetch("/api/produce", { method: "POST", body: JSON.stringify(body), headers: { "Content-Type": "application/json" } })).json();
    $("#produce-status").textContent = res.error ? "Refused: " + res.error : `Acknowledged at offset ${res.offset} by the leader at ${res.leader_address}.`;
  } catch (err) {
    $("#produce-status").textContent = "Failed: " + err;
  }
});

$("#show-internal").addEventListener("change", refresh);
refresh();
setInterval(refresh, 2000);
