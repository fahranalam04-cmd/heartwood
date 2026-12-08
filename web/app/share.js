// A run is a pure function of (seed, profile, planted bug, input log). This module
// puts all four in the URL fragment, so a link replays the exact run, and turns the
// input log into a scenario file that cmd/simreplay plays natively.
//
// Fragment: #seed=7&profile=manual-3&plant=ack-before-quorum&log=<log>
// The log is a compact text, one token per input, joined by "_":
//   r25      run {ms: 25}               r25x40   the same input 40 times in a row
//   s1       step {n: 1}                (x works for any token)
//   c2p c2t c2u   crash node 2: power, torn, lose-unsynced
//   R2       restart node 2
//   p1.2     partition {nodes: [1, 2]}  o1      the same, one way
//   h        heal
//   d1.300   slow_disk {node: 1, ms: 300}
//   k3.800   stall_clock {node: 3, ms: 800}
//   n5.5.20  network {drop_pct: 5, dup_pct: 5, max_delay_ms: 20}
//   f        finish                     e       run_to_end
// Longer logs are deflated and base64url-encoded, with a "z" in front.

const MODES = { power: "p", torn: "t", "lose-unsynced": "u" };
const MODE_OF = { p: "power", t: "torn", u: "lose-unsynced" };

function token(inp) {
  const a = inp.args || {};
  switch (inp.op) {
    case "run": return "r" + a.ms;
    case "step": return "s" + (a.n ?? 1);
    case "crash": return "c" + a.node + MODES[a.mode || "power"];
    case "restart": return "R" + a.node;
    case "partition": return (a.one_way ? "o" : "p") + a.nodes.join(".");
    case "heal": return "h";
    case "slow_disk": return "d" + a.node + "." + a.ms;
    case "stall_clock": return "k" + a.node + "." + a.ms;
    case "network": return "n" + a.drop_pct + "." + a.dup_pct + "." + a.max_delay_ms;
    case "finish": return "f";
    case "run_to_end": return "e";
    default: throw new Error("cannot encode input " + inp.op);
  }
}

function untoken(t) {
  const c = t[0];
  const rest = t.slice(1);
  const nums = () => rest.split(".").map((x) => {
    if (!/^\d+$/.test(x)) throw new Error("bad number in " + t);
    return Number(x);
  });
  switch (c) {
    case "r": return { op: "run", args: { ms: nums()[0] } };
    case "s": return { op: "step", args: { n: nums()[0] } };
    case "c": {
      const mode = MODE_OF[rest.slice(-1)];
      if (!mode) throw new Error("bad crash mode in " + t);
      return { op: "crash", args: { node: Number(rest.slice(0, -1)), mode } };
    }
    case "R": return { op: "restart", args: { node: nums()[0] } };
    case "p": return { op: "partition", args: { nodes: nums(), one_way: false } };
    case "o": return { op: "partition", args: { nodes: nums(), one_way: true } };
    case "h": return { op: "heal" };
    case "d": { const [node, ms] = nums(); return { op: "slow_disk", args: { node, ms } }; }
    case "k": { const [node, ms] = nums(); return { op: "stall_clock", args: { node, ms } }; }
    case "n": { const [d, u, m] = nums(); return { op: "network", args: { drop_pct: d, dup_pct: u, max_delay_ms: m } }; }
    case "f": return { op: "finish" };
    case "e": return { op: "run_to_end" };
    default: throw new Error("unknown input token " + t);
  }
}

export function encodeLog(inputs) {
  const toks = inputs.map(token);
  const out = [];
  for (let i = 0; i < toks.length;) {
    let j = i;
    while (j < toks.length && toks[j] === toks[i]) j++;
    out.push(j - i > 1 ? `${toks[i]}x${j - i}` : toks[i]);
    i = j;
  }
  return out.join("_");
}

export function decodeLog(text) {
  if (!text) return [];
  const inputs = [];
  for (const part of text.split("_")) {
    const m = /^(.+?)x(\d+)$/.exec(part);
    const t = m ? m[1] : part;
    const n = m ? Number(m[2]) : 1;
    if (n > 200000) throw new Error("input log too long");
    const inp = untoken(t);
    for (let k = 0; k < n; k++) inputs.push(JSON.parse(JSON.stringify(inp)));
  }
  return inputs;
}

const b64url = (bytes) => {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};
const unb64url = (s) => {
  const bin = atob(s.replace(/-/g, "+").replace(/_/g, "/"));
  return Uint8Array.from(bin, (c) => c.charCodeAt(0));
};

async function pipe(bytes, stream) {
  const out = new Response(new Blob([bytes]).stream().pipeThrough(stream));
  return new Uint8Array(await out.arrayBuffer());
}

export async function packLog(inputs) {
  const text = encodeLog(inputs);
  if (text.length < 120 || typeof CompressionStream === "undefined") return text;
  try {
    const z = await pipe(new TextEncoder().encode(text), new CompressionStream("deflate-raw"));
    const packed = "z" + b64url(z);
    return packed.length < text.length ? packed : text;
  } catch {
    return text;
  }
}

export async function unpackLog(packed) {
  if (!packed) return [];
  if (packed[0] !== "z") return decodeLog(packed);
  if (typeof DecompressionStream === "undefined") throw new Error("this browser cannot decompress the shared run");
  const bytes = await pipe(unb64url(packed.slice(1)), new DecompressionStream("deflate-raw"));
  return decodeLog(new TextDecoder().decode(bytes));
}

export async function runURL(base, { seed, profile, plant, inputs }) {
  const p = new URLSearchParams({ seed, profile });
  if (plant) p.set("plant", plant);
  if (inputs && inputs.length) p.set("log", await packLog(inputs));
  return base.split("#")[0] + "#" + p.toString();
}

export async function readFragment(hash) {
  const p = new URLSearchParams((hash || "").replace(/^#/, ""));
  if (!p.get("seed") && !p.get("profile")) return null;
  return { seed: p.get("seed") || "1", profile: p.get("profile") || "manual-3", plant: p.get("plant") || "",
    inputs: await unpackLog(p.get("log") || "") };
}

// The input log as a scenario for cmd/simreplay (internal/simapi.Scenario): every
// input that is not a run becomes a timed script entry at the virtual time the runs
// before it add up to; the runs are cut into slices of their greatest common
// divisor, which reproduces the page's runs or a finer cut of them. A run is the
// same whatever the cut (docs/DESIGN.md 9.1), and the e2e test checks the hash.
export function toScenario({ seed, profile, plant, inputs, verdict }, name) {
  const gcd = (a, b) => (b ? gcd(b, a % b) : a);
  let t = 0;
  let g = 0;
  const script = [];
  for (const inp of inputs) {
    if (inp.op === "run") {
      t += inp.args.ms;
      g = gcd(g, inp.args.ms);
    } else if (inp.op === "finish") {
      break;
    } else {
      script.push(inp.args ? { at_ms: t, op: inp.op, args: inp.args } : { at_ms: t, op: inp.op });
    }
  }
  const sc = { name: name || `seed ${seed} ${profile}${plant ? " " + plant : ""}, from the browser`, seed, profile };
  if (plant) sc.plant = plant;
  sc.script = script;
  sc.end_ms = t;
  sc.slices_ms = [g || 1];
  if (verdict && !verdict.passed) {
    const broken = [...(verdict.violations || []), ...(verdict.flags || []).map((f) => f.text)].map((x) => x.split(":")[0]);
    if (broken.length) sc.expect_invariant = broken.sort()[0];
  }
  return sc;
}
