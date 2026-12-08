// The numbers the demo page shows about the project, read from reports/*.json.
// No number on the page is typed by hand: each fact below names the report and
// key it comes from, and the page shows that source next to it.
//
//   node web/tools/facts.mjs              write web/facts.json
//   node web/tools/facts.mjs --check      fail if web/facts.json differs from the reports
//   node web/tools/facts.mjs --out file   write somewhere else (the site assembly)
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const reports = {};
for (const f of fs.readdirSync(path.join(root, "reports"))) {
  if (f.endsWith(".json")) reports[f.slice(0, -5)] = JSON.parse(fs.readFileSync(path.join(root, "reports", f), "utf8"));
}

function get(ref) {
  const [file, keys] = ref.split(":");
  let node = reports[file];
  if (node === undefined) throw new Error(`no report ${file}.json`);
  for (const k of keys.split(".")) {
    node = node[k];
    if (node === undefined) throw new Error(`reports/${file}.json has no key ${keys}`);
  }
  return node;
}

const fact = (ref) => ({ value: get(ref), source: `reports/${ref.split(":")[0]}.json: ${ref.split(":")[1]}` });

const facts = {
  sim_seeds: fact("sim:campaign.total.seeds"),
  sim_profiles: { value: get("sim:campaign.profiles").length, source: "reports/sim.json: campaign.profiles (count)" },
  sim_operations: fact("sim:campaign.total.client_operations_completed"),
  sim_faults: fact("sim:campaign.total.faults_injected"),
  sim_violations: fact("sim:campaign.total.seeds_with_invariant_violations"),
  sim_not_converged: fact("sim:campaign.total.seeds_not_converged_after_healing"),
  determinism_pairs: fact("sim:determinism.profile_seed_pairs"),
  determinism_differing: fact("sim:determinism.pairs_with_differing_runs"),
  wasm_runs_same: fact("wasm:native_vs_wasm.runs_same"),
  wasm_runs: { value: get("wasm:native_vs_wasm.runs").length, source: "reports/wasm.json: native_vs_wasm.runs (count)" },
  wasm_bytes: fact("wasm:wasm_bytes"),
  wasm_gzip_bytes: fact("wasm:wasm_gzip_bytes"),
  matrix_passed: {
    value: get("matrix:summary.passed") + get("matrix:summary.passed_kafka_leg_proven_in_linux_ci"),
    source: "reports/matrix.json: summary.passed + summary.passed_kafka_leg_proven_in_linux_ci",
  },
  matrix_total: fact("matrix:summary.total"),
  matrix_failed: fact("matrix:summary.failed"),
  matrix_not_applicable: fact("matrix:summary.not_applicable"),
  matrix_clients: {
    value: new Set(Object.keys(get("matrix:cells")).map((c) => c.split("/")[0])).size,
    source: "reports/matrix.json: cells (distinct clients)",
  },
};

// Planted bugs: how often the campaign's checker caught each one.
const plants = {};
for (const b of get("sim:planted_bugs.bugs")) {
  plants[b.planted_bug] = {
    seeds: b.seeds,
    caught: b.seeds_where_an_invariant_fired,
    source: `reports/sim.json: planted_bugs.bugs[planted_bug=${b.planted_bug}]`,
  };
}

const out = JSON.stringify({ generated_by: "web/tools/facts.mjs from reports/*.json", facts, plants }, null, 2) + "\n";
const args = process.argv.slice(2);
const target = args[0] === "--out" ? args[1] : path.join(root, "web", "facts.json");
if (args[0] === "--check") {
  const have = fs.existsSync(target) ? fs.readFileSync(target, "utf8").replace(/\r\n/g, "\n") : "";
  if (have !== out) {
    console.error("facts: web/facts.json differs from reports/*.json; run node web/tools/facts.mjs");
    process.exit(1);
  }
  console.log(`facts: web/facts.json matches reports/*.json (${Object.keys(facts).length} facts, ${Object.keys(plants).length} planted bugs)`);
} else {
  fs.writeFileSync(target, out);
  console.log(`facts: wrote ${path.relative(root, target)}`);
}
