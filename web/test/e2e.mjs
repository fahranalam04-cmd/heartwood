// The demo page end to end, in a real browser (Playwright's Chromium), against the
// site as GitHub Pages would serve it: assembled by web/tools/assemble.sh and served
// under /heartwood/, so a root-absolute path would fail. For each guided scenario and
// one script of manual clicks it
//
//   1. plays the run through the page's own controls and reads the final hash and
//      the verdict from the page (the text on screen and the exported run);
//   2. turns the exported input log into a scenario (web/app/share.js toScenario)
//      and plays it natively with cmd/simreplay; the hash, the pass or fail, the
//      invariants broken and the whole verdict must be identical, and the inputs
//      simreplay played must be the page's inputs (runs added up, since a run is the
//      same however it is sliced);
//   3. opens the page's own shared link in a fresh browser context and requires the
//      same final hash.
//
// No console errors are allowed on any page. Web fonts are answered with an empty
// stylesheet, so the test never leaves the machine and the page is checked without
// its fonts.
//
//   node web/test/e2e.mjs --site DIR --playwright DIR --simreplay EXE --work DIR --out FILE
import fs from "node:fs";
import path from "node:path";
import { spawn, spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const args = Object.fromEntries(process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith("--") ? [...acc, [a.slice(2), all[i + 1]]] : acc), []));
for (const k of ["site", "playwright", "simreplay", "work", "out"]) if (!args[k]) { console.error(`e2e: --${k} is required`); process.exit(2); }
const here = path.dirname(fileURLToPath(import.meta.url));
const { SCENARIOS } = await import(new URL("../app/scenarios.js", import.meta.url));
const { toScenario } = await import(new URL("../app/share.js", import.meta.url));
const require = createRequire(path.join(path.resolve(args.playwright), "noop.js"));
const { chromium } = require("playwright");
const pwVersion = require("playwright/package.json").version;

const PORT = Number(process.env.HEARTWOOD_E2E_PORT || 8139);
const BASE = `http://127.0.0.1:${PORT}/heartwood/`;
const log = (...a) => console.log("e2e:", ...a);
const failures = [];
const check = (ok, what) => { if (!ok) { failures.push(what); console.log("e2e: FAIL", what); } return ok; };

// ---------------------------------------------------------------- server
const server = spawn(process.execPath, [path.join(here, "serve.mjs"), args.site, String(PORT), "/heartwood/"], { stdio: ["ignore", "pipe", "inherit"] });
await new Promise((resolve, reject) => {
  server.stdout.on("data", (d) => { if (String(d).includes("serving")) resolve(); });
  server.on("exit", (c) => reject(new Error("server exited " + c)));
  setTimeout(() => reject(new Error("server did not start")), 10000);
});
const stopServer = () => { try { server.kill(); } catch { /* gone */ } };
process.on("exit", stopServer);

const browser = await chromium.launch();
const browserVersion = browser.version();
const consoleErrors = [];

async function newPage(label) {
  const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 }, acceptDownloads: true });
  await ctx.route(/^https:\/\/fonts\.(googleapis|gstatic)\.com\//, (r) => r.fulfill({ status: 200, contentType: "text/css", body: "" }));
  await ctx.route((url) => !url.href.startsWith(`http://127.0.0.1:${PORT}/`) && !/fonts\.(googleapis|gstatic)\.com/.test(url.href), (r) => r.abort());
  const page = await ctx.newPage();
  page.on("console", (m) => { if (m.type() === "error") consoleErrors.push(`${label}: ${m.text()}`); });
  page.on("pageerror", (e) => consoleErrors.push(`${label}: ${e.message}`));
  page.on("response", (r) => { if (r.status() >= 400) consoleErrors.push(`${label}: HTTP ${r.status()} ${r.url()}`); });
  return { ctx, page };
}

async function load(page, url = BASE) {
  await page.goto(url);
  await page.waitForSelector("#loader.gone", { timeout: 120000 });
}

async function readOutcome(page) {
  await page.waitForSelector("#verdict:not([hidden])", { timeout: 180000 });
  const title = (await page.locator("#verdict h2").innerText()).trim();
  const hash = (await page.locator("#verdict .vfoot code").innerText()).trim();
  const dockHash = (await page.locator("#hash").innerText()).trim();
  await page.locator("#verdict [data-close]").click();
  const [dl] = await Promise.all([page.waitForEvent("download"), page.locator("#dl").click()]);
  const file = path.join(args.work, `export-${Date.now()}.json`);
  await dl.saveAs(file);
  const exported = JSON.parse(fs.readFileSync(file, "utf8"));
  return { title, hash, dockHash, exported, file };
}

const vtime = async (page) => Number((await page.locator("#vtime").innerText()).replace(/[^\d]/g, ""));
async function playUntil(page, ms) {
  if ((await page.locator("#play").getAttribute("aria-label")).startsWith("Play")) await page.locator("#play").click();
  const t0 = Date.now();
  while ((await vtime(page)) < ms) {
    if (Date.now() - t0 > 60000) throw new Error(`virtual time did not reach ${ms} ms`);
    await page.waitForTimeout(100);
  }
  await page.locator("#play").click();
  await page.waitForTimeout(300);
}
async function nodeMenu(page, node, button) {
  await page.locator(`#hits button[data-node="${node}"]`).click();
  await page.locator(`#menu ${button}`).click();
  await page.waitForTimeout(400);
}

// ---------------------------------------------------------------- native replay
const coalesce = (inputs) => {
  const out = [];
  for (const i of inputs) {
    if (i.op === "run" && out.length && out[out.length - 1].op === "run") out[out.length - 1] = { op: "run", args: { ms: out[out.length - 1].args.ms + i.args.ms } };
    else out.push({ op: i.op, ...(i.args ? { args: i.args } : {}) });
  }
  return JSON.stringify(out.map((i) => ({ op: i.op, args: i.args ? Object.fromEntries(Object.entries(i.args).sort()) : undefined })));
};
const norm = (v) => JSON.stringify(typeof v === "string" ? JSON.parse(v) : v);
const brokenOf = (v) => [...new Set([...(v.violations || []), ...(v.flags || []).map((f) => f.text)].map((x) => x.split(":")[0]))].sort();

function native(name, exported) {
  const sc = toScenario(exported, name);
  const file = path.join(args.work, `scenario-${name.replace(/\W+/g, "-")}.json`);
  fs.writeFileSync(file, JSON.stringify([sc], null, 2));
  const r = spawnSync(args.simreplay, [file], { encoding: "utf8", maxBuffer: 1 << 28 });
  if (!r.stdout) throw new Error(`simreplay produced nothing: ${r.stderr}`);
  const played = JSON.parse(r.stdout)[0];
  return { sc, played, stderr: r.stderr.trim(), status: r.status };
}

const runs = [];
async function judgeRun(name, page, expect) {
  const out = await readOutcome(page);
  const ex = out.exported;
  const nat = native(name, ex);
  const p = nat.played;
  const pageBroken = brokenOf(ex.verdict);
  const row = {
    name, seed: ex.seed, profile: ex.profile, plant: ex.plant, inputs: ex.inputs.length, events: ex.events,
    page_hash_on_screen: out.hash, page_hash_exported: ex.hash, native_hash: p.hash,
    page_passed: ex.verdict.passed, native_passed: p.passed,
    page_invariants_broken: pageBroken, native_invariants_broken: p.invariants_broken,
    verdict_identical: norm(ex.verdict) === norm(p.verdict),
    native_inputs: p.inputs.length, native_slice_ms: p.slice_ms,
    inputs_identical_after_adding_up_runs: coalesce(ex.inputs) === coalesce(p.inputs),
    simreplay_exit: nat.status,
  };
  row.hash_same = out.hash === ex.hash && ex.hash === p.hash && out.dockHash === ex.hash;
  check(row.hash_same, `${name}: page ${out.hash} / exported ${ex.hash} / dock ${out.dockHash} / native ${p.hash}`);
  check(row.page_passed === row.native_passed, `${name}: passed page ${row.page_passed} native ${row.native_passed}`);
  check(JSON.stringify(pageBroken) === JSON.stringify(p.invariants_broken), `${name}: broken page ${pageBroken} native ${p.invariants_broken}`);
  check(row.verdict_identical, `${name}: verdict JSON differs between page and native`);
  check(row.inputs_identical_after_adding_up_runs, `${name}: inputs differ between page and native`);
  check(nat.status === 0, `${name}: simreplay exit ${nat.status}: ${nat.stderr}`);
  check(/^(Passed|Caught)/.test(out.title) && (ex.verdict.passed ? out.title === "Passed" : out.title.startsWith("Caught")), `${name}: verdict on screen "${out.title}"`);
  if (expect) {
    row.expected = expect;
    check(ex.verdict.passed === expect.passed, `${name}: expected passed=${expect.passed}`);
    if (expect.invariant) check(pageBroken.includes(expect.invariant), `${name}: expected invariant ${expect.invariant} broken, got ${pageBroken}`);
  }
  log(`${row.hash_same && row.verdict_identical ? "same" : "DIFFERENT"}  ${name}: ${row.inputs} inputs, ${ex.events} events, page ${ex.hash}, native ${p.hash}, ` +
    `${ex.verdict.passed ? "passed" : "caught invariants " + pageBroken.join(",")}`);
  runs.push(row);
  return { ...out, row };
}

// ---------------------------------------------------------------- the runs
try {
  for (const [i, s] of SCENARIOS.entries()) {
    const { ctx, page } = await newPage(s.id);
    await load(page);
    await page.locator(".scn").nth(i).click();
    await page.locator("#speeds button").last().click(); // real time
    await judgeRun(`scenario: ${s.title}`, page, s.expect);
    await ctx.close();
  }

  // A person's clicks: five brokers, every kind of fault through the page's controls.
  const { ctx, page } = await newPage("manual");
  await load(page);
  await page.locator("#seed").fill("11");
  await page.locator("#profile").selectOption("manual-5");
  await page.locator("#plant").selectOption("");
  await page.locator("#newrun").click();
  await page.waitForTimeout(500);
  await page.locator("#speeds button").last().click();
  await playUntil(page, 400);
  await nodeMenu(page, 2, '[data-crash="torn"]');
  await playUntil(page, 700);
  await nodeMenu(page, 4, '[data-stall="800"]');
  // pull node 1 away from the others: the drag cuts it off. A retried Playwright click
  // (the menu is still animating in) can leave the page scrolled, so scroll back first:
  // the drag is made with the mouse at coordinates, which must be on screen.
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.waitForTimeout(100);
  const box = await page.locator('#hits button[data-node="1"]').boundingBox();
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.down();
  for (let k = 1; k <= 12; k++) await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2 - k * 14);
  await page.mouse.up();
  await page.waitForTimeout(400);
  await page.$eval("#drop", (el) => { el.value = "5"; el.dispatchEvent(new Event("input", { bubbles: true })); el.dispatchEvent(new Event("change", { bubbles: true })); });
  await page.waitForTimeout(400);
  for (let k = 0; k < 3; k++) { await page.locator("#step").click(); await page.waitForTimeout(150); }
  await playUntil(page, 1200);
  await page.locator("#heal").click();
  await page.waitForTimeout(300);
  await nodeMenu(page, 2, "[data-restart]");
  await nodeMenu(page, 3, '[data-slow="300"]');
  await playUntil(page, 1800);
  await page.locator("#judge").click();
  const manual = await judgeRun("manual: five brokers, a torn write, a stalled clock, a drag, loss, steps, a restart", page);
  const ops = manual.exported.inputs.filter((x) => x.op !== "run").map((x) => x.op);
  for (const op of ["crash", "stall_clock", "partition", "network", "step", "heal", "restart", "slow_disk", "finish"]) check(ops.includes(op), `manual: no ${op} in the input log (${ops.join(",")})`);
  await page.waitForTimeout(400);
  const shared = page.url();
  await ctx.close();
  check(/#.*seed=11.*profile=manual-5.*log=/.test(shared), `the page URL does not carry the run: ${shared}`);

  // The shared link, in a fresh context: the same run, replayed from the URL alone.
  {
    const { ctx: c2, page: p2 } = await newPage("shared-link");
    await load(p2, shared);
    await p2.waitForSelector("#verdict:not([hidden])", { timeout: 120000 });
    const h = (await p2.locator("#verdict .vfoot code").innerText()).trim();
    check(h === manual.hash, `shared link: hash ${h}, the original run ${manual.hash}`);
    log(`${h === manual.hash ? "same" : "DIFFERENT"}  shared link replayed in a fresh page: ${h} (original ${manual.hash}); URL ${shared.length} characters`);
    runs.push({ name: "shared link of the manual run, fresh browser context", url_length: shared.length, hash: h, original_hash: manual.hash, hash_same: h === manual.hash });
    await c2.close();
  }
  // The plain test page still loads under the prefix.
  {
    const { ctx: c3, page: p3 } = await newPage("lab");
    await p3.goto(BASE + "lab.html?seed=3&profile=manual-3");
    await p3.waitForFunction(() => /hash [0-9a-f]{16}/.test(document.getElementById("where").textContent), null, { timeout: 120000 });
    await c3.close();
  }
} catch (e) {
  failures.push("exception: " + (e.stack || e.message));
  console.error(e);
} finally {
  await browser.close();
  stopServer();
}

check(consoleErrors.length === 0, `console errors: ${consoleErrors.join(" | ")}`);
const result = {
  browser: `Chromium ${browserVersion} (Playwright's headless shell)`,
  playwright: pwVersion,
  served_under: "/heartwood/",
  viewport: "1440x900",
  web_fonts: "answered with an empty stylesheet (no request leaves the machine)",
  runs,
  runs_same: runs.filter((r) => r.hash_same).length,
  runs_total: runs.length,
  console_errors: consoleErrors,
  failures,
  passed: failures.length === 0,
};
fs.writeFileSync(args.out, JSON.stringify(result, null, 2) + "\n");
log(failures.length ? `${failures.length} failure(s)` : `all ${runs.length} checks of hash and verdict identical in the page and natively; no console errors`);
process.exit(failures.length ? 1 : 0);
