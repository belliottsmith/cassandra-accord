// Headless smoke test of the viewer (no browser needed): node explainer/tools/smoke.js [trace name]
// Loads glossary.js, explainer.js, the trace and viewer.js against a minimal DOM stub, steps through every decision
// (and every round event, and every flow), and fails on any exception or an unlinked category.
"use strict";
const fs = require("fs"), path = require("path"), vm = require("vm");
const dir = path.join(__dirname, "..");
const elements = {};
function el(id) {
  if (!elements[id]) elements[id] = { id, innerHTML: "", value: "", textContent: "", checked: false, max: 0, dataset: {},
    querySelectorAll: () => [], setAttribute() {}, appendChild() {} };
  return elements[id];
}
const listeners = {};
const window = {};
const document = {
  getElementById: el,
  addEventListener: (type, f) => { (listeners[type] = listeners[type] || []).push(f); },
  createElement: () => ({}),
  head: { appendChild() { throw new Error("script loading not stubbed: preload the trace"); } },
};
const ctx = { window, document, location: { hash: "" }, history: { replaceState() {} }, console, FileReader: function () {} };
ctx.window = ctx; Object.assign(ctx, { document });
vm.createContext(ctx);
const run = f => vm.runInContext(fs.readFileSync(path.join(dir, f), "utf8"), ctx, { filename: f });
run("glossary.js"); run("explainer.js"); run("traces/index.js");
const names = process.argv[2] ? [process.argv[2]] : ctx.TRACE_LIST.map(t => t.name);
let failures = 0;
for (const name of names) {
  run("traces/" + name + ".js");
  ctx.location.hash = "#trace=" + name + "&step=0";
  run("viewer.js");
  const T = ctx.TRACES[name];
  const key = (k, shift) => listeners.keydown.forEach(f => f({ key: k, shiftKey: !!shift, target: { tagName: "BODY" }, preventDefault() {} }));
  let unlinked = new Set();
  for (let i = 0; i < T.steps.length; i++) {
    const h = el("decision").innerHTML;
    if (!/Rule:/.test(h)) { console.log("FAIL " + name + " step " + i + ": no rule shown"); failures++; }
    const m = /no glossary entry/.test(h);
    if (m) unlinked.add(T.steps[i].category);
    key("ArrowRight");
  }
  const pos = el("pos").innerHTML;
  if (!pos.includes("<b>" + T.steps.length + "</b>")) { console.log("FAIL " + name + ": did not reach the last decision: " + pos); failures++; }
  for (let i = 0; i < T.steps.length; i++) key("ArrowLeft", true);
  const firstEvent = T.steps.findIndex(s => s.opened && s.opened.length);
  if (!el("pos").innerHTML.includes("<b>" + (firstEvent + 1) + "</b>")) { console.log("FAIL " + name + ": event navigation did not return to the start"); failures++; }
  key("n");
  if (unlinked.size) { console.log("FAIL " + name + ": categories without glossary entries: " + [...unlinked].join(", ")); failures++; }
  const events = T.events.filter(e => e.openedAt >= 0).length;
  console.log("SMOKE " + name + ": " + T.steps.length + " decisions, " + events + " round events opened, timeline " + (el("timelineBody").innerHTML.length > 100 ? "ok" : "EMPTY"));
}
if (failures) { console.log("SMOKE FAILED: " + failures); process.exit(1); }
console.log("SMOKE OK");
