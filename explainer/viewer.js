/* The run viewer: steps through a trace written by Explain (see README.md for the format). */
"use strict";

(function () {
  var T = null, cur = 0, derived = null;
  var $ = function (id) { return document.getElementById(id); };
  var GENE_ENTRY = { cut: "cut", fate: "fate", mode: "mode", reply: "reply-levels", source: "keyed-draws", shards: "per-shard", cu: "composition", fraction: "cut" };

  // ------------------------------------------------------------------ loading

  function list() { return window.TRACE_LIST || []; }

  function init() {
    $("stamp").innerHTML = X.stamp();
    $("cheat").innerHTML = window.GLOSSARY ? X.cheatSheet() : "<span class=dim>glossary.js is missing: run ExplainerSite.</span>";
    var sel = $("traceSelect");
    sel.innerHTML = list().map(function (t) { return '<option value="' + X.esc(t.name) + '">' + X.esc(t.title || t.name) + "</option>"; }).join("");
    sel.onchange = function () { load(sel.value, 0); };
    $("traceFile").onchange = function (ev) {
      var f = ev.target.files[0];
      if (!f) return;
      var r = new FileReader();
      r.onload = function () { show(JSON.parse(r.result), 0); };
      r.readAsText(f);
    };
    $("prev").onclick = function () { go(cur - 1); };
    $("next").onclick = function () { go(cur + 1); };
    $("prevEvent").onclick = function () { go(findStep(cur, -1, isEventStep)); };
    $("nextEvent").onclick = function () { go(findStep(cur, 1, isEventStep)); };
    $("nextFlow").onclick = nextOfFlow;
    $("slider").oninput = function () { go(+this.value); };
    $("showMeasurement").onchange = function () { render(); };
    document.addEventListener("keydown", function (e) {
      if (e.target.tagName === "INPUT" || e.target.tagName === "SELECT" || e.target.tagName === "TEXTAREA") return;
      if (e.key === "ArrowRight") { go(e.shiftKey ? findStep(cur, 1, isEventStep) : cur + 1); e.preventDefault(); }
      else if (e.key === "ArrowLeft") { go(e.shiftKey ? findStep(cur, -1, isEventStep) : cur - 1); e.preventDefault(); }
      else if (e.key === "n") nextOfFlow();
    });
    document.addEventListener("click", function (e) {
      var a = e.target.closest ? e.target.closest("[data-entry],[data-msg],[data-event]") : null;
      if (!a || e.metaKey || e.ctrlKey) return;
      if (a.dataset.entry) { explainEntry(a.dataset.entry); e.preventDefault(); }
      else if (a.dataset.msg) { explainMessage(+a.dataset.msg); e.preventDefault(); }
      else if (a.dataset.event) { var ev = derived.eventByIndex[+a.dataset.event]; if (ev && ev.openedAt >= 0) go(ev.openedAt); e.preventDefault(); }
    });
    var h = parseHash();
    var name = h.trace || (list()[0] && list()[0].name);
    if (name) { sel.value = name; load(name, +(h.step || 0)); }
  }

  function parseHash() {
    var out = {};
    location.hash.replace(/^#/, "").split("&").forEach(function (kv) { var p = kv.split("="); if (p[0]) out[p[0]] = decodeURIComponent(p[1] || ""); });
    return out;
  }

  function load(name, step) {
    if (window.TRACES && window.TRACES[name]) { show(window.TRACES[name], step, name); return; }
    var s = document.createElement("script");
    s.src = "traces/" + name + ".js";
    s.onload = function () { show(window.TRACES[name], step, name); };
    s.onerror = function () { $("runBody").textContent = "Could not load traces/" + name + ".js"; };
    document.head.appendChild(s);
  }

  function show(trace, step, name) {
    T = trace;
    T.name = name || T.title;
    $("stamp").innerHTML = X.stamp(T.commit == null ? null : T.commit);
    derive();
    renderRun();
    renderTimeline();
    $("slider").max = T.steps.length - 1;
    var fs = $("flowSelect");
    fs.innerHTML = '<option value="">(any)</option>' + derived.flows.map(function (f) { return '<option value="' + X.esc(f) + '">' + X.esc(f) + "</option>"; }).join("");
    go(step || 0);
  }

  // ------------------------------------------------------------------ derived data

  function derive() {
    derived = { eventByIndex: {}, flows: [], decidedBy: [], flowOfStep: [] };
    T.events.forEach(function (e) { derived.eventByIndex[e.index] = e; if (derived.flows.indexOf(e.flow) < 0) derived.flows.push(e.flow); });
    T.rounds.forEach(function (r) { if (derived.flows.indexOf(r.flow) < 0) derived.flows.push(r.flow); });
    // per step, the decisions so far of each message (by the event that decided it); recomputed lazily
    derived.decidedAt = {};
    T.steps.forEach(function (s, i) {
      (s.decided || []).forEach(function (d) { (derived.decidedAt[d[0]] = derived.decidedAt[d[0]] || []).push({ step: i, verb: d[1], category: d[2], event: d[3] }); });
      var flows = {};
      if (s.message != null) { var f = flowOfMessage(s.message); if (f) flows[f] = true; }
      (s.opened || []).forEach(function (ei) { var e = derived.eventByIndex[ei]; if (e) flows[e.flow] = true; });
      derived.flowOfStep.push(flows);
    });
  }

  function flowOfMessage(id) {
    var m = T.messages[id];
    if (!m || m.round < 0) return null;
    return T.rounds[m.round].flow;
  }

  function roundKey(m) { return m && m.round >= 0 ? T.rounds[m.round].key : (m && m.client ? "client" : "no round"); }

  function isEventStep(s) { return s.opened && s.opened.length; }

  function findStep(from, dir, pred) {
    for (var i = from + dir; i >= 0 && i < T.steps.length; i += dir) if (pred(T.steps[i], i)) return i;
    return from;
  }

  function nextOfFlow() {
    var f = $("flowSelect").value;
    if (!T) return;
    go(findStep(cur, 1, function (s, i) { return !f || derived.flowOfStep[i][f]; }));
  }

  function go(i) {
    if (!T) return;
    cur = Math.max(0, Math.min(T.steps.length - 1, i));
    $("slider").value = cur;
    history.replaceState(null, "", "#trace=" + encodeURIComponent(T.name) + "&step=" + cur);
    render();
  }

  // ------------------------------------------------------------------ rendering

  function msgText(id, withRound) {
    var m = T.messages[id];
    if (!m) return "?";
    var who = m.client ? "client→n" + m.dst : "n" + m.src + "→n" + m.dst;
    return m.type + " " + who + (withRound === false ? "" : " (" + roundKey(m) + ")");
  }

  function msgLink(id) { return '<a href="#" data-msg="' + id + '">' + X.esc(msgText(id)) + "</a>"; }

  function eventLink(index) {
    var e = derived.eventByIndex[index];
    return '<a href="#" data-event="' + index + '" title="jump to where it opened">E' + index + (e ? " " + X.esc(e.key) : "") + "</a>";
  }

  function categoryHtml(cat) {
    var e = X.entryOf(cat);
    return e ? X.glossaryLink(e.id, cat) + ' <span class=dim>(' + X.esc(e.title) + ")</span>" : "<code>" + X.esc(cat) + "</code> <span class=dim>(no glossary entry)</span>";
  }

  function render() {
    var s = T.steps[cur];
    $("pos").innerHTML = "decision <b>" + (cur + 1) + "</b> / " + T.steps.length + " <span class=dim>(call " + s.call + ")</span>";
    // the decision
    var h = "";
    var verb = s.verb || "none";
    h += '<div><span class="verb verb-' + X.esc(verb) + '">' + X.esc(s.verb || s.category) + "</span> ";
    if (s.message != null) h += msgLink(s.message);
    else if (s.choice) h += "<code>" + X.esc(s.choiceKind) + "</code> " + X.esc(s.choice);
    else if (s.category === "advance" || s.category === "advance to recurring") h += "advance the clock";
    else if (s.category === "end") h += "the run ends (nothing left to decide)";
    h += "</div>";
    h += '<div class="why"><b>Rule:</b> ' + categoryHtml(s.category);
    if (s.reason) h += '<div class=dim>' + X.esc(s.reason) + "</div>";
    if (s.message != null) {
      var d = (derived.decidedAt[s.message] || []).filter(function (x) { return x.step <= cur; }).pop();
      if (d) {
        var ev = derived.eventByIndex[d.event];
        h += "<div><b>Decided at</b> " + eventLink(d.event) + " (decision " + (d.step + 1) + ")" + (ev && ev.genes ? ": " + genesHtml(ev) : "") + "</div>";
      }
      var pendingAge = null;
      if (cur > 0) (T.steps[cur - 1].pending || []).forEach(function (p) { if (p[0] === s.message) pendingAge = p[1]; });
      if (pendingAge != null) h += "<div><b>Was pending</b> since " + ageHtml([s.message, pendingAge]) + "</div>";
    }
    h += "</div>";
    var notes = (s.notes || []).filter(function (n) { return n !== s.category; });
    var showM = $("showMeasurement").checked, hidden = 0;
    var items = notes.map(function (n) {
      var e = X.entryOf(n);
      var meas = e && e.kind === "measurement";
      if (meas && !showM) { hidden++; return ""; }
      return "<li" + (meas ? " class=measurement" : "") + ">" + (e ? X.glossaryLink(e.id, n) : "<code>" + X.esc(n) + "</code>") + "</li>";
    }).join("");
    if (items || hidden) h += "<div><b>How it was reached</b> <span class=dim>(what the director counted while deciding" + (hidden ? "; " + hidden + " measurement notes hidden" : "") + ")</span><ul class=notes>" + items + "</ul></div>";
    var next = T.steps[cur + 1];
    if (next && next.sent && next.sent.length)
      h += "<div><b>Effect:</b> the work it caused sent " + next.sent.map(msgLink).join(", ") + "</div>";
    if (s.message != null) {
      var m = T.messages[s.message];
      if (m && m.end) h += '<div class=dim>this message: sent by decision ' + (m.first + 1) + ", " + X.esc(m.end.replace(/@(\d+)/, function (x, n) { return " at decision " + (+n + 1); })) + "</div>";
    }
    if (cur === T.steps.length - 1) h += outcomeHtml();
    $("decision").innerHTML = h;
    renderCluster(s);
    renderEvents(s);
    renderLists(s);
    markTimeline();
  }

  /** a pending message's age: a request's is the event that deferred it; a held reply's is the number of events queued when it was held */
  function ageHtml(p) {
    var m = T.messages[p[0]];
    return m && m.reply ? '<span title="a reply held by its round\'s reply level; its age is the number of round events queued then">held at age ' + p[1] + "</span>" : "deferred at " + eventLink(p[1]);
  }

  function genesHtml(ev) {
    var g = ev.genes;
    return Object.keys(g).map(function (k) {
      return X.glossaryLink(GENE_ENTRY[k] || "keyed-draws", k) + "=<code>" + X.esc(g[k]) + "</code>";
    }).join(" ");
  }

  function renderCluster(s) {
    var state = {};
    (s.inFlight || []).forEach(function (id) { state[id] = { cls: "inflight" }; });
    (s.pending || []).forEach(function (p) { state[p[0]] = { cls: "pending", age: p[1] }; });
    (s.window || []).forEach(function (id) { state[id] = { cls: "window" }; });
    if (s.message != null) state[s.message] = { cls: "current" + (s.verb === "DROP" || s.verb === "FAIL" ? " drop" : "") };
    var byNode = {};
    Object.keys(state).forEach(function (id) { var m = T.messages[id]; (byNode[m.dst] = byNode[m.dst] || []).push(+id); });
    var coord = {};
    (T.txns || []).forEach(function (t) { if (t.coordinator != null) (coord[t.coordinator] = coord[t.coordinator] || []).push(t.label); });
    var electors = {};
    (T.shards || []).forEach(function (sh) { sh.electorate.forEach(function (n) { electors[n] = true; }); });
    $("cluster").innerHTML = T.nodes.map(function (n) {
      var ids = (byNode[n.id] || []).sort(function (a, b) { return a - b; });
      var roles = (coord[n.id] ? "coord " + coord[n.id].join(",") : "") + (electors[n.id] ? "" : " non-elector");
      return '<div class="node"><div class="head">n' + n.id + ' <span class="roles">' + X.esc(roles) + "</span></div>" +
        ids.map(function (id) {
          var st = state[id], m = T.messages[id];
          var label = m.type.replace(/Reply$/, "↩") + " " + (m.client ? "client" : "n" + m.src) + " " + roundKey(m) + (st.cls === "pending" ? " age " + st.age : "");
          return '<span class="chip ' + st.cls + '" data-msg="' + id + '" title="' + X.esc(msgText(id)) + '">' + X.esc(label) + "</span>";
        }).join("") + "</div>";
    }).join("");
  }

  function renderEvents(s) {
    var h = "";
    (s.opened || []).forEach(function (ei) {
      var e = derived.eventByIndex[ei];
      if (!e) return;
      h += "<div class=entry><b>" + eventLink(ei) + "</b> <span class=dim>" + X.esc(e.kind) + " of " + X.esc(e.flow) + "; queued at decision " + (e.registeredAt + 1) + "</span>";
      if (e.genes) h += "<div>" + genesHtml(e) + "</div>";
      if (e.cut) h += "<div>" + X.glossaryLink("cut", "cut") + " (" + X.esc(e.cutLevel) + "): " + e.cut.map(function (n) { return "n" + n; }).join(", ") + "</div>";
      var decided = (s.decided || []).filter(function (d) { return d[3] === ei; });
      if (decided.length) h += "<div><b>decided:</b><ul class=notes>" + decided.map(function (d) { return "<li>" + X.esc(d[1]) + " " + msgLink(d[0]) + " <span class=dim>" + X.esc(d[2]) + "</span></li>"; }).join("") + "</ul></div>";
      h += "</div>";
    });
    if (s.registered && s.registered.length) h += "<div class=dim>queued here: " + s.registered.map(eventLink).join(", ") + "</div>";
    if (s.queue && s.queue.length) h += "<div class=dim>" + X.glossaryLink("round-event", "queue") + " (to open, in order): " + s.queue.map(eventLink).join(", ") + "</div>";
    $("events").innerHTML = h || "<span class=dim>none at this decision</span>";
  }

  function renderLists(s) {
    var h = "";
    if (s.window && s.window.length) {
      h += "<div><b>" + X.glossaryLink("window", "Window") + "</b> (decided, enacted next, in order)<table class=list>";
      s.window.forEach(function (id) {
        var d = (derived.decidedAt[id] || []).filter(function (x) { return x.step <= cur; }).pop();
        h += "<tr><td>" + msgLink(id) + "</td><td>" + (d ? X.esc(d.verb) + " <span class=dim>" + X.esc(d.category) + "</span>" : "") + "</td></tr>";
      });
      h += "</table></div>";
    }
    if (s.pending && s.pending.length) {
      h += "<div><b>" + X.glossaryLink("pending-set", "Pending set") + "</b> (" + s.pending.length + "; deferred at the event shown)<table class=list>";
      s.pending.forEach(function (p) { h += "<tr><td>" + msgLink(p[0]) + "</td><td>" + ageHtml(p) + "</td></tr>"; });
      h += "</table></div>";
    }
    $("lists").innerHTML = h || "<span class=dim>window and pending set empty</span>";
  }

  function outcomeHtml() {
    var ok = T.outcome === "passed";
    var h = '<div class="why" style="border-color:' + (ok ? "#2e7d32" : "#b71c1c") + '"><b>Run ended: ' + X.esc(T.outcome) + "</b>";
    if (!ok && T.outcome !== "limit") h += " — an " + X.glossaryLink("oracles", "oracle") + " (or the burn test's verifier) reported a violation after this decision";
    if (T.failure) h += '<div class=dim style="white-space:pre-wrap">' + X.esc(T.failure) + "</div>";
    if (T.controlOutcome) h += "<div>the same genome with every fault off: <b>" + X.esc(T.controlOutcome) + "</b>" + (T.controlOutcome === "passed" ? " (so the detection is attributed to the fault)" : "") + "</div>";
    return h + "</div>";
  }

  function renderRun() {
    var h = "<div><b>" + X.esc(T.title) + "</b></div>";
    h += "<div>outcome <b>" + X.esc(T.outcome) + "</b>; model <code>" + X.esc(T.model) + "</code>; " + T.steps.length + " decisions, " + T.events.length + " round events, " + T.messages.length + " messages</div>";
    if (T.outcome !== "passed") h += outcomeHtml();
    h += '<div class=dim>reproducer</div><textarea readonly rows=3 style="width:100%;font:10px Menlo,monospace">' + X.esc(T.reproducer) + "</textarea>";
    h += "<div><b>Shards</b> <span class=dim>(bold: fast-path electorate)</span><table class=list><tr><th>#</th><th>nodes</th><th>quorums slow/fast/rec</th></tr>";
    (T.shards || []).forEach(function (sh) {
      h += "<tr><td>" + sh.index + "</td><td>" + sh.nodes.map(function (n) { return sh.electorate.indexOf(n) >= 0 ? "<b>n" + n + "</b>" : "n" + n; }).join(" ") +
        "</td><td>" + sh.slowQuorum + "/" + sh.fastQuorum + "/" + sh.recoveryQuorum + "</td></tr>";
    });
    h += "</table></div>";
    h += "<div><b>Transactions</b><table class=list><tr><th></th><th>TxnId</th><th>keys</th><th>coord</th><th>shards</th></tr>";
    (T.txns || []).forEach(function (t) {
      h += "<tr><td>" + X.esc(t.label) + "</td><td><code>" + X.esc(t.txnId) + "</code></td><td>" + X.esc((t.keys || []).join(",")) + "</td><td>n" + X.esc(t.coordinator) + "</td><td>" + X.esc(t.shards.join(",")) + "</td></tr>";
    });
    h += "</table></div>";
    h += "<details><summary>" + X.glossaryLink("schedule-text", "schedule text") + " (the genes)</summary><pre class=schedule>" + scheduleHtml(T.scheduleText || "") + "</pre></details>";
    $("runBody").innerHTML = h;
  }

  var HEADS = { delivery: "cut", replies: "reply-levels", perShard: "per-shard", anchors: "anchors", levelsCuts: "cut", levelsEvents: "round-event",
    levelsCrash: "crashes", levelsCrashDead: "crashes", flow: "flow", starts: "direct-starts", startAt: "direct-starts", fetchGate: "fetches", fetchPhase: "fetches",
    bind: "keyed-draws", invalidateScope: "direct-starts", entryDistributions: "direct-starts", levelsWitness: "timestamps", levelsRules: "releases" };

  function scheduleHtml(text) {
    return text.split("\n").map(function (line) {
      var m = /^(\s*)(\S+)(.*)$/.exec(line);
      if (!m) return X.esc(line);
      var id = HEADS[m[2]];
      return X.esc(m[1]) + (id ? X.glossaryLink(id, m[2]) : X.esc(m[2])) + X.esc(m[3]);
    }).join("\n");
  }

  // ------------------------------------------------------------------ timeline

  function renderTimeline() {
    var flows = derived.flows.filter(function (f) { return T.events.some(function (e) { return e.flow === f; }); });
    var W = 1000, rowH = 18, left = 190, n = Math.max(1, T.steps.length - 1);
    var x = function (step) { return left + (W - left - 10) * step / n; };
    var svg = '<svg viewBox="0 0 ' + W + " " + (flows.length * rowH + 20) + '" preserveAspectRatio="none" height="' + (flows.length * rowH + 20) + '">';
    flows.forEach(function (f, r) {
      var y = 14 + r * rowH;
      svg += '<text x="2" y="' + y + '">' + X.esc(f.length > 30 ? f.slice(0, 29) + "…" : f) + "</text>";
      svg += '<line x1="' + left + '" x2="' + W + '" y1="' + (y - 4) + '" y2="' + (y - 4) + '" stroke="#eee"/>';
      T.events.filter(function (e) { return e.flow === f; }).forEach(function (e) {
        var at = e.openedAt >= 0 ? e.openedAt : e.registeredAt;
        var kind = (e.key || "").replace(/^.*\//, "");
        svg += '<g class="ev" data-event="' + e.index + '"><title>E' + e.index + " " + X.esc(e.key) + " opened at decision " + (at + 1) + (e.cutLevel ? ", cut " + X.esc(e.cutLevel) : "") + "</title>" +
          '<rect x="' + (x(at) - 3) + '" y="' + (y - 11) + '" width="6" height="12" fill="' + colour(e.kind) + '"/>' +
          '<text x="' + (x(at) + 4) + '" y="' + y + '" fill="#333">' + X.esc(kind) + "</text></g>";
      });
    });
    svg += '<line id="nowLine" x1="0" x2="0" y1="0" y2="' + (flows.length * rowH + 20) + '" stroke="#d32f2f" stroke-width="2"/></svg>';
    $("timelineBody").innerHTML = svg;
    derived.x = x;
  }

  function colour(kind) {
    if (/PRE_ACCEPT/.test(kind)) return "#1565c0";
    if (/ACCEPT/.test(kind)) return "#6a1b9a";
    if (/COMMIT|STABLE|READ/.test(kind)) return "#2e7d32";
    if (/APPLY/.test(kind)) return "#00838f";
    if (/BEGIN/.test(kind)) return "#d84315";
    return "#757575";
  }

  function markTimeline() {
    var l = $("nowLine");
    if (l && derived.x) { var xx = derived.x(cur); l.setAttribute("x1", xx); l.setAttribute("x2", xx); }
  }

  // ------------------------------------------------------------------ explanations

  function explainEntry(id) {
    var e = X.entry(id);
    $("explain").innerHTML = e ? X.renderEntry(e, false) + '<div><a href="glossary.html#' + X.esc(id) + '" target="_blank">full entry, with parameters ↗</a></div>' : "No glossary entry " + X.esc(id);
  }

  function explainMessage(id) {
    var m = T.messages[id];
    var h = "<div><b>" + X.esc(msgText(id)) + "</b></div>";
    h += "<div>" + (m.reply ? "reply" : m.client ? "client submission" : "request") + (m.txn ? " about <code>" + X.esc(m.txn) + "</code>" : "") + "; round " + X.esc(roundKey(m)) + "</div>";
    h += "<div>sent by decision " + (m.first + 1) + (m.end ? "; " + X.esc(m.end.replace(/@(\d+)/, function (x, n) { return " at decision " + (+n + 1); })) : "; still in flight at the end") + "</div>";
    var ds = derived.decidedAt[id] || [];
    ds.forEach(function (d) { h += "<div>decided " + X.esc(d.verb) + " by " + categoryHtml(d.category) + " at " + eventLink(d.event) + " (decision " + (d.step + 1) + ")</div>"; });
    var deferred = null;
    for (var i = 0; i < T.steps.length && deferred == null; i++) (T.steps[i].pending || []).forEach(function (p) { if (p[0] === id && deferred == null) deferred = { step: i, age: p[1] }; });
    if (deferred) h += "<div>" + X.glossaryLink("pending-set", "pending") + " from decision " + (deferred.step + 1) + " (" + ageHtml([id, deferred.age]) + ")</div>";
    for (var j = 0; j < T.steps.length; j++) if (T.steps[j].message === id) { h += '<div><a href="#" onclick="return false" data-goto="' + j + '">enacted at decision ' + (j + 1) + ": " + X.esc(T.steps[j].verb) + " by " + X.esc(T.steps[j].category) + "</a></div>"; }
    $("explain").innerHTML = h;
    Array.prototype.forEach.call($("explain").querySelectorAll("[data-goto]"), function (a) { a.onclick = function () { go(+a.dataset.goto); return false; }; });
  }

  init();
})();
