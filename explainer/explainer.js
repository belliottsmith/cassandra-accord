/* The explainer's shared code: glossary lookup and a minimal Markdown renderer (no external resources). */
"use strict";

var X = window.X = {};

X.esc = function (s) {
  return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
};

/** inline Markdown: `code`, **bold**, [text](url) */
X.inline = function (s) {
  var out = X.esc(s);
  out = out.replace(/`([^`]+)`/g, "<code>$1</code>");
  out = out.replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>");
  out = out.replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2">$1</a>');
  return out;
};

/** paragraphs separated by blank lines */
X.markdown = function (s) {
  return String(s || "").split(/\n\s*\n/).map(function (p) { return "<p>" + X.inline(p.replace(/\n/g, " ")) + "</p>"; }).join("");
};

X.entries = function () { return (window.GLOSSARY && window.GLOSSARY.entries) || []; };

X.entry = function (id) {
  var es = X.entries();
  for (var i = 0; i < es.length; i++) if (es[i].id === id) return es[i];
  return null;
};

/** the entry whose match prefix is the longest prefix of the category or note, or null */
X.entryOf = function (category) {
  if (!category) return null;
  var best = null, len = -1, es = X.entries();
  for (var i = 0; i < es.length; i++)
    for (var j = 0; j < es[i].match.length; j++) {
      var m = es[i].match[j];
      if (category.lastIndexOf(m, 0) === 0 && m.length > len) { len = m.length; best = es[i]; }
    }
  return best;
};

X.glossaryLink = function (id, text) {
  return '<a class="gl" href="glossary.html#' + X.esc(id) + '" data-entry="' + X.esc(id) + '">' + X.esc(text || id) + "</a>";
};

X.codeLink = function (c) {
  var g = window.GLOSSARY || {};
  if (!c.file) return "<code>" + X.esc(c.ref) + "</code> (not found)";
  return '<a href="' + X.esc((g.codeBase || "") + c.file) + '"><code>' + X.esc(c.ref) + "</code></a> <span class=dim>" + X.esc(c.file) + ":" + c.line + "</span>";
};

/** one entry as HTML (short: title, text and links; full: also the parameters table) */
X.renderEntry = function (e, full) {
  var g = window.GLOSSARY || { params: {} };
  var h = '<div class="entry kind-' + X.esc(e.kind) + '" id="' + X.esc(e.id) + '">';
  h += '<h3><a href="glossary.html#' + X.esc(e.id) + '">' + X.esc(e.title) + "</a> <span class=kind>" + X.esc(e.kind) + "</span></h3>";
  h += X.markdown(e.body);
  if (e.id === "cheat-sheet") h += X.cheatSheet();
  if (e.match.length) h += "<div class=meta>Categories and notes: " + e.match.map(function (m) { return "<code>" + X.esc(m) + "…</code>"; }).join(", ") + "</div>";
  if (e.params.length) {
    if (full) {
      h += "<table class=params><tr><th>parameter</th><th>default</th><th>meaning (code javadoc)</th><th>parameters.md</th></tr>";
      e.params.forEach(function (p) {
        var info = g.params[p] || {};
        var row = info.row;
        var md = row ? "<details><summary>" + X.inline(row.Controls || "") + "</summary>" +
          ["Rationale", "Decided", "Evidence", "Range"].filter(function (k) { return row[k]; }).map(function (k) { return "<div><b>" + k + ":</b> " + X.inline(row[k]) + "</div>"; }).join("") +
          "<div class=dim>" + X.esc(row.section) + "</div></details>" : "<span class=dim>no row</span>";
        h += "<tr><td><code>" + X.esc(p) + "</code></td><td><code>" + X.esc(info["default"]) + "</code>" +
          (info.initial !== info["default"] ? '<div class=dim title="the Options field\'s initialiser; ScenarioOptions sets the effective default">field: ' + X.esc(info.initial) + "</div>" : "") +
          "</td><td>" + X.esc(info.javadoc || "") + "</td><td>" + md + "</td></tr>";
      });
      h += "</table>";
    } else {
      h += "<div class=meta>Parameters: " + e.params.map(function (p) {
        var info = g.params[p] || {};
        return '<code title="' + X.esc(info.javadoc || "") + '">' + X.esc(p) + "=" + X.esc(info["default"]) + "</code>";
      }).join(" ") + "</div>";
    }
  }
  if (e.code.length) h += "<div class=meta>Code: " + e.code.map(X.codeLink).join("; ") + "</div>";
  if (e.design) h += "<div class=meta>Design: " + X.inline(e.design) + "</div>";
  if (e.see.length) h += "<div class=meta>See: " + e.see.map(function (s) { var t = X.entry(s); return X.glossaryLink(s, t ? t.title : s); }).join(", ") + "</div>";
  return h + "</div>";
};

X.cheatSheet = function () {
  var g = window.GLOSSARY || { cheatSheet: [] };
  return "<ol class=cheat>" + g.cheatSheet.map(function (s) {
    return "<li" + (s[0] ? "" : " class=sub") + "><b>" + X.esc(s[0] || "·") + "</b> " + X.linkTerms(s[1]) + "</li>";
  }).join("") + "</ol>";
};

/** link the glossary's titles' key words in a text (for the cheat sheet) */
X.linkTerms = function (text) {
  var html = X.esc(text);
  var terms = [["round event", "round-event"], ["window", "window"], ["pending", "pending-set"], ["anchor", "anchors"], ["suspect", "suspect"],
    ["catch-up", "catch-up"], ["reply level", "reply-levels"], ["node faults", "node-faults"], ["crashes", "crashes"], ["liveness", "releases"],
    ["waiter", "releases"], ["fetch", "fetches"], ["throttled", "tail"]];
  var done = {};
  var re = new RegExp("\\b(" + terms.map(function (t) { return t[0]; }).join("|") + ")", "gi");
  html = html.replace(re, function (w) {
    var t = terms.filter(function (t) { return t[0].toLowerCase() === w.toLowerCase(); })[0];
    if (!t || done[t[1]]) return w;
    done[t[1]] = true;
    return '<a class="gl" href="glossary.html#' + t[1] + '" data-entry="' + t[1] + '">' + w + "</a>";
  });
  return html;
};

/** the one-line stamp: the commit the site was generated from, and how to regenerate it */
X.stamp = function (traceCommit) {
  var g = window.GLOSSARY || {};
  var h = "generated from <b>" + X.esc(g.commit || "?") + "</b>";
  if (traceCommit != null && traceCommit !== g.commit) h += ' · <span style="color:#ffcc80">this trace from ' + X.esc(traceCommit) + "</span>";
  return h + " · regenerate (from the repository root): <code>" + X.esc(g.regenerate || "explainer/tools/examples.sh") + "</code>";
};
