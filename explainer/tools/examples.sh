#!/bin/sh
# Regenerate the example traces and the site.
#   explainer/tools/examples.sh [classpath file] <copy dir>     a generated copy only (the default): traces, glossary.js
#                                                              and the index are written into <copy dir>; the tracked
#                                                              explainer/ is left untouched
#   explainer/tools/examples.sh [classpath file] --tracked [<copy dir>]
#                                                              also rewrite the tracked explainer/traces, glossary.js and
#                                                              index (a developer, for a commit); the copy gets the same traces
# Run from anywhere: relative paths resolve against the caller's directory; the repository is the one holding this
# script. Classpath default /tmp/cp-main.txt. The coordinator's host copy, from the main tree's root:
#   explainer/tools/examples.sh /tmp/cp-main.txt directedburn/explainer
set -e
abs() { case "$1" in /*) printf '%s\n' "$1" ;; *) printf '%s\n' "$PWD/$1" ;; esac; }
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
CPF=/tmp/cp-main.txt; COPY=; TRACKED=
for a in "$@"; do
  case "$a" in
    --tracked) TRACKED=1 ;;
    *.txt) CPF=$(abs "$a") ;;
    *) COPY=$(abs "$a") ;;
  esac
done
if [ -z "$COPY" ] && [ -z "$TRACKED" ]; then
  echo "usage: $0 [classpath file] <copy dir> | [classpath file] --tracked [<copy dir>]" >&2; exit 2
fi
CP="$(cat "$CPF")"
L=-Dlogback.configurationFile=directed-bench-logback.xml
if [ -n "$TRACKED" ]; then T="$ROOT/explainer/traces"; else T="$COPY/traces"; fi
mkdir -p "$T"
cd "$ROOT/accord-core"
run() { nice -n 10 java -cp "$CP" $L accord.test.impl.directed.Explain "$@" 2>&1 | grep EXPLAIN | cut -c1-160; }
run -config control -keys 1 -ops 2 -find txns=2,recovery,passed -seed 1 -title "control, keys 1: two transactions, recoveries" -out "$T/control-k1"
run -config control -keys 2 -ops 2 -find txns=2,recovery,passed -seed 1 -title "control, keys 2: two transactions, recoveries" -out "$T/control-k2"
run -config stable-fast-ignore-promised -ops 2 -find detected -seed 1 -tries 100000 -title "TUNED stable-fast-ignore-promised: an oracle fires" -out "$T/tuned-stable-fast-ignore-promised"
if [ -n "$TRACKED" ] && [ -n "$COPY" ]; then mkdir -p "$COPY/traces"; cp "$T"/*.json "$T"/*.js "$COPY/traces/"; fi
java -cp "$CP" accord.test.impl.directed.ExplainerSite -root "$ROOT" ${TRACKED:+-tracked} ${COPY:+-out "$COPY"} | tail -2
if command -v node >/dev/null; then
  if [ -n "$COPY" ]; then node "$COPY/tools/smoke.js" | tail -1; else node "$ROOT/explainer/tools/smoke.js" | tail -1; fi
fi
