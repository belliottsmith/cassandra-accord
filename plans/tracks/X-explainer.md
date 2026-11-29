# Track X: explainers of the simulation (run viewer and glossary)

Brief: `directedburn/agents/briefs/X.md`. Branch `track-X` from `directed-burntest` `f7e2c54f`.

## Status
- 2026-11-27 (upkeep 2): merged `directed-burntest` (`ff36b50e`). (1) ExplainerSyncTest's flake: the default per-run
  CPU budget (2s). The test JVM logs at INFO/DEBUG (7.8 MB of output per run of the class), so under load a run can
  hit the budget, and differently with and without tracing (`tracingChangesNothing`) or between runs. Shown with
  `Explain -verify 15 -max-run-seconds 0.03`: 13/15 identical ("limit vs passed"). Fix: the test's runs use
  `-max-run-seconds 600` (they end only by deterministic step limits), assert no run hits a limit, and check that
  5 seeds per keys give the same categories twice; nothing weakened. `Explain` defaults to the same 600s so traces
  and `-find` are load-independent. (2) `examples.sh <copy dir>` writes only the copy (traces, glossary.js, index;
  hand-written pages copied); `--tracked` also rewrites the tracked `explainer/` (for a commit). ExplainerSite
  requires `-out` and/or `-tracked`. Stamp unchanged (commit + command on both pages; trace commit flagged).
- 2026-11-27 session 1 (resumed): merged by the coordinator (`454482fb`). Follow-ups done: `examples.sh` resolves
  paths against the caller's directory and is the one regeneration command (from the root:
  `explainer/tools/examples.sh /tmp/cp-main.txt directedburn/explainer`); the exact listener in `RoundEngine.open`;
  the stamp (commit + regeneration command) on both pages; the positions gap in the README. Held: raw draw values
  (awaiting the user). Session ended.
- 2026-11-27 session 1: deliverables 1-4 done (checkpoint), 5 partly (two control examples). Open the site at
  `directedburn/explainer/index.html` (generated copy; code links point at the main tree) or `explainer/index.html`
  in the worktree. Examples: `control-k1`, `control-k2`, `tuned-stable-fast-ignore-promised` (levels model, seed 3 at
  `-ops 2`: the ChosenValues oracle fires at decision 75; the same genome passes with faults off). Regenerate all with
  `explainer/tools/examples.sh`. Next: the coordinator's review with the user; then upkeep as Track A changes the engine.

## Design
- **One hook for reasons:** `ScheduleDirector.counts` (every `counts.merge(...)`, 145 sites, and `count(decision)`)
  becomes a `TracedCounts` (a `TreeMap` subclass, same order, so stats are unchanged) whose `merge` also tells an
  optional listener. Every counted category between two decisions becomes a *note* of the next decision. New
  mechanisms that count are traced with no further hook.
- **Messages:** a `DirectedNetwork.Listener` (send/deliver/drop/fail) keeps the tracer's in-flight set; the
  `DirectedSimulation.DecisionListener` records each decision (call, verb, category, reason, message).
- **Round events, pending set, window:** read (never written) from `RoundEngine`'s package-private fields (`events`,
  `queue`, `pendingSet`, `window`) after each decision. A round's genes are recomputed by `genesOf(key, kind)`, a
  pure keyed function; the tracer reads round keys from `RoundEngine.keys` only when present (never calls `keyOf`,
  which caches).
- **Attach:** `DirectedBurn.Result.onAttach` (nullable), called once after the director is installed.

## Lines touched in shared classes (for Track A / the coordinator)
- `schedule/ScheduleDirector.java`, the `counts` field: `new TreeMap<>()` -> `new TracedCounts()` (a TreeMap subclass;
  one line, no logic).
- `DirectedBurn.java`, `Result`: two fields (`onAttach`, static `defaultOnAttach`) and one call line after
  `simulation.setPerturber(flips)`: `if (result.onAttach != null) result.onAttach.accept(simulation, result);`.
- `schedule/RoundEngine.java`, end of `open(...)` (after the `windowFrom` loop), one line:
  `Tracer.opened(counts, event, window); // (the explainer's hook: no-op unless a Tracer is attached)` (2026-11-27,
  agreed by the coordinator). It replaced the category heuristic (`Tracer.isWindowCategory`, removed).
- Nothing else in A's classes: the tracer reads `RoundEngine`'s package-private fields (`events`, `queue`,
  `pendingSet`, `window`, `keys`, `cutOfRound`, `cutLevelOf`, `genesOf`). If A renames them, `Tracer` fails to
  compile (a cheap, loud sync check).

## Decisions
- **Site location:** tracked sources in a top-level `explainer/` (glossary source, viewer, generated `glossary.js`,
  example traces); the generated copy in `directedburn/explainer/` (`ExplainerSite -out ... -code-base
  ../../accord-core/src/test/java/accord/test/impl/directed/`).
- **Traces as `.js` too:** browsers refuse `fetch` of local files under `file://`, so each trace is also written as
  a script (`window.TRACES[name] = {...}`); the viewer loads it with a `<script>` tag. A `.json` can be opened with
  the file picker.
- **Glossary as Markdown with metadata lines** (`kind`, `match`, `params`, `code`, `design`, `see`), parsed by
  `ExplainerSite`; parameters' defaults (reflection on `ScenarioOptions`' effective `Schedule.Options`), javadoc (from
  `Schedule.java`), `parameters.md` rows and the cheat sheet (`RoundEngine.redecide`'s numbered comments) are read at
  generation time, never copied by hand.
- **Measurement notes** (`levels gap`, `levels overlap`, `levels PA `, ...) are an entry of kind `measurement`, hidden
  in the viewer by default.
- **Window actions are attributed exactly** by the one-line hook in `RoundEngine.open` (before it, a heuristic by
  category).
- **Stamp:** `glossary.js` carries the commit (with "+ uncommitted changes" if the directed sources, glossary or
  parameters.md differ from HEAD) and the regeneration command; traces carry their commit, and the viewer flags a
  trace from another commit.
- **Ages:** a deferred request's age is its event's index; a held reply's is `eventCount` when held (the number of
  events queued), so the viewer shows the latter as "held at age N", not as an event.
- Positions-only parameters are listed in one `positions` (legacy) entry.

## Results
- `638fd7bc` trace (`schedule.Tracer`, `TracedCounts`, `Explain`): `Explain -verify 150` 150/150 identical at keys 1
  and 2; Fingerprints identical with tracing off and on (`Explain -fingerprint`): schedule `ef489b594700237f` actions
  `3b2b97398b43149b`, Scenario `0eb4d766afcbc06c`.
- `dd6ba00a` glossary (35 entries), `ExplainerSite`, `ExplainerSyncTest` (6 tests).
- Viewer, README, examples `control-k1` (seed 1: 95 decisions, 17 events, 2 transactions, recoveries of both) and
  `control-k2` (75 decisions). `node explainer/tools/smoke.js` steps through both. The three tests and
  ExplainerSyncTest pass; `BurnTest -s 1` 956/0/41/2/1.

## Requests
00. (2026-11-27, upkeep 2) Merge the commits after `ff36b50e` (test-only: Explain, ExplainerSite, ExplainerSyncTest,
   examples.sh, README). The host copy is now regenerated without touching the tree:
   `explainer/tools/examples.sh /tmp/cp-main.txt directedburn/explainer`. Not run this time (one core): Fingerprint and
   the three tests, since no director or simulation code changed; ExplainerSyncTest passes.
0. (2026-11-27, merged) Merge the follow-ups (commits after `39c4b66f`): one line in `RoundEngine.open`; Fingerprints
   identical with tracing off and on (schedule `ef489b594700237f` actions `3b2b97398b43149b`, Scenario
   `0eb4d766afcbc06c`); the three tests and ExplainerSyncTest pass. Then regenerate the copy from the main tree's root:
   `explainer/tools/examples.sh /tmp/cp-main.txt directedburn/explainer`.
1. (done, `454482fb`) **Merge** `track-X` (test-only code plus `explainer/`). Shared lines: see "Lines touched" (one in `ScheduleDirector`,
   three in `DirectedBurn`); Fingerprints identical with tracing off and on. After merging, regenerate the copy from
   the main tree: `explainer/tools/examples.sh /tmp/cp-main.txt directedburn/explainer
   ../../accord-core/src/test/java/accord/test/impl/directed/` (about 30 CPU-seconds).
2. Tell Track A: `ExplainerSyncTest` now fails when a new `counts.merge("levels ...")` category, an `Options` field
   or a renamed method cited in `explainer/glossary.md` has no entry; the fix is one glossary entry (README "Keeping it
   in sync"). `Tracer` reads `RoundEngine`'s `events`, `queue`, `pendingSet`, `window`, `keys`, `cutOfRound`,
   `cutLevelOf`, `genesOf` and `Event`/`Action`: renaming them breaks compilation of `Tracer` (adjust it there).

## Open questions
- Per-decision "which keyed draw with which value" is shown for a round's own genes (cut, fate, mode, reply and their
  source); catch-up, composition and anchor levels appear as the counted notes that name them (e.g. `levels catch-up
  PRE_ACCEPT ALL enacted`), with the distribution in the glossary entry. Showing the raw draw `u` and its weights
  would need hooks inside `catchUp`/`compose`. **Held until the user answers** (coordinator, 2026-11-27).
- Known gap, left as is (coordinator, 2026-11-27; README "Known gap"): positions-model runs show decisions but no round
  events, pending set or window.
