# track-A-nopos: removing the positions model (done 2026-11-26: steps 1-5, commits 478d7825, 16f2f881, 7f0e68bd; see A-control.md Status and R25)

Branch `track-A-nopos`, from `track-A` after Part 2 (2026-11-26). The positions model (`-schedule-delivery
positions`) is the comparator of every benchmark before the third flip, so it stays on `track-A`; this branch holds
the plan for removing it (the user's go-ahead came on 2026-11-26; carried out as below, with the inert genes kept).

## What goes
- `Schedule.Delivery.POSITIONS` and the positions director's decision path in `ScheduleDirector` (slot early and late
  parts at positions, waves, probes, late replies, scatter, selectors, stances, relations, the blending of parts that
  `c6f4b6f3` already removed), keeping what the levels engine (`RoundEngine extends ScheduleDirector`) inherits:
  starts, crashes, node faults and heals, adhoc flows, fetch gate, progress-log runs, the tail (timeouts, client
  polls), the binding of genes to rounds.
- The positions vocabulary in `Schedule` (slot lines `early=`/`late=`/`order=`, `wave` lines, `aux` lines, probes,
  late replies, scatter, selectors, stances, relations, windows) and the Mutations operators on it (9 sites gated on
  positions), `Meta`'s positions-only features (shapes, probes, late replies, scatter, windows/order models).
- The extraction tools built on positions texts: `Extraction`, `ScheduleExtract`, `Relaxation` (except its levels
  relaxations used by `LevelsTest`, which move), `OrderSensitivity`, `SearchWorkbench`, `Contrast`/`PrefixContrast`'s
  minimal-schedule positives, FaultBench's `-seed-corpus` (bench/minimal: positions texts of the Scenario
  reproducers).
- `ScenarioOptions.legacyScheduleArgs`' positions-era entries and `KnownDetections.LEGACY_REVIEW_ROUND`, with the
  legacy values they pin: start-at replica, invalidate-scope route, seeded-mutations/tail-keyed/start-gene false,
  crash-node 0, electorate-cuts false, per-shard 0, adhoc-options default, slow-key message, config scenario, bind
  kind (`-schedule-bind kind` binds levels runs too: decide whether it stays), starts progress-log, crash-ends-
  coordination false, maybe-recover/adhoc/direct/cross-recoveries/slow/scatter 0, fetch-gate none.
- The legacy entries of `KnownDetections` (privileged-commit-fail-stable, privileged-multi-key: replaced, see below): the Scenario
  Fingerprint's known corpus (`KnownDetections.FINGERPRINT`) hashes them, so it changes unless they are dropped from
  it alone (proposal: freeze the Scenario baseline as the Scenario director's 15 entries, a new Scenario Fingerprint
  recorded once).

## What stays
- The Scenario director (frozen baseline) and its 15 KnownDetections entries.
- The levels engine, `KnownDetections.SCHEDULE_DEFAULTS`, `Reproducers`, QuorumAudit (its positions arms go).

## Before removing
- ~~Replacements under levels for what only positions has~~ **done (`ed9cf037`, on `track-A`):**
  - recover-await-committed: `KnownDetections.SCHEDULE_PINNED`, bench/A26-hard-c3 trial 0's genome
    `-7591234820111947251` under `-schedule-levels-defaults 3` (still selectable; it does not detect under 4). It
    keeps replaying as long as generation 3 stays selectable: removing positions must not retire generation 3.
  - privileged-multi-key's former ChosenValues false positive: two keys-2 "passed" entries under the defaults in
    `SCHEDULE_DEFAULTS` (privileged-multi-key-fixed `1605306738312304014`, fast quorum; privileged-multi-key
    `-161730783752288039`, slow quorum), each reporting "chosen" with the old partial-route oracle
    (bench/A-pmk/buggy-shards.diff). The legacy positions entry can go with step 4.
  - Not needed: propose-no-mark-unstable and not-accept-precommitted have only Scenario-director reproducers, which
    stay (queue 35, 0/64 at defaults 4 for those and recover-await-committed).
  - Known-schedule Fingerprint now `e4a9279f40bf810d`; it must stay identical through the removal.
- The user's decision on old benchmarks: positions reproducers in bench/ (everything before the flip) will only
  replay at a commit before the removal; PLAN.md should name that commit.
- Expected Fingerprints: the levels defaults' schedule Fingerprint stays (d9e28cb711a0ebee) if the inherited paths
  are untouched; the Scenario Fingerprint changes once (its known corpus), and the positions one disappears.

## Order of steps (each one commit, defaults' Fingerprint identical)
1. Move what levels inherits out of the positions-only paths of ScheduleDirector (no behaviour change).
2. Remove the extraction tools and bench/minimal seeding.
3. Remove the positions vocabulary and its mutations, Meta's positions features.
4. Remove `Delivery.POSITIONS` and the legacy args; re-baseline the Scenario Fingerprint's known corpus.
