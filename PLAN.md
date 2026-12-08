# Directed Burn Test: Plan

This is the single working plan. It supersedes `PLAN.md` (checkpoints 1-17, the `Scenario` director) and
`REFACTOR_PLAN.md` (the schedule director, stages 0-4 and the experiments after), both kept verbatim in
`plans/archive/` as the record of results and for detail. Section numbers there are cited as `[P §x]` (old PLAN.md)
and `[R §x]` (REFACTOR_PLAN.md).

Contents: 1 Goal and principles · 2 Where we are · 3 Architecture and code map · 4 Conventions and pitfalls ·
5 Evaluation · 6 What we have learned · 7 Tracks (next steps) · 8 Coordination and handover · 9 Parked and open
questions.

---

## 1. Goal and principles

**Goal.** Find protocol faults in Accord that the clocked burn test does not, by deterministic, directed simulation
of small clusters. We direct runs into the protocol states that stress Accord's correctness arguments: minimal
quorums, competing coordinators, and recovery from minimal knowledge. Progress is measured by time to detect (TTD)
known faults (`FaultBench`), in CPU-seconds per fault. Detection of known faults is a proxy: what we want is general
strategies that also find faults we do not know about.

**Principles** (agreed; [R §2], [P "Direction"]):
1. **No fault-specific steering.** A mechanism motivated by a fault must be general, and is judged on the whole
   group, especially the held-out group (`UNSEEN`). The old director (`Scenario`) reached `TUNED` 13/14 but `UNSEEN`
   1/6: over-fitted. We are committed to the schedule director paradigm.
2. **Everything nondeterministic is a deliberate, scheduled event,** including failures, timeouts and starts. Nothing
   fires "because nothing else could". (Today this holds only partly; see section 6.9 and Track A.)
3. **Work-conserving.** The director always does something enabled. A run stalls only through deliberate failures
   without recovery, which is a liveness finding or a vocabulary gap.
4. **Genes are keyed, not positional,** so mutations stay meaningful.
5. **Oracles have repaid effort better than steering** [P "Direction"]; prefer them.
6. **Measure, with power.** Use confidence intervals, held-out faults and attribution. A result that cannot resolve
   the effect we expect is not evidence either way.

---

## 2. Where we are

### Current state (2026-11-20 17:30 UTC). Read this first after any interruption

**Update 2026-12-08 16:00 (handover): upstream branches for the user.** `upstream-directed-fixes-121126` (on
`local/fixes-121126` e85a201a; three commits: a PendingEpochs.ifExists NPE fix that unblocks that branch's tests and
BurnTest, bug 1's fix with `RecoverPrivilegedAcceptDepsTest` (fails without the fix on that branch), and a regression test
for bug 2, which that branch already fixes) and `upstream-directed-fixes` (on e7b0ec92c; both fixes). directed-burntest
keeps the unfixed main code until the rebase onto the fixes branch (then KnownDetections etc. re-checked, per the
rebase checklist). Since 12-08 14:00 also: TUNED replica-execution -> replica-execution-detects; `control-privileged`
and `-full-random-setup` (off); the hold's AFTER_FETCH release and invalidation holders (off); the bank workload
(`-bank`, final audit; off). Running: queue 78 (A's R71, R73, R74, R75), queue 79 (R-bank2).

**Update 2026-12-08 14:00: the user's decisions.** The user (Accord's primary author) takes both findings
(privileged-with-deps fast path without the medium path; the StableFastPath empty-slice read): **an upstream branch
`upstream-directed-fixes`** (from `e7b0ec92c`, the fixes stack below the harness; worktree `wt-UP`) with dedicated tests
and proposed fixes, independent of the directed harness (Track BC). (2) **TUNED replica-execution is redefined** on the
valid pair `replica-execution-detects`. (3) **Privileged fast paths in controls: yes** (a privileged `control` variant;
the two random-protocol-setup gaps fixed behind a flag). (4) **not-accept-precommitted: build the general proposals**
(a hold released after a replica's fetch is answered; invalidation holders) and judge on the group. (5) **Keep the timed
data store** if it finds real faults (it is what exposed the empty-slice read and replica-execution's second site):
meta-randomise it in the next generation after controls. **New: workload expansion** (two external bug reports came
from such workloads): invariant-preserving workloads, e.g. write-only transfers among accounts that conserve the total
and read-only audits that verify it, alongside the list workload (Track R designs and builds).

**Update 2026-12-05 02:00: generation 6 is the default** (merge `f18ad29e`; controls clean at keys 1 and 2, directed and
guided, liveness on): TJ (SEQUENCE + TOTAL + JUMP, placement LOW + S4bO options) + RUN crashes with M's per-parameter laws
+ G6 in every run + electorates 1/1/2 + **the relation gene** (R's oracle-defined relationships between conflicting
transactions, per key; MR's laws) + **SHARED fate share** (one fate per recipient across a flow's rounds; FINAL/SPLIT and
holds stay options) + ELECTORATE READ; benchmarks `BENCH_OPTIONS`: **-ops 1-4, keys 1-2 mix, blind writes 0/0.2/0.5**.
Chosen by failing-run rates on matched genomes (queues 59, 62, 70; F-measurement 12-03 19:34 to 12-04 18:26). KnownDetections
re-recorded at generation 6 (fast-quorum-medium-path and pinned-parameter lines stay at 5). Held-out lines: heldout2 at generation 6
`22/22 (defaults6 16/16, scenario 6/6) 29f6d08dcdca5c50` (E; `--defaults5` keeps `76f4fe8d50a3b2b8`); unseen at generation 6
`matched=4/4 (current=4/4) 559629dd5073fdd8` (U; `--gen5` keeps `f53cf6b2fea46480`). Also since 12-03: NP5_DEPS_PLUS (conformance; clean; propose-no-mark-unstable 0/4 -> 4/4), the timed
data store option (`-data-latency`, off), the replica-execution-detects pair (valid; replica-execution-fixed ungrouped as
the configuration validate forbids). The post-rebaselining checks (quick, hard, powered @unseen, @heldout2) run in queue 73.

**Update 2026-12-03 16:30: the user's direction after BC's funnels.** (1) **Writes without read keys** (blind writes) are a
simple, general addition to the workload (it makes replica-execution reachable); and a new plan step, **behavioural
coverage**: what our runs exercise, including configuration options (ProtocolModifiers, ProtocolConfig), workload shapes
and topology we do not explore (Track R: audit and proposals; Track A implements). (2) **Fate structure per coordinator,
meta-randomised:** each coordinator (incl. recoveries) draws one of: one total fate per recipient reused across all its
rounds; one final fate per recipient with the intervening rounds' fates drawn at random; a new fate each round (today).
The first two are expected to hold many interesting cases. (3) **Steering towards relationships between conflicting
transactions** is general enough, especially defined by the oracle (e.g. recovering an earlier transaction after a later
conflicting one is Stable, i.e. has reached enough PreAccepts): catalogue the handful of interesting relationships, and
with multi-key transactions steer deliberately towards *different* relationships on each key, with or without
intervening transactions (Track R: catalogue, today's expression and rates, proposals). Plan: A builds (1)'s blind
writes and (2) as options now; screened by failing-run rates; folded into the generation-6 re-baselining if they do
not lose.

**Update 2026-12-03: stock-take and decisions (the user agreed).** TUNED: 8 of 16 reliable, 2 partial, 2 rare, 4 never
found by the schedule director in the benchmarks (propose-no-mark-unstable, not-accept-precommitted, privileged-multi-key,
replica-execution); the benchmarks run keys 1 only. **BC's funnels (12-03 15:33):** propose-no-mark-unstable
reachable (a TJ reproducer; ~7e-9 per run); replica-execution unreachable in this harness (no writes without read keys);
not-accept-precommitted binds at the promise (0 in 14.6M); privileged-multi-key never genuinely detected (all 7 recorded
detections were since-fixed oracle false positives), and replica-execution's 3 recorded detections fail on its fixed config. UNSEEN 6-9% of 600s trials (group); HELDOUT2 ~0.93 (at its
ceiling). Agreed: (1) 2-key workloads in the benchmarks (with the re-baselining); (2) achievability funnels for the four
undetected TUNED faults; (3) a powered UNSEEN measure after each re-baselining (group scores); (4) HELDOUT2 made
discriminating again (more trials or shorter budgets). **Later, only once the tuned faults and other ideas are
exhausted:** possibly "pierce the veil" through an agent holding the held-out material that chooses what to share (if only
to learn whether those faults are discoverable in our fault model at all); not before.

**Update 2026-12-02: measurement method.** 8-trial hard sets (72 trials per arm) cannot resolve the differences
between current generator arms (43 vs 35 of 72: p ~0.24). **Main decision metric now: failing runs per run (not
stopping at the first) on matched genomes** (`ActivationRates`' failed column, millions of runs per arm and fault);
hard sets (and powered @unseen, group scores) are the periodic overall check; `RarePanel` is a diagnostic only (BC's
validation: it predicts 4 of 9 hard faults across model families, overstates longer workloads ~2x, and cannot rank arms
within the SEQUENCE family). Screens run at the benchmarks' workload (`-ops 1-2`), never the default 4-15. The
generation-6 plan (A-control.md, Design): SEQUENCE with TOTAL fates and `idle=JUMP` (the tail only after the schedule),
the meta-randomised crash law and crash/recovery structure, recSameNodeChance ~0.1, electorates 1/1/2, Meta generalised
to per-parameter tapered laws; workload and topology as tuning notes.

**Update 2026-11-29: history cleaned on the current base; the rebase onto the fixes branch deferred** (the user is
still reviewing the fixes patchset; rebase once this work is complete; a first pass onto `e85a201a` is kept on branch
`directed-burntest-rebased` with its conflict resolutions recorded). `directed-burntest` is now the 8 old fix commits on
`fc4a7698` plus four: main-code hooks (`57767152`), the harness (`bb0f1e4a`), the explainer, the plans (`c7937221`);
the tree is identical to before. **The full history is on `directed-burntest-history-20261127`.** Track branches A,
U, E, X, R2 reset to `c7937221`; track-BC recreated with its two notes commits (old one: `track-BC-prehistory`);
track-R, track-D and the flip branches stay on the old history. **The user's decisions (2026-11-29), not overfitting:**
late-message delivery as a per-message chance (rather than one fate per round's late part), then meta-randomise each
feature's chance; recovery placement rarely at the original coordinator (it has maximal knowledge); a conformance rule
on RecoverAwait accepting at DepsCommitted, with a "hard" mode that runs without fault-motivated oracle assistance.

**Update 2026-11-27 18:30: the single re-baselining merged** (`6344e19f`, track-A `5245d2da`; track-U `bee3960b`).
Generation 5 is the only defaults generation (`-schedule-defaults 5`; short reproducers); the levels-native genome (no
inert genes or operators); keyed tail; the gap mechanisms G3 slow levels, G5 another coordinator first, G1 reply fates,
G6 coordinator timeouts as independent per-run shares of 0.5 (all four on in ~1/16 of runs); the vocabulary renames
with **no aliases** (old tokens retired: DECISION -> COMMIT, BEGIN -> RECOVER, ...). **Fingerprints: Scenario
`3b97ed3b913d544d`, schedule `083921c2eb400c45`, known-schedule `636bb5476cbf1e21`, features `7b68cbd3ed4ccf17`.
Held-out gates: unseen 4/4 `f53cf6b2fea46480`; heldout2 22/22 (defaults5 16/16, scenario 6/6) `76f4fe8d50a3b2b8`.**
Evidence: controls clean; hard 27/72 = previous defaults 27/72 (P@600s 0.36 vs 0.38), @unseen 0.07 vs 0.04, @heldout2
0.93 vs 0.91; instability 18/24 (watch). KnownDetections 8 entries; no generation-5 reproducer yet for
committed-no-wait, fast-quorum-medium-path, recover-accept-skip-wait, recover-await-committed, discard (keys 2), and the
privileged-multi-key false-positive guard. Pre-rebaselining reproducers replay at `ee02c86a` or earlier.

**Update 2026-11-26 10:55: the positions model is retired** (merge `09fb487d`, track-A-nopos `d8c10772`). Levels is the
only engine; positions reproducers (and reproducers without `-schedule-delivery`) are rejected as retired; **they
replay only at `1321c43e` or earlier**. Removed with it: stances, selectors, relations, windows, the extraction tools
on positions texts, legacy KnownDetections entries. **Fingerprint now prints four lines: Scenario `3b97ed3b913d544d`,
schedule `d9e28cb711a0ebee`, known-schedule `e4a9279f40bf810d`, features `0eea5778dbb63be2`.** **Held-out gates**
(sealed; one line each): `bash directedburn/heldout/unseen/fingerprint.sh --current [worktree]` -> 4/4
`f53cf6b2fea46480`; `bash directedburn/heldout2/fingerprint.sh --no-positions [cpfile]` -> 22/22 `0ee429cb0a91b94f`.
Kept for one later deliberate re-baselining (they shift the random stream): genes inert under levels (slot positions
and shapes, probes, late replies, scatter, local timeouts, adhoc options). Capability gaps to revisit under levels:
late replies and local timeouts (+2 faults under positions), slow replies, scatter, probes. Next: the simplification
review (Track R, fresh).

**Update 2026-11-26 04:30 (overnight cleanup pass):** `directed-burntest` at the R23 merge. KnownDetections re-recorded
under the current defaults (13 + 2 + 1 pinned entries; known-schedule `e4a9279f40bf810d`); levels generations 1-2 and the
review round's legacy rules retired; positions-era opt-ins removed (blend, aux positions, early recoveries, drawn start
roles); Meta kept; a `-schedule-bind kind` determinism fix; clock measurement (neither clock causes the lost fast
votes), TxnId skew built off (backlog). Reproducer search at defaults (queue 35, 21 CPU-h): 0/64 for
recover-await-committed (pinned at defaults 3 instead), propose-no-mark-unstable, privileged-multi-key,
not-accept-precommitted. **Removing the positions model:** prepared on `track-A-nopos` (plan `plans/tracks/A-nopos.md`),
prerequisites done; for the user. Fingerprints: Scenario `0eb4d766afcbc06c`, schedule `d9e28cb711a0ebee`.

**Update 2026-11-25 23:25:** merged track-A `88a2734f` (`a9b9e6e9`): **MA25 the default** (`-schedule-levels-defaults
4`: candidate 3 + per-run PreAccept first-cut profiles 0.5/0.25/0.25 (B2/B2h/old) + coordinator anchor profiles with the
medium-path anchor in 0.25 of runs). **Schedule Fingerprint `d9e28cb711a0ebee` actions `a62c7930f3f08de3`**; Scenario
unchanged; tests, ExplainerSyncTest, BurnTest pass. medium-path-quorum shows no detection deficit (R19: c3 7/16 vs
positions 1/16 at seed 52). Null and removed or left at 0: the per-elector PreAccept race, `pairTimestampChance`.
Next (the user to choose): the cleanup pass (new reproducers under levels, retire legacy/positions mechanics).

**Update 2026-11-25 20:35:** **merged `track-A-flip3` (`f7e2c54f`): the interleaving model (levels) with candidate 3 is
the schedule director's default** (`-schedule-levels-defaults 3`; absent -> 1; `-schedule-delivery positions` for the
old model). **Schedule Fingerprint `ef489b594700237f` actions `3b2b97398b43149b`**; Scenario unchanged. Evidence: controls
clean, quick 4/4 x4, hard keys 1 31/72 vs same-code positions 18/72 (mean P@600s 0.42 vs 0.25), keys 2 12/36 vs 6/36.
The user (2026-11-25): fine so long as feature visitation increases; fewer medium paths on a config is something to
metarandomise (A: per-run first-cut profile mixture). **New Track X** (`briefs/X.md`, `wt-X`, `track-X`,
`plans/tracks/X-explainer.md`): an interactive run viewer and a glossary/cheat sheet, concise, kept in sync with the
code by construction and by a test.

**Update 2026-11-25 05:30:** the interleaving model (levels) is not merged into `directed-burntest` (track-A has it as
its default since `721cf1d0`). After R's section 16 and the user's decisions (no witnessing to order timestamps:
MaxConflicts genes instead; concurrency by first-cut and anchor distributions), **candidate 2** = levels +
`seeXWait=false,laterCoordinatorHeads=false`, PreAccept first cuts ONE 0.5 (B2), coordinator anchors
0.6/0.25/0.05/0.05/0.03/0.02 (A2), `levelsEventOrder=2`, crash reply levels W3 (`crashReplyWeights`
0.1/0.1/0.1/0.4/0.1/0.2), all options at track-A `8089cddd`: both orders 49% (positions 56%, levels 15%), Q6 ~2x
positions, C-rr-3a at positions' level, instability 22/24; controls clean, quick 4/4 x4. Pending: dead crashes and the
medium-path anchor (R17, queue 29), the hard run (queue 28), the user's decision on the flip. Details in
`plans/tracks/F-measurement.md` from 2026-11-24 22:25.

**Update 2026-11-24 13:47:** track-A merged again (proposal 8 the default: the schedule genome self-contained;
proposal 4 built, off). **Schedule Fingerprint `d1c3c35082c56896` actions `88b64e5705e60cbd`**
(`-schedule-config scenario` gives `d910738ed5a038d7`); Scenario unchanged; tests pass; BurnTest unchanged; R13
controls clean at keys 1 and 2, quick 4/4 on all four.

**Branches and baselines** (2026-11-23 22:00)
- **`directed-burntest`** (main tree): merged track-E (`@heldout2`, `b3b0b81e`) and track-A (A5-A7, role placement,
  the review-round options, **the new defaults** `e02cb020`). Schedule Fingerprint **`d910738ed5a038d7` actions
  `2d5816322f4187ac`** (legacy values reproduce `a6980a651f7854fd`), Scenario `0eb4d766afcbc06c`. The three tests pass;
  `BurnTest -s 1` unchanged (956/0/41/2/1). R11's controls clean at keys 1 and 2 (`bench/A11-controls-k1`, `-k2`);
  quick 4/4, 4/4, 4/4 and instability 3/4 (MTTD 50s, within its history).
- **New defaults** (the user's policy: superior behaviour is the default; old reproducers map absent options to legacy
  values via `legacyScheduleArgs`): role placement with entry points by start-node knowledge, Invalidate's shard gene,
  per-phase fetch chances (0.05/0.05/0.3/1), keyed tail, start-node gene, node-down crashes 0.1, slow replies keyed by
  round, adhoc flows with the run's options, electorate-aware fast cuts, per-shard cuts 0.5.
- Track branches: track-A `6cc41288` (merged), track-BC `0131b32e`+notes (increment 5, not merged: Request 10
  pending), track-R `b2bd084e` (review + QuorumAudit), track-U `2b7c34c0`, track-D `d95637f6` (closed), track-E
  `d5804eff` (merged).

**Running (2026-11-23 22:00):** queue 15 (R10 hard, `bench/A10-set`, -jobs 2) and queue 16 (R11 hard at keys 1 and
the keys-2 pair, -jobs 3); each resumes A when done. In progress (A): R's proposals 8 (self-contained schedule genome), then 4 (knowledge-relative
compositions; hold until replies are sent). Held: 5 (fetch sources by the vocabulary; to confirm), 1 and 4's hold, folded into the **interleaving model** (R's
design note `plans/tracks/R-interleaving.md` on track-R, reviewed and agreed 2026-11-24; A implementing: catch-up of earlier rounds at each round by protocol
thresholds incl. SUSPECT_FAST, one role vocabulary, compositions on actual knowledge, starts relative to levels;
then A implements; then a cleanup pass finds new genomes per fault and removes the deprecated mechanics). **The user: finish feature improvements
before ablations.** Pending: B's Request 10 (after A's
work: now), adding `-keys 2` workloads to the benchmark mix. The coordinator brief is
`directedburn/agents/briefs/coordinator.md`.

**UNSEEN policy (the user, 2026-11-20):** holding genomes and reproducers for UNSEEN faults is fine, for sense
checks (achievability, rarity); we must **never train on them** (generator design, rewards, tuning, selection, oracle
rules). They are sealed in `directedburn/heldout/unseen/` (Track U), and only aggregates are reported.

**Tracks**
- **A** (control of the run): A1-A6 done. **stack2 (2026-11-23): TUNED mean P@600s 0.31 -> 0.21 against base2**, all
  resolvable configs lower (sign p ~0.03); with U's route replays, the likely cause is A6/A2's uniformly drawn
  recovery start node. **Now (the user, 2026-11-23): recovery placement as a keyed role gene** (Y's coordinator,
  intersection, X-only witness, Y-only witness; "neither" only for Invalidate), before any further experiments;
  then its measurement replaces R9; then regenerate the known reproducers by nearby search and retire the
  compatibility default. R8 (A7) and R9 held. The feature round (2026-11-23,
  the user): role placement with entry-point distributions per role (NEITHER rare, Y_ONLY leaning to Invalidate);
  direct Invalidate's shard as a keyed gene; per-phase fetch chances replacing the binary gate (very low before
  Stable); every probability function parameterised for later profile training. Then R10 (replaces R9). **Then a
  review round:** consistency of participant selection and probability distributions, and an audit of quorum
  selection, especially multiple interacting quorums Inputs so far: B's C-rr-4a analysis (unreachable under the standard
  `-keys 1`: multi-shard partial decisions need `-keys >= 2` workloads, also in the controls; per-shard delivery of
  Commit/Apply; recovery quorums straddling a decision).
  Earlier next steps: open items: A3b at a lower chance, scheduled
  client polls, and Invalidate scoped to one shard.
- **B+C** (conformance oracle): increments 1-4. Recovery rules RR1-RR7 and RD0-RD4, normal-path rules NP1-NP4, RP1,
  and case counters C-rec/C-rr/C-qi. The oracle bugs found by false-positive runs are fixed. Increment 1 detects
  recover-accept-skip-wait ~3,000x faster. Requests 7 (false positives) and 8 (measurement) are pending. One
  divergence is argued safe (deps elision of durably committed transactions; worth telling the Accord authors).
- **D** (search): **closed 2026-11-20** (generator-side prototypes: step 0, R2, R5 negative; R6 redraw diagnostic
  JOINT on all 8 configs, track-D `d95637f6`). A good prefix is a joint, early combination of the configuration and
  the schedule genes: it survives single changes and the director's own redraws (P 0.015-0.18), not the replacement
  of either half (0-5.5%). Tools kept: `Yardstick`, `Ancestry` (+ `D-importance.py`), `Redraw`. Recommendations: A,
  mutate schedule genes and keep the configuration when searching near detections; A, make `ScenarioOptions` tolerate
  later options; C, an early proof-case counter enriched ~11x would be the one thing to reopen localised search.
- **R** (review round, launched 2026-11-23; `briefs/R.md`, `wt-R`, `plans/tracks/R-review.md`): consistency of
  participant selection and probability distributions across the schedule director, and an audit of quorum
  selection with multiple interacting quorums. Proposals only; Track A implements.
- **E** (held-out set): **complete 2026-11-23, merged into `directed-burntest` (`b3b0b81e`)**: `@heldout2`, 16 verified
  faults in scope (6 clocked-trivial candidates and 2 equivalent ones moved to `OTHER`). With every switch off,
  Fingerprints, the three tests and BurnTest are unchanged. Report only group scores. Results at `50692d80`: clocked
  5/16 (P@60s 0.19); schedule director 13/16 (P@600s 0.80); + conformance 14/16; **Scenario 8/8 on the 8 hardest,
  including the 3 the schedule director missed at 600s** (4 x 120s).
  Earlier: restarted 2026-11-20 19:50 on `gemini-4-argon` after its classifier-refusal pause (worktree `wt-E` again).
  First task: reconstruct its notes (`heldout2/` was empty) from the WIP `f4510b8b`, merge `directed-burntest`, verify the
  off-state, check activation.
- **U** (achievability; `directedburn/agents/briefs/U.md`): Task 1 (TUNED) done, track-U `34c68f0c`
  (`plans/tracks/U-achievability.md`): all 14 TUNED minimal schedules still detect under stage-2 mechanics; A6's
  direct starts break 7 routes as written (start node), A5's fetch gate closes not-accept-precommitted's route; route
  probabilities under-estimate observed rates by 10^2-10^7. Task 2 (UNSEEN, sealed) **complete** (`2b7c34c0`, on
  gemini): 3 UNSEEN faults reachable in scope (sealed reproducers), none detected in ~10M default runs; 3 not
  reachable as harm (1 proved, 2 argued). UNSEEN therefore has 3 live faults.
- **F** (coordinator): the log is `plans/tracks/F-measurement.md`. Decisions pending: merging `bench-merge1`; adopting
  the stack by stack2; B's measurement.

**Findings to report:** `bench/findings/2026-11-20-control-epochs-setDone.md`. An Accord invariant violation in a
control config with topology changes (pre-existing, not caused by our changes): a callback exception after
`finishWithSuccess` makes `onCallbackFailureExclusive` finish the coordination twice, triggered by `Node.epoch()`
throwing "Topology 3 is not ready" during bootstrap's durability sync.

  **Resolution:** the user's fix (the callback goes through `node.withEpochAtLeast()`) goes into the user's fixes
  branch.

**Upcoming: history cleanup and rebase onto the user's fixes branch** (it has other fixes too). Do it at a quiet
point: queues empty, agents ended with their work committed, `bench-merge1` merged or discarded. Checklist:
1. Record the pre-rebase Fingerprints, `BurnTest -s 1` figures and `KnownDetectionsTest` state.
2. Squash or tidy `directed-burntest`'s history as the user wishes; rebase onto the fixes branch; resolve
   conflicts (likely in `ProtocolModifiers.Faults` and other hooks in main code).
3. Main-code fixes may change behaviour: re-baseline the Fingerprints and `BurnTest -s 1`, re-check
   `KnownDetections` (re-record or pin entries whose faults' code moved), and add the control-epochs genome as a
   "passed" entry.
4. Re-run the controls (both modes, liveness) and the quick configs; benchmarks from before the rebase compare only
   roughly with those after.
5. Recreate the track branches from the rebased branch: merge or carry their unmerged commits, or have each agent
   merge it; track-E stays as is.

**Operations:** `directedburn/RESUME.md` (after a restart), `agents/events.sh` (the coordinator's event wait),
`agents/status.sh`, `agents/context.sh`, the context watchdog (`agents/watchdog.sh`, stops a session at 48%), and
`fresh.sh`/`resume.sh`. Lessons: never wait on a PID (zombies); pin commits in queue scripts; budget heap x JVMs
against 11g; bench logback hides exceptions (check `.out` sizes); `pkill -f` matches the invoking shell.

### History (2026-11-18 onwards)

- **Branch** `directed-burntest` in `/home/agent/projects/cage-accord` (on `local/fixes-121126`).
- **Director:** the schedule director (`-director schedule`) is the paradigm. `Scenario` is frozen as a baseline and
  for its `KnownDetections`.
- **Defaults changed (commit `8e2a2167`):** slow replies and scattered late parts are now on (`-schedule-slow 1
  -schedule-scatter 0.5`), after `bench/stack1-slowscatter` (Track F). Both are always printed for the schedule
  director, so reproducers lacking them mean 0 (`ScenarioOptions.legacyScheduleArgs`). The same commit fixed a
  text-form bug: a relation's `index` (its priority) was written only for MINIMAL relations.
- **Current directed baseline `bench/base2`** (the new defaults): `bench/stack1-slowscatter` (hard configs and
  `@unseen`, 8 x 600s), plus `bench/base2-quick` (quick `TUNED` configs, 4 x 120s) and `bench/base2-controls`
  (`@control`, both modes, 2 x 120s, liveness), both running from `../wt-bench` at handover.
  - `TUNED` 600s configs: discard-preaccept-deps 8/8 (MTTD 50s); recover-accept-skip-wait 5/8 and
    privileged-skip-earlier-wait 4/8 (coupled; count once); medium-path-quorum 3/8; privileged-coord-wp 2/8;
    committed-no-wait 1/8; fast-quorum-medium-path, recover-await-committed, propose-no-mark-unstable 0/8. Mean
    P@600s 0.31 (0.25 before).
  - never found by the schedule director: not-accept-precommitted (`-keys 2`), privileged-multi-key (intra-node);
  - `UNSEEN` 0/6 in every variant ever run.
- **Previous baseline** `bench/base-xrec` (`xrec-long1` + `stack1-base`, 8 x 600s, plus `xrec-quick1`, 4 x 120s):
  the same without slow replies and scatter; quick `TUNED` configs 4/4 within 120s (stable-fast-ignore-promised,
  privileged-commit-fail-stable, rejected-no-medium-path), instability 2/4.
- **Scenario** (checkpoint 15, 6 x 120s): `TUNED` 13/14, `UNSEEN` 0/6 directed and 1/6 guided
  (recover-coord-vote-wait-rf).
- **Merged 2026-11-19** (`040509ae`): Track A's A1 and A2 (genes bound to rounds in the order they occur,
  `-schedule-bind order`; recoveries started by the director, `-schedule-starts direct`), Track B's recovery
  conformance oracle (increment 1, opt-in `-conformance true`), and Track D's `DecisionMargins`. A1+A2 controls are
  clean (`bench/A1-controls`, `A2-controls`), and their quick configs match base2 (`A2-quick`: 4/4, 4/4, 4/4, 4/4).
- **Merged 2026-11-19 13:00** (`536baf98`): A3 (crashed coordinators end their coordinations; 0.2 of planned
  recoveries start through `MaybeRecover`; unplanned flows get genes, so unscheduled deliveries are 0). Controls clean
  (`bench/A3-controls`), quick 4/4, 4/4, 4/4, 3/4 (`A3-quick`).
- **Merged 2026-11-19 20:50** (`bc261273`): Track A's head `7abc86a8` (MaybeRecover share 0.1, slow-mark fix,
  perturbed-runs test, exact `decide()` speed-ups +8%/+35%, `ThroughputCheck`; A3b `-schedule-progress-log` stays
  off, see Track F). Controls clean and quick unchanged (`bench/Ahead-controls`, `Ahead-quick`).
- **Fingerprint baselines:** `Scenario` `combined 0eb4d766afcbc06c actions 6744641f57e447ee`; schedule `combined
  80b022595b4d7570 actions 6a28de5cac59f4c2` (since the MaybeRecover share 0.1, `835925e1`; before that
  `f87bc91df16d2329` since A3, `aca187f4`; before that `d37961608d4d5b0d` at `081170ae`,
  `c1b7f81ac28e7e05` at `8e2a2167`).
- **Protocol sources:** `/home/agent/projects/cage-accord/protocol/` (git-excluded, so **absent from worktrees: use
  the absolute path**). `protocol/imdea-accord` (its own repo) holds:
  - the paper drafts (`sosp26/`, `osdi26/`: `normal_exec.tex`, `recovery.tex`, `proof.tex`, pseudocode in
    `*/code/alg_*.tex`);
  - Lean proofs (`lean/Accord/*.lean`, toolchain `v4.33.0` under `~/.elan`). The Leslie library (`protocol/leslie`)
    and pre-fetched `batteries`/`aesop` (`lean/packages/`) are now present, so it should build offline (`lake build`
    in `lean/`; untried, and CPU-heavy: run it under `nice`). Reading the `.lean` sources needs no build;
  - the TLA+ spec (`tla+/AccordSpec.tla`, `.cfg`, `ExtraConfiguration.tla`, ~1,000 lines; `tlc` and
    `~/.local/share/tla/tla2tools.jar` are installed);
  - notes on divergences between the model, paper and implementation (`notes/conformance-plan.md`,
    `notes/memo-review-divergences.md`, `memo-review-proof-divergences.md`, `lean/NOTES*.md`).
  The implementation has additional complexity and some behavioural differences not yet formalised (e.g. privileged
  coordinators, the medium path, TrackStable, phase-trumps-ballot: `conformance-plan.md` items 1-10).

---

## 3. Architecture and code map

All directed code is in `accord-core/src/test/java/accord/test/impl/directed` (sub-package `schedule` for the schedule
director). Hooks outside it: `Cluster.Options`/`Cluster.Directed`, `TestProgressLogs`, `ListAgent` branch events,
`BurnTestBase`, and in main code `ProtocolModifiers.Faults` (fault switches, activation counts, `onActivated` hook)
and `BranchEventListener`. [P "Architecture"] describes the older layers in more detail.

| layer | classes |
|---|---|
| simulation | `DirectedSimulation` (`Director`, `Choices`, `Decision`; local work drains between decisions; clock frozen except for timed work), `DirectedNetwork` (in-flight messages, `AwaitingReply`), `DirectedTimeouts`, `DirectedUniqueTimes`, `DirectedCluster`, `BenignDirector`, `Flips`/`Perturbations` |
| configuration | `Genome` (seeds, per-transaction `PlanGenes` incl. votes and coordinators, lineage: `m` structural, `s` schedule mutations, `c` configuration, `x(...)` crossover, `S{path}` schedule file, `f` flips, `r<call>:<seed>` redraw), `ScenarioOptions`, `Scenario`/`ScenarioState` (provides requests, coordinators, TxnIds, vote injection, oracles and reports to the schedule director via `ScheduleContext`) |
| schedule director | `schedule.Parts` (classifier: flows, rounds, parts), `Flow`, `Round`, `Schedule` (genes, generation, text form), `ScheduleDirector` (macro rule, cuts, fates, crashes, faults, probes, late/slow replies, scatter, relations, throttling, liveness tail, `redraw`), `Mutations` (operators, crossover, repair), `Meta` (meta-randomisation), `Extraction`/`Minimisation`/`Relaxation`/`OrderSensitivity` (diagnosis of extracted schedules), `TimelineStats` |
| oracles | `ChosenValues` (decisions against values that may already be chosen, from votes cast), `ReplicaAgreement` (executeAt/invalidation agreement, transitive missing deps, data prefixes; also `latentMissingDeps`, a diagnosis), `MaxConflictOracle` (epochs), the burn test's verifier, liveness (`-liveness-detects`), `ProtocolModel` (state from packets only) |
| search | `Search` (directed random), `GuidedSearch` (feature novelty corpus; with the schedule director, keyed mutations and crossover), `GraphSearch` (Scenario only), `GoExplore` (cells, `Cells`), `FeatureCounts`, `RunOutcome`, `RunFeatures`, `ArrivalFeatures`, `Coverage` |
| measurement | `FaultBench` (configs, groups, attribution), `ParallelBench` (parallel trials, Garwood intervals, exact rate comparisons), `Fingerprint`, `KnownDetections` (+ test) |
| diagnosis tools | `Timelines` (orders of rounds), `ScheduleExtract` (reproducers to minimal schedules, relaxations), `SearchWorkbench`, `Contrast` (what detecting runs share), `Splitting` (continuations after activation), `PrefixContrast` + `ActivationState` (state at first activation, good vs bad), `Inventory` (genes drawn vs events enacted) |

**The schedule director in one paragraph** [R §3.3-3.5]:
- **Flows.** A schedule gives each flow (a transaction's coordinator, its recoveries, Waiting fetches) a chain of
  *slots* (`FIRST`, `ACCEPT`, `COMMIT`, `APPLY`). Each slot has a position (priority) for its early part, a cut
  (which recipients form the early part, by shape relative to the quorum), and a late part with its own position and
  fate (deliver/drop/fail).
- **Macro rule.** The earliest pending part proceeds. If it is not enabled, its flow's enabled parts are pulled
  forward as prerequisites; else it is deferred.
- **Other genes.** Crashes (after a slot), node faults (isolation, with optional heal; targets relative to flows),
  probes (a round reaching one replica as a step of its own), late replies, local timeouts, slow replies, scattered
  late parts, relations between quorums, and selectors.
- **Leftovers.** Messages of flows the schedule does not know are delivered "unscheduled", only when no scheduled
  part can proceed. A liveness tail times out crashed flows' replies and runs benign actions. Clients may be told
  their outcome by any reachable replica.

---

## 4. Conventions and pitfalls

**Behaviour preservation.**
- A pure refactor leaves `Fingerprint` byte-identical. Run it from `accord-core`:
  `java -cp "$(cat /tmp/cp-main.txt)" accord.test.impl.directed.Fingerprint 2>/dev/null | grep "FINGERPRINT.*combined"`
  (about 2 minutes; never print its full output, which is ~800k lines).
- A deliberate change records a new baseline here, and re-runs `KnownDetectionsTest`, `DirectedHarnessTest` and
  `accord.burn.DirectedBurnTest`.
- Plain `BurnTest -s 1` must be unchanged: 956 acks, 0 recovered, 41 nacks, 2 lost, 1 truncated.
- **Since 2026-11-26:** the after-change tests also include `FeatureCoverageTest`, `ExplainerSyncTest`, (since R26) `OperatorEffectTest` and (since 2026-11-30) `ParallelBenchHeldOutTest` and (since R51) `LawsTest`, (since R55) `RelationsTest` and `WritesTest`, and
  Fingerprint prints four lines; **generation 6 (2026-12-05, `f18ad29e`): Scenario `3b97ed3b913d544d`, schedule
  `0e94702cd5b4de5b`, known-schedule `3cf06791e5f60584` (since BC R25 12-08 `3cf0678e96851ea3`: activation tally only), features `abd6af3a4f6268c0`, since R67 `df5d89b621b8416c`, since R74 `3012606ce0482dce`, since the bank workload `7e25aaeb415875ef`** (before: schedule `083921c2eb400c45`,
  known-schedule `89c18d243ec7d15d`, **features `f1f395c758d0d96a`** (since BC timed data store, 2026-12-04) (every live feature in an active setting;
  `FeatureCoverage`). Merges are also gated on the two held-out lines (section 2). A new option needs a glossary entry and a
  coverage claim in the same commit.
- **Defaults (the user, 2026-11-23): make the behaviour we judge superior the default**, keeping the old behaviour as
  an option value. Old reproducers then need the alternative parameter choice: print the option for the schedule
  director and map its absence to the legacy value (`ScenarioOptions.legacyScheduleArgs`), or pin it explicitly
  (`KnownDetections`, `bench/minimal`). Record the new Fingerprint baseline. Clean controls remain a precondition of
  merging. Finding new reproducers without the legacy parameters is scheduled separately, as time permits.
- Options are **drawn last, and only when enabled** (chance > 0), so that runs without them are unchanged.
- Reproducers are complete command lines: `DirectedBurn -config <name> <options> -genome <lineage>`.
- `-schedule-cross-recoveries` is always printed for the schedule director since its default became 1. Reproducers
  lacking it mean 0 (`ScenarioOptions.legacyScheduleArgs`).

**Attribution and honesty.**
- A detection counts only if the same genome passes with the same protocol configuration and no faults (FaultBench
  checks this automatically; "control passes" is not enough).
- Report guided-search results on `UNSEEN` with `-unrewarded @unseen-sites`.
- `control` configurations must stay clean: any failure there is a false positive or a new bug.
- Pre-existing unit test failures are listed in [P "Conventions"].

**Held-out integrity** (new; it matters more now that we write protocol rules and evaluation sets):
- Agents working on generation, oracles, protocol rules or coverage must not read the `UNSEEN` notes
  (`plans/heldout/UNSEEN-notes.md`; also [P §5], which they duplicate) or the `UNSEEN` configs' descriptions in
  `FaultBench`.
- They must derive protocol rules from the paper, pseudocode and proofs, not from fault switches. Ignore
  `ProtocolModifiers.Faults.activatedIf(...)` branches when reading implementation code.
- A new held-out set (Track E) is created by a separate agent and kept outside the branch's readable sources (see
  Track E).

**Build and tools.**
- **Build with `./gradlew --offline --no-watch-fs -x rat :accord-core:testClasses`.** File-system watching misses
  edits in this container and leaves stale classes (`UP-TO-DATE`). When in doubt, check the class file's time.
- The classpath of a tree is in `/tmp/cp-<name>.txt`: `cp-main.txt` for this tree, `cp-wt-<name>.txt` for worktree
  `../wt-<name>`. For a new worktree, use `sed` on `cp-main.txt`.
- **Run benchmarks from a `git worktree`** of the commit under test (`git -C cage-accord worktree add --detach
  ../wt-x HEAD`, then build it), never from the main tree, which gets rebuilt.
- Bench results live outside the repository in `/home/agent/projects/bench/<name>/trials.tsv`, with `<name>.out`
  logs and `run-*.sh` launch scripts.
- The machine has **5 cores**. ParallelBench `-jobs 4` uses four, which leaves one for builds and small tools.
  Budgets are in CPU time, so contention mostly costs wall time, but avoid running more than 5 busy JVMs.
- `pkill -f`/`pgrep -fa <pattern>` match the invoking shell's own command line, and `-a` prints whole classpaths.
  Use `pgrep -f '[S]plitting'`-style patterns, and kill by PID.
- A wait loop on a script name can match its zombie (`<defunct>`); wait on the java process instead.
- Logging: workers use `-Dlogback.configurationFile=directed-bench-logback.xml`; verbose logging costs CPU that counts
  against budgets.

**Correlated seeds** [P "Pitfalls"]: always mix derived seeds (`RandomSource.mixSeed`), since `Random`s seeded with
consecutive outputs are correlated.

---

## 5. Evaluation

**Groups** (`FaultBench.Group`; select with `-configs @tuned,@unseen,...`; configs may carry options, e.g. `-keys 2`):
- `CONTROL`: control, medium-path-quorum-fixed, no-medium-path-fixed, track-stable-fixed,
  privileged-multi-key-fixed, control-epochs, privileged-epochs-fixed, replica-execution-detects-fixed (since 2026-12-03:
  ReplicaExecution.ALL with dataStoreDetectsFutureReads and writes bypassing the safe store; its fault twin
  `replica-execution-detects` is ungrouped). Since 2026-12-04 replica-execution-fixed is ungrouped (the
  configuration Configure.validate forbids; it fails under the timed data store by the race validate names).
- `TUNED`: 16 faults that steering, oracles or analysis were designed around (two of them intra-node, out of scope).
- `UNSEEN`: reaccept-keeps-max-conflicts, recover-coord-vote-wait-rf, recover-skips-unstable-dep,
  recover-await-unstable-dep, ready-to-execute-skips-newest, propagate-defines-at-zero. Only ~3-4 are live in our
  scope: recover-await-unstable-dep is activated ~1 per 1.4M runs, and ready-to-execute-skips-newest and
  propagate-defines-at-zero are probably harmless in scope.
- `UNREACHABLE`: argued harmless in scope. `EPOCH`: 3 faults needing topology changes.

**Statistics.**
- Detection is modelled as a Poisson process in CPU time. MTTD has an exact (Garwood) interval, P@horizon is
  `1 - exp(-rate x horizon)`, and a group's score is its mean P@horizon.
- `ParallelBench -summarise a -compare b` gives exact conditional tests per (config, mode). To compare different
  modes, rewrite the baseline's mode column (as `bench/base-xrec-as-ge` does).

**Power is the binding constraint.** The hard faults give ~4 detections per CPU-hour. Resolving 2x needs ~10-15
detections per arm, i.e. ~4 CPU-hours per config per arm. Coupled configs count once.

**Exploration check** (the user, 2026-11-24; not a hard gate): before merging a change to the delivery or
interleaving model, screen it against the previous model on the exploration measures (QuorumAudit conjunctions,
order diversity at shared nodes, proof-case counts such as C-rr-3a/4a/4b) and on detection rates. Exploration is
largely zero-sum: covering some interesting cases more may mean covering others less, at least in some runs. So a
slippage need not block a merge, but every notable one must be **understood** (what causes it and what it buys), and
it should be **restorable** by a parameter. **Unexplained dips in detection rate are always investigated**, since
they may show a need for further refinement.

**Adoption rule** (agreed):
- Adopt a general change on mechanism-level evidence: `Contrast`'s target link up at least 1.5x on at least two
  faults; no fault's activation below 0.8x; controls clean; the quick no-regression run passes.
- Stack adopted changes, and measure the stack periodically with a large run (8 x 600s).

**Mechanism-level measures** (cheap, high counts; for screening only, never as rewards):
- activation rates;
- `Contrast` target links (`bench/targets.py`);
- `Inventory` usage;
- proposed: the rate of reaching good-prefix conditions (Track F).

---

## 6. What we have learned (compact; details in the archive)

### 6.1 The old director's biases (stage 0) [R §5 "Stage 0"]
- Every start event (recovery, fetch, timeout) was set by a rule, never sampled.
- Cross-transaction orders were skewed (37 of 231 pairs below 1%).
- Late deliveries lasted tens of decisions at most.
- These motivated the schedule director.

### 6.2 Expressibility (stage 2) [R §5 "Stage 2"]
- All 15 `TUNED` reproducers reproduce from exact extractions (mechanics complete).
- Minimisation left residues the generator could not draw: reply positions apart from requests, the node a recovery
  begins at, extra parts per slot, aux positions, and local timeouts. These were closed later by late replies, local
  timeouts, start roles, scatter, aux positions and slow replies.
- Relaxations: given the rest of the minimal schedule, redrawing the order alone leaves detection below 1/400 of the
  baseline for 9 of 15 faults. Recipients are the second factor.
- Lesson: closing vocabulary gaps paid (late replies and local timeouts: +2 faults); re-weighting existing choices
  did not.

### 6.3 Ordering depth [R "Ordering depth"; `bench/depth-analysis.md`]
- Detection is a disjunction of routes, each a conjunction of 1-8 pairwise orders (median 3), each moderately likely
  (0.05-0.3).
- The 8 hard faults need 3-8 orders together (1.5e-3 to 1.4e-7).
- 39% of those pairs share no node.
- A naive PCT-like model scores worse than uniform positions.

### 6.4 Search
- **Guided search over schedules** helps modestly at 120s (7/15 vs 5/15) but not at 600s.
- **Arrival features:** pairwise ones dilute (17% admission); state features are neutral.
- **Seeded corpora** transfer only between related `TUNED` faults (11/15 when seeded, `UNSEEN` 0/6).
- **Meta-randomisation** (swarm) is not adopted: order windows hurt at 600s despite a favourable workbench. Lesson:
  the workbench scores only `Scenario`'s route.
- **Go-Explore** (cells of protocol state; return by exact replay, explore by redraw) is negative so far:
  - only medium-path-quorum gained (2 detections vs 0);
  - discard was much slower (5/h vs 76/h) and the quick faults slower;
  - finer cell resolutions fill the archive within minutes (2-10 new cells per run), and the coarsest carry too little;
  - returns cost ~30% more than fresh runs;
  - [R "Go-Explore"] has the full design and results.

### 6.5 Where the faults' harm fails to follow activation [R "Splitting", "Contrast", "PrefixContrast"]
- **Faults fire 10^3-10^6 times per detection.** The generator reaches the faulty branches all the time, mostly in
  states where they are harmless.
- **No latent harm at the end of runs** (a decision-time deps oracle against possibly chosen transactions found 0 in
  ~60k activated runs).
- **Harm is decided by the state at the first activation.** Continuations redrawn after it detect from the rare good
  prefixes 20-60% of the time, and from the others not at all. So splitting after activation is not a lever.
- **Good prefixes are conjunctions of ~6-12 moderately likely conditions** (`PrefixContrast`). Recurring conditions:
  - a full electorate (92-100% of good vs ~25% of bad prefixes);
  - a coordination that reached a minority (e.g. exactly 2 fast votes) met by the other transaction's recovery;
  - orders of votes between the two transactions;
  - which recovery rounds were begun.

### 6.6 Mechanisms and their status (schedule director)

| mechanism | default | evidence |
|---|---|---|
| crashes, competing and second recoveries, Waiting fetches, late parts and fates, cuts by shape | on | stage 1 |
| probes, node faults | on | neutral at adoption |
| late replies, local timeouts | on | +2 faults |
| interleaved recoveries (every transaction recovers) | on | Contrast links 1.5-2x; detection neutral |
| slow replies, scattered late parts | on | small consistent gains (1.1-1.3x); stacked run (`bench/stack1-slowscatter`) mean P@600s 0.25 -> 0.31, medium-path-quorum 0 -> 3/8; adopted `8e2a2167` |
| genes bound to rounds in order (A1), director-initiated recovery starts (A2) | on | usage: recoveries never started 6.7% -> 0.7% of runs, without a ballot 19% -> 6.6%; controls clean; quick configs unchanged |
| recovery conformance oracle (B, `-conformance true`) | off (opt-in) | clean over ~10^7 control runs (both directors); recover-accept-skip-wait 5.5/h -> ~17,000/h (RD3), others unchanged; `UNSEEN` 0/6 |
| blending, stances/selectors, start roles, early recoveries, aux positions, relations, votes by role, meta | off | neutral or negative ([R] per section) |

### 6.7 Usage (`Inventory`, 4,000 control runs at the defaults) [R "Stock-take"]
- **58% of planned slots never begin** (7.1 of 12.3 per run), so per-slot genes are diluted about 2x:
  - probes: 3.5 genes per run, 3.0 enacted, in 58% of runs;
  - late replies: 3.5 per run, 1.65 enacted, in 59%;
  - local timeouts: genes in 41% of runs, enacted in 14%.
- **~30% of deliveries are unscheduled:** client polls (52% of runs), Waiting Awaits, and recoveries the schedule did
  not plan (~16% of runs). The latter never interleave.
- **Start roles** stop a recovery from starting (5.9% -> 14.2% of runs), because the role's node may never run a Home
  progress log entry.

### 6.8 Why so much reads "neutral"
- The mechanisms are used, but each improves one of 6-12 conditions that must coincide, by 1.1-2x, which is invisible
  at ~4 detections per CPU-hour.
- Dead genes and uncontrolled flows dilute them further.
- Harm-based oracles leave a 10^3-10^6 gap between activation and detection.
- The `UNSEEN` group is too small to judge by.

### 6.9 Why slots go dead, and what is not under control (answers to the user's questions)
- **Slots are a fixed template per flow,** drawn when the schedule is generated, before the protocol path is known.
  The template is `FIRST`/`ACCEPT`/`COMMIT`/`APPLY`, each with its genes. A round occupies a slot by kind
  (`Schedule`/`ScheduleDirector.slotOf`).
  - A coordinator that takes the fast path never sends Accept, so its `ACCEPT` slot's genes (position, cut, probe,
    late reply, relations) are never used.
  - A crash after slot k leaves the later slots unused by design.
  - A recovery that never starts leaves all its slots unused.

  The genes should instead be bound to the rounds that actually occur (Track A1).
- **Recoveries and fetches start only through the progress log.** The director can choose a Home or Waiting run only
  when the simulation offers one, i.e. when the node's progress log has queued an entry for that transaction
  (`TestProgressLogs`; recovery is started via `HomeState` -> `MaybeRecover.maybeRecover(node, txnId, ...)`). So "begin
  this recovery at node X at position p" cannot always be enacted. Starts should be director-initiated (Track A2).
- **Unscheduled flows** (polls, Waiting Awaits, unplanned recoveries and retries) get no genes. Every flow should get
  genes when it appears (Track A3).

---

## 7. Tracks (next steps)

Each track lists its goal, inputs, deliverables, acceptance criteria and dependencies, so that it can be handed to a
subagent. Results go to `plans/tracks/<letter>-<name>.md` (one file per track, owned by its agent); the coordinator
folds summaries into this plan.

### Track A: tight control of the run (schedule v2)
**Goal.** Every protocol-relevant event of a run is a deliberate scheduled event, and every gene is used, so that the
generator's choices mean what they say.

- **A1. Genes bound to rounds as they occur.**
  - Replace the fixed slot template by a per-flow sequence of round genes, consumed in order by the rounds the flow
    actually sends: the k-th protocol round of the flow takes the k-th gene. Positions are relative to the previous
    round's actual position (or drawn as sorted positions, as now, but assigned on use).
  - A fast path then uses genes for PreAccept, Commit/Stable and Apply, with none wasted on Accept. Crash points become
    "after round k".
  - Keep keyed genes (principle 4): key by (flow, round index) and keep the round kind for diagnosis.
  - Extracted schedules (explicit waves) and the text form must keep working, or be versioned.
- **A2. Director-initiated starts.**
  - Add choices that start a recovery (or invalidation), a Waiting fetch, or a client poll at any chosen node at the
    schedule's position, by invoking the implementation's entry points directly (`MaybeRecover.maybeRecover`, or
    whatever the Home/Waiting states call) with the route known from `ProtocolModel`.
  - Do not wait for a queued progress log entry. Progress log runs remain available as scheduled events of their own
    (so that the progress log is still tested), not as the only way to start a flow.
  - Start roles then always resolve (or are void and counted).
- **A3. Every flow scheduled.**
  - Any flow that appears without genes (a retry, a recovery the schedule did not plan, a client poll, a Waiting
    Await) gets genes drawn when it first appears: a seeded draw keyed by the flow, so that it is reproducible and
    drawing nothing from other streams. Its rounds then interleave by priority like any other.
  - "Unscheduled" delivery and most of the liveness tail should disappear. The tail keeps only genuine liveness
    actions, and a run that still stalls is a finding.
- **A5. Fetches gated until dissemination** (2026-11-20, the user's suggestion). Fetches are only partly controlled.
  A planned Waiting fetch starts at a scheduled position, but only when a progress log offers it. Its rounds then run
  at network speed, and a crashed coordinator's node still serves its state. So a fetch can leak a decision whose
  Commit/Apply rounds the schedule cut or dropped. Proposal: a fetch of X is enabled only once X's decision is
  disseminated (sent, and its Commit/Apply parts done under their fates). Recovery's own fetch passes and fetches that
  coordination or execution need are not gated. Option `-schedule-fetch-gate`, measured by Inventory (leaks, stalls,
  tail fetches) before any default change.
- **A6. Directed recoveries go straight to Recover or Invalidate** (2026-11-20, the user's suggestion). `Node.recover`
  runs `PrepareRecovery`, an undirected CheckStatus round fetching Txn, route and status. The harness knows the Txn and
  FullRoute, so the director calls `Recover.recover` (most recoveries) or `Invalidate.invalidate` directly. A minority
  still goes through `PrepareRecovery` and `MaybeRecover`. The user's direction: apply A5 and A6 as defaults before
  more runs (they cut out less relevant features), then measure the stack (`bench/stack2`, held until then).
- **A7. Antithetic orderings** (2026-11-20, the user's long-standing idea; old PLAN around line 60: Kendall-tau diversity,
  sequence covering arrays). Never tested: REFACTOR_PLAN 3.7 set it aside as "diversity is not the bottleneck"
  without measurement. Related results: PCT-like bursts and order windows hurt; pairwise arrival novelty diluted;
  correlated recipient orders did not help. Cheapest test: each schedule followed by its mirror (cross-flow
  positions reflected, each flow's own order kept), against independent runs. Expected gain at most ~2x on time to
  first detection, if orders bind. `-schedule-antithetic`.
- **A4. Acceptance.**
  - `Inventory` shows ~0 unscheduled deliveries and few dead genes, and every opt-in mechanism enacted in most runs
    that draw it.
  - Controls clean, with no inconclusive runs (all 8, both modes, 2 x 120s, `-liveness-detects true`).
  - A new Fingerprint baseline; `KnownDetections`' schedule entries re-recorded or pinned.
  - Then FaultBench, directed, 8 x 600s on the hard configs and `@unseen` against `bench/base-xrec`.
  - Re-run `Contrast`/`Inventory` to see which opt-in mechanisms now pay.
- **Dependencies.** Touches `Schedule`, `ScheduleDirector`, `Mutations`, `Extraction`; conflicts with any other
  director work, so this track owns the schedule package while it runs. Do A1, A2 and A3 as separate commits, each
  measured by `Inventory`.

### Track B: protocol rules and a local conformance oracle
**Goal.** Close the 10^3-10^6 gap between activation and detection by checking, at each step, that each replica's
replies and each coordinator's decisions follow the protocol's rules, given the state the network shows. A deviation
is reported when it happens, harmful or not.
- **B1. Rules from the sources.**
  - From `protocol/imdea-accord` (pseudocode `sosp26/code/alg_normal_exec.tex`, `alg_recovery.tex`, `alg_exec.tex`;
    `proof.tex`; the Lean `Spec.lean` actions and invariants), write the local rules per handler. For example:
    - PreAccept: the vote and deps given the replica's known conflicts;
    - Accept: promise and ballot rules;
    - BeginRecovery/RecoverOK: the contents of the reply, i.e. the sets S/W/WP, rejects, accepted and committed
      reports, given the replica's state;
    - the recovery coordinator's decision cases (`HandleRecoverOK` cases, `HandlePostWaiting`);
    - the fast, medium and slow path conditions, and commit/stable;
    - waits: what a replica or recovery must wait for before replying or deciding.
  - Map each rule to the implementation's messages and local state (`ProtocolModel`, `LocalCommands`).
  - Record the known divergences (`notes/conformance-plan.md`) as permitted behaviours. A newly found divergence is a
    finding to report, not something to suppress.
  - Deliverable: `plans/tracks/B-rules.md`, a table of rule, source line, implementation site, observability and
    status.
- **B2. Oracle, incrementally.**
  - Start with BeginRecovery replies and the recovery decision, as most `TUNED` faults live in recovery, then
    PreAccept/Accept/Commit.
  - Each rule must be clean on all controls (zero false positives over ~1M runs) before it counts.
  - Measure each rule by detections per activation on `TUNED` (it may detect at activation), and the group score.
- **Honesty.** Follow the held-out integrity rules (section 4). Rules come from the paper and proofs, never from fault
  switches or `UNSEEN` descriptions. If a rule detects an `UNSEEN` fault, that is the point.
- **Dependencies.** Independent of Track A (oracles work under any director). It shares reading with Track C.

### Track C: proof-case coverage
**Goal.** Know which cases of the correctness arguments our runs reach, and at which boundaries, so that vocabulary
work targets unreached cases rather than tuning distributions.
- Enumerate the case splits of the proofs and the pseudocode:
  - recovery's cases;
  - the fast/medium/slow conditions;
  - quorum intersections at their minimum sizes (exactly one common node; the coordinator as the common node; an
    elector or non-elector);
  - the Invariants' preconditions (e.g. Inv 11-18).
- Instrument each as a branch event or a `ProtocolModel`-derived observation. Report coverage per mode (fresh, guided,
  Go-Explore), and the cases never or rarely reached.
- The coverage events may become guided-search features, judged as usual (unrewarded for `UNSEEN` sites).
- **Dependencies.** Shares reading with Track B (one agent may do both: B1 and C enumerate the same material).

### Track D: literature review, then one prototype
**Goal.** A short, structured review of techniques for exploring distributed protocol executions, judged against
what we have learned: harm needs conjunctions of 6-12 conditions, and oracles see harm late. Candidates:
- lineage-driven fault injection (Alvaro et al., SIGMOD 2015): perturb exactly what a successful decision relied on,
  e.g. a recovery's quorum replies. It fits 6.5, and our exact replay plus redraw makes sibling runs cheap;
- model-guided testing (Mocket, EuroSys 2023; SandTable, EuroSys 2024; ModelFuzz, 2024): explore a small spec
  exhaustively, then drive the implementation through abstract traces of interest. Our explicit schedules can enact
  them; the TLA+ spec is now present (`protocol/imdea-accord/tla+/AccordSpec.tla`, with `tlc` installed);
- guarantee-based randomised ordering: PCTCP and trace-aware PCT (Ozkan et al., OOPSLA 2018/2019), ByzzFuzz
  (OOPSLA 2023);
- coverage-guided fuzzing of distributed systems: Mallory (CCS 2023, Lamport-timeline coverage);
- semantics-aware model checking and state reduction: SAMC (OSDI 2014), FlyMC (EuroSys 2019);
- trace validation against a spec: CCF's "Smart Casual Verification" (NSDI 2025); Cirstea et al. These inform Track B.

Verify citations (there is no web access here; rely on what is known, and flag uncertainty). Deliverable:
`plans/tracks/D-literature.md`, with a recommendation of one prototype (likely lineage-driven fault injection) and
its measurement plan.

**Step 0 result (2026-11-19, `bench/D-step0`): NO-GO** for support-margin descent under the rule fixed in advance:
no config GO; WEAK on discard-preaccept-deps, privileged-coord-wp and the coupled privileged-skip-earlier-wait /
recover-accept-skip-wait (conditional lifts 2.8-3.8); too few good prefixes on three.

**Localised search** (added 2026-11-19, the user's suggestion; part of this track). `Scenario`'s `GraphSearch` picked
interesting, rarely visited abstract states and branched locally to depth 3. It was never measured with power, and
never ported to the schedule director; Go-Explore differed (novelty cells, one random redraw per return). Since harm
is decided at the first activation (6.5), pivots must lie before it, on near-miss prefixes, and the neighbourhood
should be enumerated (count and boundary conditions favour enumeration: cuts, pairwise orders of pending parts,
director-initiated starts, fates; depth 2-3). Measure before building: (1) pivot enrichment, P(good prefix |
selected) over the base rate, for general pivot criteria (margins at minimum, rarely reached proof cases from Track C,
conformance near-violations, `AbstractStates` interest as a reference); (2) neighbourhood completion, the fraction of
pivots from which some sibling detects, and CPU-seconds per detection against fresh runs. Go only if enrichment x
completion beats fresh runs after replay cost, by a rule fixed in advance.

**Localised search, R2 (2026-11-20): NO-GO** under the rule fixed in advance (eta 0-0.04 on every powered config).
**Caveat (the user's point):** the `PREACT` ceiling pivots came from any activated run, almost all bad prefixes, so
the idea's potential was not tested. **Next:** pivots at random points in the ancestry of *detecting* runs (uniform,
and 1/4/16/64 calls before the first activation). Measure basin width (siblings still detecting by depth), diversity
(new first-activation states rather than trivial re-detections), and amplification against fresh runs. A wide,
diverse basin at distance would make selector work worthwhile; otherwise the NO-GO is final.

**Outcome of D's generator-side prototypes (2026-11-20):** step 0, R2 and R5 all negative. D recommends closing them,
after one diagnostic (the user agreed): whether harm is set by the up-front configuration or by the early schedule.
Tools kept: `Yardstick`, `Ancestry`.

**Learned, mixed sampling distribution** (2026-11-20, the user's idea). Use the ancestry search's counterfactuals to
learn which kinds of decision induce faults, and bias the generator towards them with probability p, else sample as
now. In effect this is the cross-entropy method / adaptive importance sampling for rare events, with mixture for
robustness. It differs from the re-weighting that failed before (6.2, 6.4; `Scenario`'s over-fitting) in learning
from interventions rather than correlations (`Contrast`/`PrefixContrast`). Conditions:
- learn over protocol-level features: message kind x phase x fate x recipient role; quorum-overlap size; recovery
  start relative to the coordinator's rounds. Not over raw gene values;
- **leave one fault out**: learn from the `TUNED` faults except X, evaluate on X; `UNSEEN` is never used for learning;
- deploy as a `Meta` model drawn per run with probability p (e.g. 0.3), judged by the adoption rule.
First step: the ancestry run records each alternative's features with its outcome, for the importance table.

### Track R: behavioural coverage (2026-12-03, the user)
**Goal.** Know what behaviour our runs exercise, and what they never can, beyond the generator's own distributions.
- **Configuration and workload audit.** Every dimension a run could vary: ProtocolModifiers settings (static per JVM
  today: how to vary them, e.g. per-process arms), ProtocolConfig overrides (fast/medium paths), transaction kinds and
  shapes (blind writes, read-only, sync points, ranges, keys per transaction), topology and epochs, electorates. For
  each: explored or not, the cost of adding it, a proposed distribution (meta-randomised, tapered tails).
- **Relationships between conflicting transactions.** A catalogue of the interesting relationships, defined by the
  oracle (`ProtocolModel`): e.g. recovery of an earlier transaction after a later conflicting one is Stable; the later
  one witnessing the earlier or not; decision order; intervening transactions. How today's generator expresses each
  (anchors, first cuts, recovery starts relative to levels), their rates, and a proposed steering vocabulary as a
  distribution over relationships, per key independently in multi-key transactions.
- Proposals only; Track A implements; screened by failing-run rates. Held-out integrity as usual.

### Track E: a larger held-out evaluation set
**Goal.** Enough held-out faults (~15-30) that strategies can be judged on more than ~4 live `UNSEEN` faults.
- Sources: mutants at uninstrumented protocol decision sites (recovery, deps, waits, path conditions), and faults
  mined from Accord's history (the `bug-archaeology` skill).
- Each candidate is checked to be detectable in scope by some means (e.g. a hand-written schedule, a long `Scenario`
  run, or the clocked burn test). Equivalent and unreachable mutants are excluded.
- **Isolation.** Create it in its own worktree or branch, with fault switches named opaquely. Give other tracks only
  a FaultBench group (`@heldout2`) to run. Its descriptions and sites are not to be read by Tracks A-D.
- **Dependencies.** None. It is needed before any adoption decision that claims generality.

### Track F: measurement (coordinator, small)
- **Done (2026-11-18):** `bench/stack1-slowscatter` read and recorded (section 2, 6.6; `plans/tracks/F-measurement.md`);
  slow replies and scatter adopted (`8e2a2167`); `bench/base2-quick` and `bench/base2-controls` run to complete the
  new baseline.
- Build the good-prefix yardstick (6.5): per CPU-second, the rate of runs reaching k of each fault's good-prefix
  conditions. Evaluation only.
- Keep the stacked-run practice: after Track A lands, one large run of the new defaults.

### Order and parallelism
- In parallel: **A** (one agent, owns the schedule package), **B+C** (one agent; or two sharing B1/C's
  enumeration), **D** (one agent, reading only), **E** (one agent, isolated).
- **F** is the coordinator's.
- Benchmarks are serialised by the coordinator (CPU, section 4).

---

## 8. Coordination and handover

**After a VM restart:** follow `directedburn/RESUME.md`. It was used on 2026-11-19 at 17:40; `setup.sh` restored
`~/.gradle` from its backup, and the Fingerprints and `BurnTest -s 1` were unchanged.

- **Coordinator** (the main context):
  - owns this plan, the branch, Fingerprint baselines, `KnownDetections` and the benchmark queue;
  - merges each track's commits after checking Fingerprint (or recording a new baseline) and the three tests.
- **Subagents:**
  - work in their own worktree (`../wt-<track>`), with their own `/tmp/cp-wt-<track>.txt`;
  - commit to a branch `track-<letter>`, and keep their notes in `plans/tracks/`;
  - follow sections 1 and 4 (principles, held-out integrity, build pitfalls);
  - request benchmark runs from the coordinator rather than starting long runs themselves (short checks of up to ~5
    CPU-minutes on one core are fine).
- **Where state lives** (from 2026-11-19). Only `cage-accord` is host-mounted; the rest of `/home/agent/projects`,
  `/tmp`, `~/.pi` and `~/.gradle` are container-local. Durable state is therefore in `cage-accord/directedburn/`
  (git-excluded):
  - `agents/`: briefs (`briefs/common.md` + one per track), `launch.sh <track>`, `resume.sh <track> <message>`
    (continues the latest session by file), `status.sh`, `sessions/<track>/*.jsonl`, `logs/`, and a snapshot of the
    coordinator's own session (`coordinator/`);
  - `bench/`: all benchmark results and launch scripts;
  - `worktrees/wt-<track>`: the agents' git worktrees (branches `track-<track>`);
  - `heldout2/`: Track E's isolated notes;
  - `classpath/cp-main.txt`, and `setup.sh`, which after a restart recreates the old paths as aliases
    (`/home/agent/projects/{agents,bench,heldout2,wt-*}`), repairs the worktrees and regenerates `/tmp/cp-*.txt`.
    The `~/.gradle` caches are not covered: they must be restored by the container's provisioning.
- **Context policy** (2026-11-19, the user's request): keep each agent's session context below 40-50% of the window
  (1M tokens). `agents/context.sh` reports it. `resume.sh` refuses above 35%; `fresh.sh <track> <message>` then starts
  a new session with `briefs/common.md` and `briefs/<track>-continue.md`, which points the agent at its notes.
  `agents/watchdog.sh` (background, every 2 minutes) stops a running session at 48% and restarts it fresh. The notes
  are the agents' memory, so agents keep them current and keep command output small (common brief, "Keep your context
  light"). The one classifier refusal after a fresh start came at 59% context.
- **How subagents run:** each is a non-interactive `pi -p` session launched by the coordinator. An agent that needs
  a benchmark or a decision writes the request under "Requests" in its track notes, commits, and ends its session
  with a summary. The coordinator runs it and resumes the session.
- **Callbacks (2026-11-24): subagents and queues wake the coordinator,** via the general-purpose skill
  **`session-inbox`** (`directedburn/skills/session-inbox/`: `SKILL.md`, `scripts/inbox.sh`, `extension/inbox.ts`).
  The coordinator only sees events while its own turn runs `events.sh`; between turns nothing would otherwise prompt
  it (queues finished overnight and the machine idled until the user asked).
  - The inbox is `agents/inbox/` (the main tree's `.pi-inbox` links to it; git-excluded). `agents/notify.sh <source>
    <text>` (a wrapper of `inbox.sh notify`) drops one event.
  - Producers: `agents/run-agent.sh` wraps every agent session (`launch.sh`, `fresh.sh` and `resume.sh` start agents
    through it, so the pid file holds the wrapper) and notifies when the session ends; `watchdog.sh` notifies when it
    restarts one; **queue scripts end with `$AG/notify.sh queue<N> "done: <summary>"`** (and may notify at gates).
  - Consumers: `events.sh` prints and archives inbox events (to `inbox/delivered/`) and returns as soon as one
    arrives. Between turns the skill's extension (registered in `~/.pi/agent/settings.json` "extensions" by
    `inbox.sh install`; `setup.sh` re-does it) wakes the idle interactive coordinator session with the pending events.
    It is inactive in subagents and in sessions without an inbox. After a restart or a registration change the
    coordinator's session must be reloaded (`/reload`).
- **Billing:** agent sessions are billed to the Floodgate project token (skill `floodgate-subagent`,
  `~/.pi/agent/skills/floodgate-subagent/SKILL.md`; the session must be launched with `cpi --floodgate <profile>`).
  `launch.sh`, `fresh.sh` and `resume.sh` source `agents/floodgate.sh`: it runs the skill's `subagent.sh check` and
  refuses to launch unless it exits 0 (`ALLOW_PERSONAL=1` overrides, only with the user's agreement), marks agents as
  depth-1 subagents (so they cannot spawn their own), and adds the session-affinity extension. One-shot helpers (recon,
  summaries, reviews) may use the skill's `subagent.sh run`/`parallel` directly; long-running tracks use the scripts.
- **Models:** sessions run on anthropic `claude-opus-5-5` unless `agents/briefs/<track>.model` says otherwise (E and U:
  `google gemini-4-argon`, since 2026-11-20, after classifier refusals judged false positives by the user).
- **Tracks:** A (`worktrees/wt-A`, branch `track-A`), B+C (`wt-BC`, `track-BC`), D (`wt-D`, `track-D`); E paused
  (the user's decision: the API's safety classifier refused its work, deliberately introducing protocol bugs, very
  likely a false positive; branch `track-E` only, at `f4510b8b`, unverified work in progress; no worktree). Until it
  resumes, generality claims rest on the ~4 live `UNSEEN` faults. Other tracks must not read the `track-E` branch or `heldout2/`,
  nor search the main tree recursively (it contains `directedburn/`).
- **Other worktrees:** `../cage-accord-pmk` (uncommitted experiments, saved as
  `directedburn/bench/pmk-worktree-uncommitted.diff`); `../cage-accord-depth` (branch `directed-depth`: `OrderDepth`,
  not merged). Both are container-local, and expendable.
- **Bench artefacts referenced here:**
  - `bench/minimal/*.minimal.schedule` (minimal schedules of the known reproducers);
  - `bench/contrast*`, `bench/split*`, `bench/prefix*`, `bench/ge*`;
  - `bench/stack1-slowscatter` + `bench/base2-quick` + `bench/base2-controls` (the directed baseline "base2", before
    A1/A2); `bench/base-xrec` (the previous one);
  - `bench/depth-analysis.md`, `bench/pmk-analysis.md`.

---

## 9. Parked, and open questions

- **Go-Explore:** resume after Track A (cells will mean more when everything is scheduled) and with the yardstick
  (Track F). Candidate cells: pair states at each node by role, votes per round, interest-weighted selection.
- **Epochs (stage 5) for the schedule director:** topology flows (notify, sync, bootstrap) as scheduled flows. It
  should reuse Track A's machinery. `Scenario`'s epoch work, `TopologySteps`, `-epoch-orders` and
  `MaxConflictOracle` are described in [P §9]. No `EPOCH` fault has been detected.
- **Intra-node interleaving** (privileged-multi-key, replica-execution): local command-store tasks as schedulable
  events; needs a general yield-point hook in `DirectedSimulation.drainReady` [P §4].
- **Scope:** 3 transactions and 2 keys may be needed by some held-out faults. Measure on Track E's set.
- **Smaller items:**
  - cap lineage growth from nested crossovers;
  - merge or retire `directed-depth`;
  - throughput (~1,000 runs/s directed);
  - unexplained: discard-preaccept-deps' and the quick faults' slowdown under Go-Explore beyond the share of returns.
- **Backlog (the user, 2026-11-25): forcing a higher timestamp for PreAccept** (`pairTimestampChance`, built, 0 by default;
  A's screen `bench/A-pairts/`: at 0.25/0.5 fewer fast and medium paths, C-rr-3a up 21-33%, both orders and Q6 flat).
  The user is surprised it shows no value: discuss and tune once the model is stable (e.g. where it is applied, which
  replicas, and measured on detection rather than path mixes).
- **Backlog: TxnId skew** (`txnIdSkewWeights`, built off at track-A `f9d438da`: per-run scale 0/100/250/600, per-node
  offset on issued timestamps, like coordinators' clock skew). It inverts TxnId order against send order (up to 31%
  of pairs) but moved no path or exploration measure. Kept off as the realistic clock feature, with the PreAccept
  timestamp item above.
- **Open questions:**
  - Should node faults be crash-stop only? Should recoveries compete with live coordinators more often?
  - Which cut distribution: thresholds or uniform? (Track C's boundary coverage can answer.)
  - What should "everything scheduled" mean for client behaviour? (Track A3.)
