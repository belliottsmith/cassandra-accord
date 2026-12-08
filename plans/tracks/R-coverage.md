# Track R: behavioural coverage (configuration, workload, relationships between conflicting transactions)

Owner: Track R (`worktrees/wt-R`, branch `track-R3` from `directed-burntest` 97768a76). Task: PLAN section 7 "Track R:
behavioural coverage" and section 2 "Update 2026-12-03 16:30". Proposals only; Track A implements. Measurement
switch: `QuorumAudit -Dr.replyBranches=true` also prints the replicas' BeginRecovery reply branches (`RECOVER_REPLY_*`,
`RECOVER_AWAIT_REPLY_*`; output only, Fingerprints unaffected). Bench `bench/R-coverage/` (QuorumAudit, control, 300
runs warm-up 100, `-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`; `qa-k{1,2}.txt` at the benchmarks' `-ops 1-2`,
`qa-ops4-15-k{1,2}.txt` without `-ops` (4-15 operations, as A's screens)).

## Status
- 2026-12-08, session 15: the merge of 58ea04bf was reverted (FeatureCoverageTest: UNACCOUNTED S.bank, S.bankAudits,
  S.bankBlind, S.transferKeys; PLAN section 4: a new option needs a coverage claim and a glossary entry in the same
  commit). track-R3 reset to directed-burntest 6d5de3e6, my three commits cherry-picked (31b00f9e, 2a0d1584,
  dd8a055d), then **d3c334cd**: the claims (items `bank`, `bank-final-audit`: six claims COVERED), the glossary
  entry `bank`, and **F.6 (1) the final audit** (`-bank-final-audit true`, off). Gates: the 13 classes of
  `F-gates-main.sh` plus BankOracleTest pass; `BurnTest -s 1` unchanged; Fingerprints Scenario/schedule/known-schedule
  identical, **features 7e25aaeb415875ef** (new items only; was 3012606ce0482dce). Smoke F.8; request R-bank2 below.
- 2026-12-08, session 14: **checkpoint (Part F, the bank workload).** Branch track-R3 reset to directed-burntest
  80bb83c3. Built test-side behind `-bank` (off by default) at **58ea04bf**: Fingerprints identical (Scenario
  3b97ed3b913d544d, schedule 0e94702cd5b4de5b, known-schedule 3cf0678e96851ea3, features df5d89b621b8416c), the three
  tests pass, `BurnTest -s 1` 956/0/41/2/1. Control check (F.7): **clean** on both directors at keys 2-4 (0 failures in
  588k runs, 0.5 CPU-h). A VM restart cut the session once; the schedule arm was rerun. Next: F.6 (1) final audit,
  then a TUNED sense check (Requests).
- 2026-12-03, session 9: **checkpoint.** Parts A and B written from the code and four short QuorumAudit runs plus one
  Inventory check (about 4 CPU-minutes in all). Next: the relationship census (B.4), as a measurement tool, then its
  run as a Request.
- Held-out sighting: while listing `FaultBench`'s `-keys` options I saw that one `h2-*` config's options line sets
  `-keys 2` (its name and that option only). Not used; recorded here.

- 2026-12-03, session 9 (cont.): **the coordinator asked for the relationship census (B.4) as a measurement tool**
  (achieved B1-B10 per run and per key, from the oracle; off by default; Fingerprints identical), and the ~1 CPU-hour
  run as a Request at a pinned commit (benchmark settings and `-ops 2-4`; arm M from `bench/A-r51/m.params` on TJ if
  cheap). **Not started: this session's context was too long; a fresh session builds it from the design below.**
- **Census design (for the next session):** a tool `RelationCensus` (pattern of `RarePanel`/`QuorumAudit`: control
  configs, `-runs`/`-seconds`, `-arms`, matched seeds; prints per relation per key: instances, runs with one, per run
  with Wilson 95%, per CPU-hour). Hook: a `DirectedNetwork.Listener` beside `ProtocolModel`, at each delivered
  BeginRecovery reply of a recovery R of X (ballot > 0) and each other transaction Y sharing a key k with X: classify
  from the oracle at the replicas of R's quorum Q (replies heard before R's next round; as QuorumAudit's Q):
  order (X = E if t0(X) < t0(Y), else L); Y's phase per replica of Q (ProtocolModel phases: none / PA / AC / CM-stable /
  applied / invalidated) and how many of Q know Y's decision (none / some / all); witnessing from the deps in Y's
  replies (PreAcceptOk/AcceptOk/Commit deps contain X) or `Roles.witness`; E's accepted executeAt vs t0(L) (B8).
  Map: B1 Y=L stable, not witnessing; B2 Y=L stable, witnessing; B3 Y=L accepted ts>t0, not witnessing; B4 Y=E
  accepted ts'>t0(X) (with / without dep); B5 Y=E stable or invalidated; B6 privileged (fast path of Y) and Y's
  coordinator's deps lack X; B7 a recovery of Y in flight with X undecided at its Q; B8 inversion; B9 a third Z on k
  with E<Z<L, L witnessing Z, Z witnessing E, L not E; B10 per multi-key X: the set of distinct relations over its keys
  (counted as "mixed" when >= 2). Count once per (R, Y, k); cross-check against the replicas' branch events
  (`-Dr.replyBranches`). Keep it a separate tool (no director change), so Scenario/schedule Fingerprints are untouched.
- **Request (to write once built):** from a clean worktree of the census commit, `RelationCensus -configs @control
  -seconds 900` per arm: (a) benchmark settings `-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`;
  (b) the same with `-ops 2-4`; (c) keys 2 of each; (d) arm M (`bench/A-r51/m.params`) on TJ at (a), if its config
  runs under the tool. About 4 x 15 CPU-minutes = 1 CPU-hour.

- 2026-12-03, session 10: **checkpoint. `RelationCensus` built (b34b8e6c)**, measurement only, Fingerprints identical
  (Scenario 3b97ed3b913d544d, schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d, features d40cca4b04d9eb60;
  a new class only, so the three tests and `BurnTest -s 1` were not rerun). Smoke checks below (about 4 CPU-minutes).
  **Request pinned** (below, `bench/R-census/census.sh`). Next: read the Request's `census.txt`; then propose the
  relation gene's first categories from the gaps it shows (B.4).

- 2026-12-04, session 11: **checkpoint. Part C written: the relation gene's first categories** from queue 62's
  census and a corrected 5-CPU-minute recheck (0ba73599: conflicting pairs only, and an INF split for recoveries that
  must infer X's fast path; queue 62's B1/B3/B9 rows were inflated 4-5x by read-read pairs). Fast-forwarded to
  directed-burntest cab6428a first. Next: A builds C.4 (heads H, anchor points, partner P) behind an option; I can
  extend RelationCensus for C.6's requested-vs-achieved check once the director records the genes; fix B6's deps gap.
- 2026-12-04, session 12: **checkpoint. A's Request (b) prepared.** Fast-forwarded to directed-burntest b1daab91
  (R55). `RelationCensus` extended with requested vs achieved (4f0878dc; Fingerprints identical; KnownDetections,
  DirectedHarness, DirectedBurnTest pass). Preliminary (6 CPU-minutes): **the gene achieves its relations at about
  the base rate** (LATE_BLIND_DECIDED 0.7-1.0%, LATE_BLIND_ACCEPTED 4%, EARLY_ABOVE_DEP 7.4% of non-void requests;
  per-run gains +6% to +67%): Part D, with the diagnosis (blindness needs a cross-flow hold; R's start where X is
  known; anchor reach; partner by TxnId order). Request R-relcheck pinned (below). Next: read `relcheck.txt`; review
  A's next compilation (the hold) with the same check.
- 2026-12-05, session 13: **checkpoint. Part E: A's relation gene scored (R57-R60).** Fast-forwarded to 20e29be0.
  Census 1664e683 (names L's remaining states, e.g. invalidated; achieved given the preconditions; Fingerprints
  identical, features adcc8aa258e5375a). Verdict: per-request marks fail (best 17.5%; ceiling: preconditions hold
  in 32-74%, and given them 14-34% achieved), so revise them to diagnostics; **the LATE values justify the screen**
  (B1 4.6x per run, 8.9x at inferring R; B3 1.9x / 3.1x); EARLY_ABOVE_DEP is null (B4a 0.92x), retarget it to E's
  Commit (E.5: PreAccept deps are bounded by t0(E), X enters E's deps only at Commit). Spill-over favourable (C-rr-3a
  1.43x, B6 2.2x, B9 1.54x). R59's MRC arm was lost to my grep -A600 (use -A3000).

## Census (b34b8e6c): what it counts, and smoke checks
- Usage: `RelationCensus [-configs @control] [-runs N | -seconds S] [-seed s] [-arms "name=params[;overrides]|..."]
  [shared options]` (shared default the benchmarks'). Matched seeds, arms interleaved; `-seconds` stops each arm
  separately. Output on stdout with the runs' logs: `grep -A300 'RELATION-CENSUS final'`.
- Hook: a `DirectedNetwork.Listener` added in `Result.onAttach`. R = (X, ballot, coordinator) from BeginRecovery
  sends; a replica's state is read from its store owning X's key k when it sends RecoverOk (status, executeAt, deps
  at k from `partialDeps().keyDeps.participants(t)`); Q = RecoverOk delivered before R's coordinator sends
  Accept/NotAccept/Commit/Apply of X at that ballot or a higher BeginRecovery (else run end), plus the coordinator
  (state read at the first delivered reply; no BeginRecovery is self-addressed: diagnostic row 0). Rows once per
  (R, Y, k); predicates independent; unlabelled rows are the remaining states.
- Changes from the design: B4a counts E accepted **or committed-not-stable** with L in its deps (the replicas'
  WAIT_UNSTABLE_DEP rule tests ACCEPTED or COMMITTED); B5s is E stable..applied, committed-not-stable its own row.
  With accepted only, B4a was 4 per 200 runs against WAIT_UNSTABLE_DEP 530 (ops 4-15); with committed, 682.
- **Correction to A.1/B.1:** `@control` (RarePanel's and this tool's) is every CONTROL-group config, including
  privileged ones (e.g. `privileged-multi-key-fixed`, `-keys 2`), so privileged branches and B6 are nonzero there
  (ops 4-15: WAIT_PRIVILEGED 1907 per 200 runs). A.1's "never privileged" holds for the single config `control`.
- Smoke (`@control`, ops 1-2 keys 1, 300 runs; ops 2-4, 300): recoveries with Q in 84% / 99% of runs; pairs (R,Y,k)
  in 41-43% / 92%; B1 (both variants) 2 / 79 instances, B3 1 / 43, B4a 14 / 100, B7 100 / -; B9 0 at ops 1-2 (needs
  three transactions). Arm M (TJ + laws) runs under the tool. ops 4-15 (200 runs): every category in 47-96% of runs,
  except B4a 67%, B10 "differ" 12% (keys 1) / 92% (keys 2). Runs/s: 172 (ops 1-2), 109 (ops 2-4), 34 (ops 4-15).

## Decisions
- Census classification reads the replicas' local command state (more exact than ProtocolModel's message phases);
  the RECOVER_REPLY_* branches are only a rough cross-check (counted per reply and visited transaction, and the
  replica's rule visits only some of them, stopping at the first reject).
- "Explored" means: varied across runs of the benchmarks (`ParallelBench` DEFAULT_OPTIONS `-keys 1 -ops 1-2 -rf
  5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`, config-specific options added) or of A's screens (control, ops 4-15).
- Relationships are between an earlier transaction E and a later conflicting L (TxnId order), seen at the replicas of a
  recovery's quorum Q, in the terms of the recovery rule (Track C's cases C-rr-*, C-rec-*), so that the oracle
  (`ProtocolModel` phases + `Roles.witness`/`voted` + deps in the replies) can classify them, not the generator's genes.

## Part A. Configuration and workload audit

### A.1 What a run varies today (where)
- **Per run, in `BurnTestBase.burn` (`setUnsafe` on the non-final modifiers):** `dataStoreDetectsFutureReads`
  (coin), `fastReadExecution` / `fastWriteExecution` (uniform over the permitted values), `coordinatorBacklogExecution`
  (uniform), `replicaExecution` (uniform, unless the ProtocolConfig pins it), `markStaleIfCannotExecute` (random kind
  subset, in `randomTxnIdGenerator`); `recoverReads` forced true.
- **Per run, fast and medium paths (`randomTxnIdGenerator`):** a permitted set, then each TxnId picks uniformly. Two
  quirks (shared with plain BurnTest, so changing them changes `BurnTest -s 1`): `switch (random.nextInt(0, 2))` never
  takes case 2 (both privileged variants together); medium paths `nextInt(1, values.length)` never permits all of them.
- **Per configuration (`FaultBench`'s ProtocolConfig):** **control = `safe()`: fastPaths Unoptimised only,
  replicaExecution NONE.** So every control run, every screen of A's (control), and the failing-run rates on controls
  never use a privileged fast path: the privileged reply branches (`RECOVER_REPLY_COORD_REJECTS`, `_COORD_DEP`,
  `_SELF_COORD_*`, `_WAIT_PRIVILEGED`) are 0 in all four audit runs below. Faults' configs pick their own paths.
- **Per process (JVM-final, `static final` from `Configure`):** everything else (list in A.2). FaultBench's static
  initialiser sets `filterDuplicateDependenciesFromAcceptReply=false` for all configurations; `permitAsyncTasks=false`
  (BurnTestBase). Nothing else is ever varied.
- **Workload (`Genome`, `Scenario.requests`):** kinds Write and Read only (a write reads its keys at 0.75, else its
  read keys are empty: A is turning this into real blind writes); keys per transaction 1-2 (`pickKeys`: `1 +
  nextInt(min(2, keyCount))`), over a domain of `-keys` keys (benchmarks 1: every transaction on one key, one shard);
  operations `-ops 1-2` in the benchmarks (**at most two transactions per run; 45% of runs have two**: Inventory 200
  runs, 90 with 2+), 4-15 without `-ops`. No EphemeralRead, no sync points (`RECOVER_REPLY_*_SYNC_POINT` 0), no range
  transactions, no epoch-spanning transactions unless `-epoch-changes`.
- **Topology (`DirectedBurn`):** rf from `-rf` (benchmarks 5,5,5,7), nodes rf..rf+2, shards uniform in
  [max(n+1, rf), 3n); electorates shrunk per shard at 0.7 (`-electorates`) or by the schedule's genes; epoch changes off
  in the benchmarks (`-epoch-changes`, `-second-epoch` exist; FaultBench uses them in two places).

### A.2 Dimensions, explored or not, cost, proposed distribution
| Dimension | Today | Cost to vary | Proposed (meta-randomised per trial/run, tapered) |
|---|---|---|---|
| Fast paths (Unoptimised / privileged with / without deps) | per config; control never privileged | none (ProtocolConfig per run) | control: per run {U} 0.4, {U,PwD} 0.2, {U,PwoD} 0.2, all 0.2; per txn uniform over the set; fix the `nextInt(0,2)` quirk behind a flag |
| Medium paths | per run random subset (never all) | none | as today, plus "all" reachable |
| `abandonFastPath`, `permitFastQuorumMediumPath`, `defaultMediumPath`, `UNIQUE_TIMESTAMP_ON_CONFLICT`, `sendStableMessages`, `sendMinimal`, `dependencyElision`, `cleanCfkBefore`, `informOfDurability`, `transitiveDependenciesAreVisible`, `recoverPartialAcceptPhaseIfNoFastPath`, `syncPointsTrackUnstableMediumPathDependencies`, `recoveryAwaitsSupersedingSyncPoints`, `permitCoordinatorLocalExecution`, `permitLocalDelivery`, `visitMaybePruned`, `filterDuplicateDependenciesFromAcceptReply` | never (JVM-final) | per process: ParallelBench already starts one JVM per trial (`ProcessBuilder`), so a `-Daccord.modifiers=<seed>` (or explicit list) applied by a static initialiser before first use costs nothing per run | per trial: each modifier at its default with 0.7, else uniform over the other values; a config may pin modifiers it needs (as FaultBench pins filterDuplicate today); the drawn vector is printed in the trial's results and its reproducer |
| `fastRead/WriteExecution`, `coordinatorBacklogExecution`, `dataStoreDetectsFutureReads`, `replicaExecution`, markStale kinds | per run, uniform | none | keep; make the weights named parameters so they can be tapered |
| Transaction kinds | Write (75% reading) / Read | small (Scenario builds Txn) | Write 0.45 (of which blind 0.25), Read 0.35, EphemeralRead 0.1, sync point 0.1 (once the oracle and director handle them; ExclusiveSyncPoint first: it exercises `_SYNC_POINT` reply branches, 0 today) |
| Ranges | never | medium (range txns need range keys, directors' key logic) | later: 0.1 of transactions, one range covering 1-2 keys |
| Keys per transaction | 1-2 (benchmarks: domain of 1 key) | none | domain `keys` 1 0.4 / 2 0.35 / 3 0.25; keys per txn 1 0.6 / 2 0.3 / 3 0.1 |
| Transactions per run | benchmarks 1-2 | none (`-ops`, `-ops-weights`) | 2 0.4 / 3 0.3 / 4 0.2 / 5-8 0.1 (three are needed for any intervening transaction, B.2 B9; F's queue 59 tests 1-4) |
| rf, nodes, shards | rf 5/7 | none | F's R48 note: rf 3 0.05 / 5 0.3 / 6 0.05 / 7 0.4 / 9 0.2 (or 5/7/9) |
| Electorates | 0.7 shrink chance | none | keep; add per-shard size uniform in [min, n] already; tapered towards the minimum (boundary cases C-np-1b) |
| Epochs | off in benchmarks | small (exists) | 0.1 of runs with one change (kinds uniform), tapered |

Expected value order: (1) **privileged fast paths on controls** (a whole protocol path absent from every control
screen); (2) **three or more transactions** (relationships with intervening transactions are impossible at `-ops
1-2`); (3) per-process modifier vectors (cheap; largest untouched space); (4) kinds (blind writes in progress, then
sync points); (5) keys per transaction at 3 and range transactions.

## Part B. Relationships between conflicting transactions

### B.1 Rates of the replicas' recovery-relevant classes today (protocol branch events, per run; control)
Counts are per (BeginRecovery reply, conflicting transaction visited), so several per recovery.
| Branch (Track C case) | relation at a replica of Q | ops 1-2 k1 | k2 | ops 4-15 k1 | k2 |
|---|---|---|---|---|---|
| `REJECT_LATER_NOT_WITNESSING` (C-rr-3b/3c) | later L committed/stable or accepted beyond t0, not witnessing E | 0.067 | 0.13 | 2.7 | 2.7 |
| `REJECT_EARLIER_NOT_WITNESSING` (C-rr-3a) | earlier E' committed with ts > t0, no dep | 0 | 0 | 1.1 | 1.4 |
| `WAIT_UNSTABLE_DEP` (C-rr-4a) | earlier accepted, ts' > t0, with dep | 0.06 | 0.04 | 2.9 | 3.3 |
| `WAIT_ACCEPTED` (C-rr-4b) | earlier accepted, no dep / unknown | 0.06 | 0.16 | 6.9 | 7.5 |
| `NO_WAIT_STABLE` / `_INVALIDATED` (C-rr-5) | earlier stable / invalidated | 0.03 / 0.13 | 0.14 / 0.17 | 7.4 / 15 | 8.5 / 16 |
| `COORD_REJECTS`, `COORD_DEP`, `SELF_COORD_*`, `WAIT_PRIVILEGED` (C-rr-6) | later L pre-accepted by a privileged coordinator | 0 | 0 | 0 | 0 |
| `*_SYNC_POINT` | sync points | 0 | 0 | 0 | 0 |
| `RECOVER_AWAIT_REPLY_WITNESSED` / `_REJECT`; `RECOVER_AWAITED_ACCEPT` / `_REJECT` (C-rec-8a/8b) | the awaited transaction decides | 0.007 / 0; 0.007 / 0 | 0.03 / 0; 0.01 / 0 | 0.29 / 0.02; 0.15 / 0.003 | 0.37 / 0.007; 0.15 / 0 |
Reading: at the benchmarks' `-ops 1-2` every relationship is 40-100x rarer than at 4-15 operations (most runs have one
transaction); C-rr-6 is unreachable on controls (no privileged paths); the awaited-reject (C-rec-8b) is about 1 in
300 runs even at 4-15.

### B.2 The catalogue (each defined on what the oracle sees; E < L by TxnId, sharing key k)
- **B1 L Stable before E's recovery, L not witnessing E** (the user's example): some replica of Q has L committed/stable
  at executeAt > t0(E) without E in deps ⇒ E cannot have been fast-committed (C-rr-3b). Variants by how many of Q know
  L's decision: one / all.
- **B2 L Stable witnessing E**: no constraint from L; the recovery proceeds on E's own votes. (No branch event:
  needs the oracle's deps.)
- **B3 L accepted (slow, ts > t0) not witnessing E** (C-rr-3c), before L is stable.
- **B4 recovery of L while an earlier E is accepted at ts' > t0(L)**: with E's deps holding L (C-rr-4a) or not
  (C-rr-4b) ⇒ L's recovery waits for E; then E decides superseding or not (C-rec-8a/8b).
- **B5 earlier E stable / invalidated at Q** (C-rr-5): the base case.
- **B6 L pre-accepted by its privileged coordinator whose deps lack E** (C-rr-6; needs privileged paths).
- **B7 crossed recoveries**: E's recovery and L's recovery concurrent, each seeing the other undecided (the waits'
  mutual case).
- **B8 decision order against TxnId order**: L decided (executeAt) before E is; E's executeAt above t0(L) (E on the
  slow path past L), the inversion behind B4.
- **B9 intervening M (E < M < L)**: L witnesses M, M witnesses E, L does not witness E directly (transitive deps;
  `transitiveDependenciesAreVisible`); or M decided between E and L. Needs three transactions on k.
- **B10 per key differently** (multi-key E or L): a different one of B1-B9 on each key/shard, e.g. B1 on k1 and B4 on
  k2, or a decision that reaches only part of one shard (C-rr-4a's mechanism, C-coverage.md).

### B.3 How the generator expresses them today
- **Anchors (one per flow, on one other transaction's round and level):** a recovery of X starts at X's own
  PA/AC/CM/AP levels (`RECOVERY_ANCHORS`); at 0.1 on another transaction's *recovery* rounds (`OTHER_ANCHORS`); on
  another transaction Y's *coordinator* rounds (`OTHER_COORD_ANCHORS`: Y/PA sent, delivered ONE/QUORUM, replies
  QUORUM; Y/AC ONE) **only at `anchorOtherCoordChance` = 0 by default (off)**, and with **no point at Y's Commit or
  Stable**. A coordinator Y starts at X's PA levels, CM ONE or X's end (`COORDINATOR_ANCHORS`).
- **First cuts and heads:** Y's PreAccept cut ranked relative to X's voters (`anchorHeads`, the dissent arrangement,
  neither-heads) decides whether Y's quorum witnesses X; the suspect feature (FALSE_SUSPECT) arranges Y's dissent.
- **What is missing:** (i) the TxnId order of the anchored pair is not a gene (the anchor names "X", the other
  transaction sharing a key, whichever is earlier); (ii) no anchor on the other transaction's decision reaching part of
  Q (B1, B3); (iii) witnessing is arranged only for X's PreAccept at Y's electors, not for decided deps (B2 vs B1);
  (iv) one anchor per flow, so no per-key relationship (B10); (v) no intervening transactions (B9: also impossible at
  ops 1-2); (vi) crossed recoveries (B7) arise only by chance (`-schedule-cross-recoveries` exists, unmeasured here).

### B.4 Proposed steering vocabulary (general; per key)
- **Relation gene** per (recovery R of a transaction X, key k of X shared with another planned transaction Y): a
  category drawn from `relationWeights` over {NONE (as today), B1, B2, B3, B4, B5-as-base, B7, B9}, each drawn
  independently per key (B10 comes free), meta-randomised per run (Dirichlet-like weights; NONE at 0.5 at first).
  Each category compiles into existing mechanisms, not new rules:
  - the **pair's order**: X is E or L as the category requires (choose Y earlier or later; TxnIdSkew if needed);
  - R's **anchor** on Y's round: extend `OTHER_COORD_ANCHORS` with Y/AC delivered QUORUM, Y/CM delivered ONE, QUORUM_1,
    ALL (B1: Y/CM; B3: Y/AC; B4: Y/AC with X later);
  - **witnessing** by Y's cut head (B1/B3: Y's PreAccept quorum excludes X's voters, as `anchorHeads` does for the
    dissent; B2: includes them);
  - **spread at Q**: R's BeginRecovery cut ranked so that one / all of Y's decided replicas are in Q (a role in the
    knowledge-relative cuts of R-review 3.1);
  - B9: a third transaction M given the bridge role (M's cut witnesses E, L's cut witnesses M but not E's voters).
- **Measured, not assumed:** a relationship census (measurement tool, next step) classifies each recovery's Q per
  key with the oracle (ProtocolModel phases, `Roles.witness`/`voted`, deps from the replies) into B1-B9, so a screen
  compares requested against achieved per category, and reports the rates of B.1 by arm.
- Screens (failing-run rates, as the user asks): the relation gene at NONE 0.5 vs off, on controls with privileged paths
  (A.2 row 1) and ops 2-4; marks: each category achieved in >= 50% of its requests; guards as A's usual.

## Part C. The relation gene: first categories (proposal, 2026-12-04, session 11)

### C.1 What the census shows
Sources: queue 62 (`bench/R-census/census.txt`, b34b8e6c, 6 arms x 600 s) and, after a correction, `bench/R-census2/
infer2.txt` (0ba73599, `@control`, 75 s per arm: ops 1-4 26,418 runs, ops 2-4 22,610; ~5 CPU-minutes).
- **Correction (0ba73599):** b34b8e6c counted read-read pairs (they never conflict: 29% of runs at ops 1-4 have one at
  a recovery's Q) as "not witnessing". Queue 62's B1, B3, B9 rows are inflated about 4-5x (ops 1-4: B1 0.187 -> 0.035
  per run); its other rows, and its arm comparisons, stand: **TJ and M are alike on every row** (the crash laws move
  no relation); TJ has 12% fewer recoveries than `a`, and more B1 per run (+40%, inflated alike).
- The tool also counts every row again for the recoveries that must **infer** X's fast path (X at most pre-accepted at
  all of Q; INF below): there no accepted or decided X settles the recovery, so the relations decide its outcome.
  At ops 1-4 they are 1.12 of 2.96 recoveries per run, in 68% of runs.

Per run at ops 1-4 (all recoveries / INF), and the share of its INF potential (the conflicting pairs of its
orientation at INF recoveries: X = E 0.745 per run, X = L 0.96):
| relation (Track C case) | all: per run, % runs | INF: per run, % runs | share of INF potential |
|---|---|---|---|
| B1 L decided at Q_k, not witnessing E (C-rr-3b) | 0.035, <=2.7% | 0.010, <=0.9% | **1.3%** (8% of "L decided at Q") |
| B2 L decided, witnessing E | 0.71, 29% | 0.115, 8.4% | 15% |
| B3 L accepted above t0(E), not witnessing, undecided (C-rr-3c) | 0.058, 4.6% | 0.021, 1.8% | **2.8%** (21% of L accepted) |
| L at most pre-accepted / unknown at Q_k | - | 0.32 / 0.087 | 42% / 12% |
| B4a E accepted/committed above t0(L), deps hold L (C-rr-4a) | 0.22, 14% | 0.063, 4.5% | 6.5% |
| B4b E accepted above t0(L), deps lack L (C-rr-4b) | 0.45, 25% | 0.16, 11% | 16% |
| E committed (unstable) above t0(L), deps lack L (C-rr-3a) | 0.024, 1.8% | 0.009, 0.8% | **0.9%** |
| B5 E stable / invalidated (C-rr-5) | 0.59 / 0.50 | 0.12 / 0.14 | 13% / 15% |
| B6 L privileged, coordinator's deps lack E (C-rr-6) | 0.020, 1.4% | 0.006, 0.5% | (privileged controls only; deps unknown at 0.24: tool gap) |
| B7 crossed recoveries | 1.1, 39% | 0.46, 23% | common (`crossRecoveryChance` 1) |
| B8 inversion | 0.85, 33% | 0.23, 14% | common |
| B9 bridge E<Z<L | 0.022, 1.2% | 0.0018, **0.17%** | needs 3 conflicting on k |
| B10 relations differ across keys | 0.078, 4.4% | 0.021, 1.8% | gated by `-keys` (keys 1 except the `-keys 2` controls) |
| C-rec-8b awaited E then rejects (queue 62 branches) | ops 1-2 2.0e-4, ops 2-4 1.5e-3 per run | - | **1-2% of awaits** (AWAIT_REPLY_WITNESSED 0.02-0.08) |

Reading: common (>= 10% of runs at INF, or >= 13% of potential): B2, B4b, B5, B7, B8, "pre-accepted only". **Rare
relative to potential: the blind relations B1 (1.3%), B3 (2.8%), C-rr-3a (0.9%), the follow-up C-rec-8b (1-2% of
awaits), B9 (0.17% of runs), B6 (privileged only)**; B4a middling (6.5%); B10 is a workload gap (keys), not a
steering one. Why: a blind relation needs the other transaction's PreAccept quorum answered before X's PreAccept
reaches it, then its decision before X's recovery reads Q. Today's cuts order deliveries by roles relative to X's
coordinator and voters, never to another transaction's reach, and no recovery anchor sits on another transaction's
Commit (OTHER_COORD_ANCHORS stop at Y/AC delivered ONE, and are off: `anchorOtherCoordChance` 0).

### C.2 The gene
- **Unit:** one gene per (planned recovery flow R of X, key index k of X) that another planned transaction shares and
  conflicts with (kinds: `TxnId.witnesses` either way), keyed `relation:<R's label>:<k>`; drawn independently per key
  (B10 comes from independence plus a contrast chance, C.3). Coordinators carry none (the relation is defined at R's Q).
- **Values** (the common relations are by-products, so they get none):
  | value | relation targeted | needs |
  |---|---|---|
  | NONE | today's behaviour | - |
  | LATE_BLIND_DECIDED(spread) | B1: a later L decided at Q_k without E; spread ONE (exactly one member of Q_k knows L's decision: the straddle) / SOME / ALL | a later conflicting L |
  | LATE_BLIND_ACCEPTED | B3 | a later conflicting L |
  | EARLY_ABOVE_DEP | B4a, then C-rec-8a | an earlier E that witnesses L |
  | EARLY_ABOVE_BLIND_DECIDES | C-rr-4b then C-rec-8b: E accepted above t0(L) without L at Q_k, R awaits, E then commits without L | E, and a third Z > L on k (or another key of E) |
  | EARLY_COMMITTED_BLIND | C-rr-3a | as above |
  | BRIDGE | B9 | three conflicting transactions on k |
  | PRIVILEGED_BLIND | B6 / C-rr-6 | L's TxnId with a privileged coordinator |
- **Void:** without the partner(s) a value needs, the gene is NONE and counted (`relation void <value> <why>`), never
  replaced by another value (principle 2). The partner is a keyed choice among the qualifying planned transactions.

### C.3 Weights (meta-randomised per run, in A's laws form `lo/mode/hi`, triangular)
- Non-NONE weights per run: LATE_BLIND_DECIDED 0.05/0.15/0.30; LATE_BLIND_ACCEPTED 0.02/0.10/0.20; EARLY_ABOVE_DEP
  0.02/0.07/0.15; EARLY_ABOVE_BLIND_DECIDES 0.02/0.08/0.20; EARLY_COMMITTED_BLIND 0.01/0.06/0.15; BRIDGE
  0.01/0.05/0.12; PRIVILEGED_BLIND 0/0.04/0.10. NONE = 1 - their sum, scaled so that NONE >= 0.2 (modes: NONE 0.45).
- Tapered tail: with chance 0.15 per run a **focus run**: one non-NONE value (drawn by the modes) takes 0.6, NONE 0.3,
  the rest share 0.1 (runs asking the same relation of every recovery and key).
- Spread of LATE_BLIND_DECIDED: ONE 0.4 / SOME 0.3 / ALL 0.3 (keyed per gene). Contrast (B10) `relationContrast`
  0/0.3/0.6: for X of >= 2 keys whose keys drew the same non-NONE value, a later key redraws without it.
- All named parameters, text form `relation <label> <k> <value>[/<spread>] <partner op>` per gene and
  `relationWeights ...` per schedule; absent = NONE (legacy), so old reproducers replay and Fingerprints are identical
  until a default changes.

### C.4 How each value compiles (existing mechanisms; **new** marked)
Shared components: **P** partner choice (**new**, small: by order, key and kind; resolved once both TxnIds exist,
which they do when R's anchor resolves); **A** R's start anchored on the partner's coordinator rounds (existing
OTHER_COORD_ANCHORS Y/PA s NONE, d ONE, d QUORUM, r QUORUM, Y/AC d ONE; **new points** Y/AC d QUORUM, Y/CM d ONE,
QUORUM_1, ALL; the gene sets the anchor and its other op directly, no chance draw); **H** knowledge-relative cut heads
(**new**; R-review 3.1 generalised): REACHED(T, phase) / UNREACHED(T, phase), the members of the round's shard that a
round of transaction (or flow) T of that phase has (not) been delivered to: a lookup in the engine's round records.
| value | compiles into |
|---|---|
| LATE_BLIND_DECIDED(s) | L's coordinator starts at X/PA s NONE or d ONE (existing COORDINATOR_ANCHORS); L/PA head UNREACHED(X, PA) (H); X's PA held below quorum (existing levels, late rest); R anchored at L/CM d ONE, QUORUM_1 or ALL by spread (A new); R/BeginRecovery head REACHED(L, CM) counted by spread: ONE = one of L's deciders, then UNREACHED (H) |
| LATE_BLIND_ACCEPTED | as above, L denied its fast quorum (existing: L/PA level QUORUM, or its dissent feature); R anchored at L/AC d QUORUM (A new); L's Commit withheld from Q (L/CM head UNREACHED(R, BR), H on flows) or L's coordinator crashed after Accept (existing crash plans) |
| EARLY_ABOVE_DEP | L's coordinator starts at E/PA s NONE (existing); E/PA head REACHED(L, PA) (H: E bumped above t0(L), witnessing L); R anchored at E/AC d ONE (existing) or QUORUM (new) |
| EARLY_ABOVE_BLIND_DECIDES | E/PA head UNREACHED(L, PA) and REACHED(Z, PA) for a later Z > L (H; executeAt above t0(L) without L); R anchored at E/AC d QUORUM (new); E/CM head with R's Q last (H on flows), so R awaits and then sees E commit; void without Z (the levels engine's MaxConflicts injection could replace Z, as an option only: it is not a real transaction) |
| EARLY_COMMITTED_BLIND | as above, R anchored at E/CM d ONE (new), R/BR head REACHED(E, CM) ONE |
| BRIDGE | Z/PA head REACHED(E, PA); L/PA head REACHED(Z, PA) and UNREACHED(E, PA) (H); R anchored at L/CM d ONE (new) |
| PRIVILEGED_BLIND | void unless L's TxnId is privileged and L's coordinator is in UNREACHED(X, PA) when L starts at X/PA s NONE (coordinators are genome-level); R anchored at L/PA d ONE (existing) |
Missing in all: H (one new head family), four anchor points, P. No new rules that fire "because nothing else could".

### C.5 Cost
- Generation: one keyed draw and one partner lookup per (planned recovery, key); a head lookup O(rf) per cut:
  negligible. Runs: anchored values start R later (after the partner's Accept or Commit), so a run has about one more
  round trip per anchored recovery; estimate **+5-15% CPU per run** at the modes (NONE 0.45). To measure in A's screen
  (runs/s per arm), guard <= +20%.
- The census itself (for screens, not benchmarks): 352 runs/s at ops 1-4 with it, on this machine and load;
  its overhead against the same runs without it is unmeasured (ask A's screen to report runs/s with and without).

### C.6 Requested-vs-achieved check (for A to build; I can extend RelationCensus)
- The director records each gene: (R's label, X's op, key, value, spread, partner op(s), void reason), via an accessor
  (e.g. `ScheduleDirector.relationRequests()`) and in the schedule text.
- RelationCensus maps each request to its recovery (label -> (TxnId, ballot, node) through `r.parts.flows` and
  `context.txnId(op)`) and its (R, partner, k) classification, and prints per value: requests, voids by reason, anchor
  reached, **achieved** (LATE_BLIND_DECIDED ONE -> B1 part with exactly one decided member, SOME -> B1 part, ALL -> B1
  all; LATE_BLIND_ACCEPTED -> B3; EARLY_ABOVE_DEP -> B4a; EARLY_ABOVE_BLIND_DECIDES -> B4b at Q, then
  RECOVER_AWAIT_REPLY_REJECT for R's TxnId; EARLY_COMMITTED_BLIND -> "E committed, deps lack L"; BRIDGE -> B9;
  PRIVILEGED_BLIND -> B6 lacks E, after fixing the tool's deps gap: read the coordinator's PreAcceptOk deps), achieved
  at INF, and achieved with another partner.
- Marks: each value achieved in >= 50% of its non-void requests, >= 30% of them at INF; voids <= 30% at ops 1-4;
  the arm's per-run rate of B1, B3, C-rr-3a, C-rec-8b and B9 >= 3x the off arm; NONE genes' rates within 10% of the off
  arm (no spill-over); CPU per run <= +20%. Then the screen by failing-run rates (off vs modes, x fate modes FRESH vs
  SHARED, ops 1-4, `@control` plus the hard faults, matched seeds, >= 1 CPU-hour per arm; and at keys 2).

### C.7 Interplay
- **Fate modes** (SHARED/FINAL/SPLIT/FRESH): the gene sets heads and anchors, not fates. Under SHARED and SPLIT a
  recipient withheld from X's PreAccept stays withheld in X's later rounds, which keeps L blind and keeps a Commit's
  part of Q_k fixed (the spread): the gene and SHARED should compound; under FRESH a later X round may inform L's
  quorum (harmless once L's PreAccept is answered). Screen 2x2 (gene x SHARED share).
- **Blind writes:** conflicts are by kind (two reads never conflict; any pair with a write does), so blind writes add
  conflicting pairs and lower voids; partner choice must test `TxnId.witnesses`.
- **Workload:** BRIDGE needs three conflicting transactions on a key (ops 1-4 admits them); per-key draws and the
  contrast need keys >= 2, which the benchmarks lack (A.2's keys distribution is the prerequisite of B10).
- B7 needs no value (crossRecoveryChance 1 makes it common).

## Part D. The relation gene as built (R55): requested vs achieved (2026-12-04, session 12)

### D.1 The check (4f0878dc, measurement only)
`RelationCensus` with the gene on prints, per arm, a block "relation genes, requested vs achieved": per value (and
LATE_BLIND_DECIDED's spread) requests per run, non-void, **ACHIEVED** (Wilson 95%) of the non-void requests and at
inferring R (X at most pre-accepted at all of Q), then counts keyed `<value> | <stat>`: voids by reason; the partner's
TxnId order (requested: LATE partner above X, EARLY below); how R started (`RoundEngine.relationStarts`: reached,
fallback early, suspect level, fallback quiescence; "(anchor set by another gene)"); R's BeginRecovery quorum (planned
flow -> `ScheduleDirector.plannedPartsFlows()` -> parts flow's ballot index and node -> the census's recovery; else
why: invalidation, no BeginRecovery, no RecoverOk before its next round, no ballot); partner not seen at Q_k; achieved
(and its TxnId order); achieved with another partner only; for LATE_BLIND_DECIDED a B1 at another spread; and when
missed, the first census row seen for the partner. Targets: LATE_BLIND_DECIDED ONE -> B1 at exactly one decided member
of Q_k (new row), SOME -> B1 at part, ALL -> B1 at all; LATE_BLIND_ACCEPTED -> B3; EARLY_ABOVE_DEP -> B4a. A planned
recovery is matched at its first ballot only (a retry at a higher ballot is not followed).

### D.2 Preliminary (about 6 CPU-minutes, `bench/R-relcheck/{smoke,prelim}.txt`; @control, ops 1-4, keys 1, TJ base)
| value | requests/run | void | ACHIEVED of non-void | at inferring R | off-arm base rate (Part C, INF share of potential) |
|---|---|---|---|---|---|
| LATE_BLIND_DECIDED ONE / SOME / ALL | 0.23 / 0.17 / 0.17 | 44% | 0.7% / 1.0% / 0.9% | 2.0% / 3.0% / 1.6% | B1 1.3% |
| LATE_BLIND_ACCEPTED | 0.37 | 45% | 4.0% [3.4, 4.6] | 8.9% | B3 2.8% |
| EARLY_ABOVE_DEP | 0.28 | 44% | 7.4% [6.6, 8.3] | 11.1% | B4a 6.5% |
Per-run rate of the target rows against the off arm (matched seeds, 40 s per arm, ~15,500 runs each; instances):
B1 840 vs 793 (+6%; MRF +12%), B3 1,000 vs 780 (+28%; MRF +41%), B4a 3,278 vs 2,750 (+19%; MRF +34%); at inferring R:
B1 +12%, B3 +67%, B4a +35%. Runs/s alike (off 383, MR 388, MRF 401). **So the gene, as built, achieves its relation
at about the base rate per request: far below the 50% mark, and the per-run gains (6-67%) are far below 3x.**
Where it is lost (MR, LATE_BLIND_DECIDED/SOME, 3,903 requests; similar for the other values):
- **void 44%** (no later conflicting transaction on the key: runs of one transaction, about a quarter at ops 1-4, and
  read-read pairs);
- **partner TxnId order inverted 16%** (EARLY_ABOVE_DEP 14%; those achieve nothing);
- **R's anchor reached 51%**, fallback early 36%, at quiescence 11% (R starts before L's Commit reaches Q);
- **R without a quorum 37% of non-void:** mostly R became an invalidation (its start node lacked X's route: the blind
  compilation keeps X's PreAccept from L's quorum, so a start node there does not know X; 247 of 2,178), no RecoverOk
  before its next round (48), no ballot (45);
- among the rest, the partner as seen at Q_k: **B2 (L decided, witnessing E) 402**, L pre-accepted only 253, no row
  185, L accepted witnessing 132, B7/B4/B5 rows (order inverted) ~200; B1 achieved 22 (+12 at another spread).
- EARLY_ABOVE_DEP's largest miss is **B4b**: E accepted above t0(L) **without** L in its deps at Q_k (600 vs 268
  achieved): E's PreAccept head REACHED(X, PA) makes E's executeAt exceed t0(X), but the accepted deps at Q_k lack X.
  Open: whether E's bump comes from replies that did not include X in deps (e.g. a reply from a replica that knew X
  only at another key, or the medium path), or the census reads the accepted deps wrong (an AcceptedSlow command's
  stored partialDeps); a short check of E's PreAcceptOk deps would tell.

### D.3 Diagnosis (for A; general, not fault-specific)
- **Blindness needs a hold, not a head.** L's PreAccept head UNREACHED(X, PA) ranks the replicas not yet reached by X
  first, but L's deps are the union over its PreAccept quorum: one voter that has X makes L witness X. At rf 5 (slow
  quorum 3) at most rf - q = 2 replicas can be outside X's reach, and X's PreAccept rest keeps arriving under SEQUENCE
  while L's round runs. L stays blind only if X's PreAccept is held from L's voters until L's PreAccept replies are in
  (a per-recipient hold across another flow's round: the ingredient A's stop point already names for the EARLY_*
  values). Proposal: one general **cross-flow hold** ("X's requests to UNREACHED(X, PA) members wait for L's round
  R/PA to reach QUORUM of replies"), used by LATE_* and later by EARLY_ABOVE_BLIND_DECIDES.
- **R's start where X is known.** With X's PreAccept withheld, a start node outside REACHED(X, PA) invalidates
  instead of recovering (20% of the requests' Rs). The gene should place R's start in REACHED(X, PA) (A's recovery
  placement by role, with the relation as a constraint), or accept invalidation as its own outcome.
- **Anchor reach 51%:** R falls back early before L's Commit. Under the gene the fallback could wait longer for its
  relation anchor (a relation-specific fallback horizon), counted.
- **Order inverted 14-16%:** TxnIdSkew (or a coordinator anchor) inverts op order; the partner should be chosen by
  TxnId order when both are issued (A's decision 2 chose op order because TxnIds are not issued at drawing time; the
  partner could be re-resolved when R's anchor resolves).
- **Voids 44%:** workload (single-transaction runs, read-read pairs). Not a gene defect; with blind writes more pairs
  conflict. The void mark is relaxed to "voids explained by the workload" (D.4).

### D.4 Pass marks (for the Request and for A's later rounds)
1. Each value and spread ACHIEVED in >= 50% of its non-void requests, and >= 30% at inferring R.
2. Partner TxnId order as requested in >= 90% of non-void requests.
3. R started at its relation anchor (reached) in >= 70% of non-void requests; R with a quorum in >= 80%.
4. Per-run rate of each target row (instances, and at inferring R) in MR >= 3x the off arm (MRF >= 5x), matched seeds,
   Poisson 95% intervals not overlapping 3x.
5. No spill-over: recoveries with Q per run within +/-10% of off; CPU per run (runs/s) within +20%.
6. Voids: reported by reason; only "no partner" voids allowed (none from the compilation).
The preliminary run already fails 1, 3 and 4 for every value (D.2); 2 is at 84-86%. The Request measures them with
power (and B4a/B3 gains at inferring R, where the gene does something).

## Part E. Scoring A's relation gene, R57-R60 (2026-12-05, session 13)

Sources (300 s per arm, @control, ops 1-4, keys 1, TJ base; matched seeds): R57 `bench/A-r57/relcheck-R57.txt`, R58
`relcheck-R58.txt`, R59 `bench/A-r59/relcheck.txt`, R60 `bench/A-r60/relcheck.txt`; parser `bench/R-score/score.py`.
**R59's MRC arm is missing** (and R57-R59's last arm lost its detail lines): my `request.sh` kept `grep -A600` lines;
with 4 arms the block is longer (A's R60 used -A1200). Use `-A3000` from now (1664e683 adds rows). Plus one smoke at
v4 with the new rows (`bench/R-score/smoke-v4.txt`, 60 s per arm, off|MR, ~2 CPU-minutes).

### E.1 Scores against D.4 (MR arms; LATE_BLIND_DECIDED ONE/SOME/ALL, LATE_BLIND_ACCEPTED, EARLY_ABOVE_DEP)
| mark | R57 (v2) | R58 (v2') | R59 (v3) | R60 MR (v4, frozen) | verdict |
|---|---|---|---|---|---|
| 1 achieved >= 50% of non-void | 7.6/10.8/11.4, 13.3, 8.8 | 9.4/13.7/12.7, 17.9, 9.2 | 9.6/14.1/12.5, 19.0, 10.9 | **11.9/17.5/14.5, 17.8, 10.6** | fail |
| 1 at inferring R >= 30% | 9-16 | 11-21 | 14-24 | 16.0/23.4/20.7, 21.9, 11.2 | fail |
| 2 order as requested >= 90% | 84-86 | 79-86 | 79-86 | 79-80 (LATE), 86 (EARLY) | fail |
| 3a anchor reached >= 70% | 64/62/35, 76, 91 | 63/61/33, 74, 91 | 78/75/43, 84, 93 | **80/77/44, 86, 93** | pass except ALL |
| 3b R with a quorum >= 80% | 89-91 | 89-91 | 90-91 | 90-91 | pass |
| 4 per run vs off >= 3x (B1 part / B1 one / B1 all / B3 / B4a) | 4.1/4.2/2.7/1.8/0.78 | 3.9/4.1/2.4/1.9/0.83 | 4.0/4.1/2.4/2.0/0.99 | **4.6/4.9/2.6/1.9/0.92** | B1 part, one pass; all, B3, B4a fail |
| 4 at inferring R | 8.2/7.9/5.4/3.6/0.93 | 7.6/7.4/4.5/3.6/0.99 | 7.5/7.3/4.0/3.1/1.17 | **8.9/9.0/4.5/3.1/1.08** | all LATE pass (B3 lower bound 2.93); B4a fail |
| 5 recoveries with Q +/-10%; runs/s <= +20% CPU | +0%, rps 1.05 | +0%, 1.05 | +3%, 1.02 | +2%, 1.03 | pass |
| 6 voids only "no partner" | 44% | 56% | 56% | 56% (13 points from "only later conflicting coordinated at X's node", A's R58 void) | fail as worded (a compilation void, justified) |
Lower 95% bounds of the ratios are within 5% of the ratio (e.g. R60 B1 part 4.57 [4.38]). MRF (focus every run,
R57-R59): B1 part 5.4-5.7x, B3 2.2-2.5x, B4a 0.67-1.01x. R60's other arms: MR3 (v3, OLDEST) B1 part 3.94x; MRN
(OWN_ONLY) 4.55x but B3 1.81x and B4a 0.83x: **MR (v4, OWN_FIRST) is the best arm**, as A froze it.

### E.2 Is the 50% mark attainable? (no; revise it)
- **The preconditions the gene controls hold jointly for only part of the non-void requests** (smoke-v4, new stat):
  order as requested and anchor reached and R with a quorum in 55% (SOME), 59% (ONE), **32% (ALL)**, 61%
  (LATE_BLIND_ACCEPTED), 74% (EARLY_ABOVE_DEP). Order inverts in ~20% through TxnIdSkew's node offsets, with no
  other partner to re-resolve to (A R57); ALL's anchor (L's decision delivered to every replica) is met in 44%, as
  any drop or crash under the fates prevents it. So 50% unconditional would need ~90% success given the
  preconditions.
- **Given the preconditions, the relation is achieved in 21% (ONE), 30% (SOME), 34% (ALL), 27% (LATE_BLIND_ACCEPTED),
  14% (EARLY_ABOVE_DEP).** The largest loss for SOME, newly named: **L invalidated at Q_k (19% of non-void)**, then
  B2 (L witnessing X: A R61 shows it inherent, since L stalls short of a quorum without X's node), L pre-accepted at
  most (L never decided: its coordinator crashes under M's laws, `coordinatorCrashChance` 0.2/0.55/0.9), and near
  misses (B1 at another spread, B3 instead of B1). The rf-5 structure: L's slow quorum needs 3 live voters among the
  replicas X's PreAccept has not reached (at most 4: X's node votes for X); any drop, late fate or crash among them
  makes L wait for a held or X-reached voter, then either witness X or stall into an invalidation.
- **Revision:** per-request marks are diagnostics, not gates: (1') given the preconditions >= 25% for LATE values
  (R60-v4: pass except ONE 21%); (2') order inversions reported, no gate (a TxnIdSkew property); (3a') ALL exempt;
  (6') voids by reason, no gate. **The gate for the screen is mark 4 at inferring R (>= 3x per run) plus mark 5.**

### E.3 Does it justify the failing-run screen? (yes, for the LATE values)
At R60-v4 the targeted blind rows are well above off per run: B1 part 4.6x, B1 at exactly one 4.9x, B1 all 2.6x, B3
1.9x; at inferring R 8.9x, 9.0x, 4.5x, 3.1x (off: B1 part 0.020, B1 all 0.032, B3 0.053 per run; MR adds about 0.07,
0.05, 0.05 per run). The rare untargeted blind rows rise too (E.4). CPU and recoveries are neutral. **EARLY_ABOVE_DEP
is null** (B4a 0.92x; 1.08x at inferring R): it should not count in the case for the screen. Recommendation: run the
screen with MR as frozen (its EARLY_ABOVE_DEP weight, mode 0.07, only dilutes); retarget EARLY_ABOVE_DEP (E.5) later.

### E.4 Spill-over on untargeted rows (R60 MR / off, per run)
recoveries with Q 1.02; pairs 1.02-1.04; B2 1.02; L accepted witnessing 0.85; L pre-accepted at most 0.90; B4b 1.00;
**C-rr-3a (E committed above t0(L) without L) 1.43; B6 (privileged, coordinator's deps lack E) 2.2; B9 (bridge)
1.54**; B5s 0.89; B5i 1.08; B7 1.09; B8 0.97; B10 differs 1.08; B4a (its own target) 0.92 (0.78-0.83 at R57-R58, when
the LATE holds delayed X and removed natural B4a cases; recovered at R59+). So the spill-over is mostly favourable
(other blind relations rise, as the holds make blindness for other pairs too) and the losses are small (B5s -11%,
L accepted witnessing -15%).

### E.5 A's B4b question: why E's accepted deps lack X (answer: the protocol's deps rule; not a misread)
- PreAccept deps are bounded by the transaction's own TxnId: `PreAccept.PreAcceptDepsCalculator` is built as
  `super(txnId, txnId, participants)` (bound txnId, not witnessedAt), as the paper's PreAccept (deps of conflicts with
  t0 below t0(E)). So X > E (EARLY_ABOVE_DEP's X is the later transaction) is never in E's PreAccept deps, even at a
  replica whose witnessedAt for E is above t0(X).
- The Accept request's deps are the coordinator's union of the PreAccept replies, hence lack X; the acceptor stores
  them (`Commands.accept` -> `prepareDeps(..., deps)` -> `safeCommand.accept(..., partialDeps, ...)`), and only its
  **AcceptReply** carries deps recomputed up to executeAt (`TruncatedAcceptDepsCalculator(txnId, executeAt, ...)`).
  The coordinator's Commit carries their union: X enters E's deps at Commit, not at Accept.
- So at an accepted (not committed) replica, "E above t0(X) with X in deps" needs a proposal computed past t0(X)
  (e.g. a later proposal of E built from replies computed at executeAt); the census reads the same stored deps as the
  replicas' recovery rule (queue 62: B4b/B4a 1.9 against WAIT_ACCEPTED/WAIT_UNSTABLE_DEP 2.0). A's trace (79% of E's
  Accepts had a voter with X first) is consistent: X before E at a voter raises E's executeAt, not its PreAccept deps.
- **Consequence for the gene:** EARLY_ABOVE_DEP should anchor R on E's **Commit** delivered to one or part of Q
  (E committed, not stable: deps hold X; the WAIT_UNSTABLE_DEP rule covers COMMITTED), with R's head REACHED(E, CM)
  and E's Stable withheld from Q; its present anchor on E's Accept can reach B4a only by chance. A small change, for
  after the screen.

## Part F. An invariant-preserving workload: the bank (2026-12-08, session 14; the user's 12-08 14:00 decision)

Built test-side behind `-bank` (off by default). Code: `BankOracle`, `Genome.drawBank`, `Scenario.requests`,
`BankCheck` (control tool), `BankOracleTest`.

### F.1 Data model: an interpretation of the list store, alongside it
- **Accounts are the genome's keys** (`0..keys-1`); with `-bank` a genome has at least 2 (keys 1 is raised to 2).
- **Balance** of an account = 1000 + the deltas of the transfer values in its list. A list operation's value has
  delta 0, so list operations and bank operations share the keys and the run. The deltas live only in the oracle's
  side table (value -> delta, value -> transfer), drawn deterministically from the op index: the protocol, the
  store and the message flow are those of a list run with the same kinds and keys.
- Why not a new store: every existing check stays valid on every bank operation (the strict serializability
  verifier on list values, `ReplicaAgreement`'s data prefixes, `ChosenValues`), the store's blind-append and timed
  (`-data-latency`) paths carry over, and no main-code or `ListStore` change is needed.

### F.2 Operation kinds and key counts
| kind | keys | reads | writes | list form |
|---|---|---|---|---|
| transfer, blind delta | 2..min(`-transfer-keys` 3, keys), distinct, uniform | none | one value per account (appended at apply, `ListWrite.blind`) | `BW` |
| transfer, read-modify-write | as above | its accounts (internally; returned to the client 3 in 4, `RW`, else `W`) | the read list plus one value per account (read-derived: a stale read loses earlier transfers) | `W`/`RW` |
| audit | every account (2-4) | all | none | `R` |
One account of a transfer pays the others 1-100 each, so deltas sum to zero. With the benchmarks' topology
(shards drawn from `max(nodes+1, rf)..3*nodes` over the hash range) the keys land on different shards: in the
smoke run **every** transfer (9,132 of 9,132) and every audit spanned 2+ shards. Gap: two accounts on one shard (one
command store) never occur; see F.6 (3).

### F.3 How the directors draw it
- `-bank <law>` (`v|lo/hi|lo/mode/hi`, as `-blind-writes`): the genome's share of bank operations; each transaction
  becomes one with that share. `-bank-audits <law>` (default `0.2/0.35/0.5`): the share of audits among them;
  `-bank-blind <law>` (default `0/0.5/1`): the share of blind transfers. All three are drawn per genome from their
  own stream (`seed ^ 0xBA4CBA4C`), after every other gene, so a genome without `-bank` is unchanged, and a bank
  genome keeps its other genes (phase, recovery, votes, gates, coordinator, ...): only keys and kind are redrawn.
  If no bank operation is a transfer, the first becomes one (audits do not conflict with one another);
  `ensureConflicts` then runs again.
- **Both directors** get it: the workload is the genome's, and `Scenario.requests` builds the requests for both
  (`-director schedule` included). Mutations keep the role (`normalise`: a transfer stays a write, an audit a
  read); a key mutation may narrow an audit (then only the atomic-visibility check applies to it) or leave a
  transfer with one key (delta 0).
- Text form: `PlanGenes`/`Plan` print `TRANSFER`/`AUDIT` after the kind, only for bank operations; `toArgs` prints the
  four options (so reproducers replay).
- Meta-randomisable: the share is already a per-genome law; for the next generation propose `-bank 0/0.3/1` on a
  keys 2-4 bench set (e.g. `ParallelBench -workload bank`, beside `main` and `keys2`; note ParallelBench's own
  `-workload` option is why the scenario option is `-bank`, not `-workload`).

### F.4 The invariant oracle (`BankOracle`, an `Oracle` and network listener, only in runs with bank operations)
On every client reply with reads (Applied or RecoveryApplied, any operation, bank or list):
1. **atomic visibility:** for each transfer whose value the read shows on one account, the read shows it on every
   account of the transfer that it read (else "fractured transfer");
2. **conservation:** if the read covers every account (an audit, or a list read that happens to), the balances sum
   to `1000 * accounts`.
Violations are recorded on the reply and thrown (`BankOracle.Violation`) at the next oracle check or the run's end.
`BankOracleTest` checks both directions on hand-made replies.

### F.5 What it complements, plainly
- On client-visible reads, (1) and (2) are **implied by strict serializability**, which the burn test's verifier
  already checks on every reply. So the oracle is a cross-check and a self-explaining message, not new detection
  power for reads that reach a client. The new power is in the **workload's shape**, which is what the external
  reports point to: write-only multi-shard transactions (blind transfers: no read keys at all, so their
  dependencies and execution differ from the list workload's 1-2-key writes), read-only transactions over every
  key and shard (each audit depends on every earlier transfer; audits never conflict with one another, so many
  reads sit between conflicting writes), and every bank pair of transfers sharing an account conflicts.
- Read-modify-write transfers write read-derived lists, as list writes do; a stale read at a (recovery) coordinator
  shows as a lost value to later reads and to `ReplicaAgreement`, and as a wrong audit total.
- Not covered yet: transfers no client ever audits after they apply (F.6 (1)-(2)).

### F.6 Next steps (proposals; none built)
1. **A final audit** submitted after every other transaction completes (one extra read-only transaction of every
   account): every run then checks conservation over every applied transfer. Cheap; changes the run, so an option.
2. **End-state conservation at quiescence** over the replicas' stores (per account the longest agreed list): a
   replica-side check with no client read; needs a safe "quiescent" signal (the run's end with all flows done).
3. **Co-located accounts:** an option mapping several accounts to one shard (shared hash), so multi-key
   single-shard and single-store transfers occur (today none).
4. **Data-dependent amounts** (e.g. move half the source's balance; an overdraft guard): writes whose *content*
   depends on the read. Needs `ListUpdate` to compute values at apply and the verifier to learn the values written
   from the result (today it takes them from the request's update); larger, main-test-code change.
5. **Partitioned audits** (branches: transfers inside a branch, audits of one branch), so audits can be narrow at
   larger key counts.

### F.8 The final audit (d3c334cd; F.6 (1) built)
- `-bank-final-audit true` (with `-bank`): `drawBank` appends one more plan, an audit of every account, uncontrolled
  (no stop, no phase, no votes or gates; `PlanGenes.finalAudit`, text ` final`; `normalise` keeps it only as the last
  plan). Its client request is held back from the director (`DirectedSimulation.heldBack`, a predicate on in-flight
  messages, null in every other run) until every other op's client has an outcome (any status but a heartbeat).
  Director-independent: neither director's code changed.
- Smoke (control, F.7 options plus `-bank-final-audit true`, `-liveness-detects true`; 20 s and 60 s per director):
  **0 failures** (11.6k Scenario, 12.0k schedule runs). First outcomes of the final audit:
  | director | runs | Applied | Invalidated | Lost | final audits checked | transfers they saw / transfers |
  |---|---|---|---|---|---|---|
  | Scenario (20 s) | 2,209 | 2,152 (97%) | 8 | 49 | 2,174 (98%) | 2,622 |
  | schedule (20 s) | 2,442 | 829 (34%) | 1,107 (45%) | 506 (21%) | 1,148 (47%) | 984 |
  (60 s smoke: Scenario 9,281 final audits in 9,386 runs, seeing 11,339 of 13,195 transfers; schedule 4,624 in 9,590,
  seeing 3,706 of 13,502.)
- **The schedule director invalidates or loses most final audits**: it schedules every op's flow with its own genes
  (cuts, fates, crashes, node faults, recoveries), so the "uncontrolled" Scenario genes do not protect it. Proposal
  for Track A (schedule package, not mine): a benign-flow flag in `ScheduleContext` for such an op (no cuts or
  faults; delivered as unscheduled leftovers are), or treat the held op as unknown to the schedule. Until then the
  final audit raises the schedule director's audited share from 21% of audits to about half the runs.

### F.7 Control check (58ea04bf; `bench/R-bank/{control.sh,scenario.txt,schedule.txt}`)
`BankCheck -config control -seconds 900 -liveness-detects true -keys 2-4 -ops 1-4 -blind-writes 0/0.2/0.5 -rf 5,5,5,7
-electorates 0.7 -votes 0.5 -gates 0.3 -bank 0.5/0.8/1` (one JVM, nice 10; schedule arm `-director schedule`, gen-6
defaults, `-Xmx1g`):
| director | runs (with bank ops) | failures | inconclusive | transfers (multi-shard) | reads checked | audits (with entries) | transfers seen in reads |
|---|---|---|---|---|---|---|---|
| Scenario | 332,015 (304,850) | **0** | cpu 4 | 465,876 (all) | 485,066 | 275,486 (128,988, 47%) | 226,166 |
| schedule | 256,141 (235,147) | **0** | none | 359,240 (all) | 215,271 | 122,334 (25,493, 21%) | 39,692 |
- **Clean**: no violation, and no failure of any other oracle (verifier, ReplicaAgreement, ChosenValues, liveness)
  with the bank workload on either director. (Runs are short at ops 1-4: about 3 ms of CPU each.)
- **Weakness found:** under the schedule director 79% of audits read only empty accounts (no transfer applied before
  them) and reads see 0.15 transfers each (Scenario 0.47): audits are mostly ordered before the transfers they
  should audit. F.6 (1), a final audit after every other transaction, fixes this directly; it is the first next step.
- Not done: a sense check on TUNED faults (does the oracle fire, before or beside the verifier?); see Requests.

## Requests
- **R-bank2 (2026-12-08, ~0.5 CPU-h, one JVM at a time, nice 10, -Xmx1g; replaces R-bank below):** from a clean
  worktree of track-R3 **d3c334cd**, built: `WT=<worktree> CP=<its classpath file> bash bench/R-bank/request.sh`.
  (1) controls with the final audit, both directors, 300 s each (expect 0 failures; reports final-audit outcomes);
  (2) TUNED sense check, Scenario director, 400 s each on `committed-no-wait`, `discard-preaccept-deps`,
  `replica-execution-detects`, with the bank workload and final audit. Output `bench/R-bank/req-*.txt` (the BANK
  lines only). Read: per config, how many failures are `BankOracle.Violation` (the oracle fires) vs other oracles.
- **R-bank (2026-12-08, for the coordinator, optional):** a TUNED sense check of the bank oracle, ~0.5 CPU-h, one JVM:
  from a clean worktree of track-R3 **58ea04bf**, for each of `committed-no-wait`, `discard-preaccept-deps`,
  `replica-execution-detects`: `BankCheck -config <c> -seconds 600 <F.7 options>` (Scenario director); record per
  config the failure classes (`BankOracle.Violation` vs others). Tells whether the workload changes detection rates;
  the proper screen is ParallelBench at `-bank 0/0.3/1` on a keys 2-4 set (proposed for the next generation, F.3).
- **R-relcheck (2026-12-04, A's R55 request b; ~1 CPU-hour, one JVM, nice 10):** from a clean worktree of track-R3
  **4f0878dc**, built: `WT=<worktree> CP=<its classpath> bench/R-relcheck/request.sh`. `RelationCensus -configs
  @control -seconds 1200 -ops 1-4` (benchmark settings otherwise, keys 1), matched arms `off` = TJ + M
  (`bench/A-r52/tj.params`, `bench/A-r51/m.params`), `MR` = TJ + `bench/A-r55/mr.params`, `MRF` = MR with
  `relFocusChance:1`; 3 x 1200 s = 1 CPU-hour. Output `bench/R-relcheck/relcheck.txt` (final block, ~500 lines).
  Pass marks D.4. Note: the preliminary (D.2) already decides marks 1, 3 and 4 (thousands of requests per value);
  a 300 s per arm run (15 CPU-minutes) would keep those decisions, the full hour mainly tightens the per-run ratios.
- **R-census: done** (queue 62 at a4d34d8e, `bench/R-census/census.txt`; read in C.1). It was: **(2026-12-03, ~1 CPU-hour, one JVM, nice 10):** from a clean worktree of track-R3 **b34b8e6c**, built,
  run `WT=<worktree> CP=<its classpath> bench/R-census/census.sh`. It runs `RelationCensus -configs @control
  -seconds 600` with 6 matched arms: `a` (benchmark settings `-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes
  0.5 -gates 0.3`), `b` (`-ops 2-4`), `a2`/`b2` (the same at `-keys 2`), `TJ` (`bench/A-r51/tj.params`) and `M`
  (TJ + `m.params`) at `a`; 6 x 600 s = 1 CPU-hour of runs (plus start-up). Output `bench/R-census/census.txt`
  (final block only, ~220 lines).

## Requests (earlier)
(Superseded by R-census above.) The command it runs, from `$WT/accord-core`, with `T`/`M` the contents of
`bench/A-r51/{tj,m}.params`: `nice -n 10 java -cp "$CP" accord.test.impl.directed.RelationCensus -configs @control
-seconds 600 -arms "a=|b=;-ops 2-4|a2=;-keys 2|b2=;-ops 2-4 -keys 2|TJ=$T|M=$T,$M" 2>/dev/null | grep -A300
'RELATION-CENSUS final' > bench/R-census/census.txt`.

## Open questions
- Should the relation gene also cover coordinators (e.g. L's coordinator flow carrying LATE_BLIND_* for an E
  that is never recovered)? Proposed no: the relation is defined at a recovery's Q; L's side is compiled from R's gene.
- B6's "deps unknown" (a pre-accepted command keeps no deps): the census should read the privileged coordinator's own
  PreAccept deps (its local reply); open until PRIVILEGED_BLIND is built.
- Should controls (and the benchmarks) use privileged fast paths (A.2 row 1)? It changes every control baseline.
- Should the benchmarks move to 3+ transactions (ops 2-4)? F's queue 59 measures failures per CPU-hour at 1-4.
