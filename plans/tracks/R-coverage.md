# Track R: behavioural coverage (configuration, workload, relationships between conflicting transactions)

Owner: Track R (`worktrees/wt-R`, branch `track-R3` from `directed-burntest` 97768a76). Task: PLAN section 7 "Track R:
behavioural coverage" and section 2 "Update 2026-12-03 16:30". Proposals only; Track A implements. Measurement
switch: `QuorumAudit -Dr.replyBranches=true` also prints the replicas' BeginRecovery reply branches (`RECOVER_REPLY_*`,
`RECOVER_AWAIT_REPLY_*`; output only, Fingerprints unaffected). Bench `bench/R-coverage/` (QuorumAudit, control, 300
runs warm-up 100, `-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`; `qa-k{1,2}.txt` at the benchmarks' `-ops 1-2`,
`qa-ops4-15-k{1,2}.txt` without `-ops` (4-15 operations, as A's screens)).

## Status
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

## Requests
- **R-census (2026-12-03, ~1 CPU-hour, one JVM, nice 10):** from a clean worktree of track-R3 **b34b8e6c**, built,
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
- Should controls (and the benchmarks) use privileged fast paths (A.2 row 1)? It changes every control baseline.
- Should the benchmarks move to 3+ transactions (ops 2-4)? F's queue 59 measures failures per CPU-hour at 1-4.
