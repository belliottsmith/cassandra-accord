# Track B: protocol rules and a local conformance oracle

Owner: Track B+C agent (worktree `../wt-BC`, branch `track-BC`). Companion: `C-coverage.md` (case enumeration).

## Status

- **Checkpoint 2026-12-10 (fixes-121126):** `wt-UP2`, branch `upstream-directed-fixes-121126` on e85a201a:
  `df8d60a3` PendingEpochs.ifExists returns null when empty (9c93509c3 "editing/review" NPE'd every MockCluster test
  and every BurnTest seed at startup; e85a201a's recorded BurnTest failure is this); `a6452386` bug 1 cherry-picked,
  the test unchanged: fails without the fix (W applied at its txnId), passes with it, so the bug is present on the
  latest fixes; `addc8dba` bug 2: the branch's own `ReadData.definition` kept, my test added as regression (fails with
  the old substitution, passes with definition(); two probes of a command lacking the slice's key reply
  InsufficientAndWaiting, so no merge needed). Suites: only PropagateStaleRangeTest, DurabilityQueueTest fail in one
  shared JVM, both pass alone. BurnTest: e85a201a NPE; guard only -s 1 946/0/49/2/3; with bug 1 identical, -s 2-4 too.

- **Checkpoint 2026-12-10 (upstream branch): both fixes committed** in `wt-UP`, branch `upstream-directed-fixes`
  (on the user's fixes stack e7b0ec92c; no directed harness; our `directed-burntest` untouched).
  `857406a3` bug 1 (privileged-with-deps x NoMediumPath, bench/BC-g6ctl): `Propose.mergeNewDeps` marks Accept-round
  deps UNSTABLE (the paper's dep+) also for a privileged-coordinator commit at txnId; test
  `accord.coordinate.RecoverPrivilegedAcceptDepsTest` (MockCluster, rf 7, electorate 6, scripted message loss):
  fails without the fix (W committed at its txnId, R's deps {W} at 2-7), passes with it (W invalidated), and passes
  unfixed with R TrackStable. `feed031c` bug 2 (StableFastPath empty-slice read, bench/BC-tdsord): `ReadData.readDefinition`
  merges the command's partialTxn with the message's; test `accord.messages.StableFastPathReadSliceTest` (handler
  level) reads only the newly-owned key without the fix, both keys with it. Suites coordinate/messages/local/
  topology/primitives (one fork, 2g, WARN logging, JUnit 180 s timeout via `-I /tmp/up-init.gradle`): the same 8
  failures with and without the fixes (pre-existing or JVM-sharing order effects). BurnTest -s 1-4 identical to
  e7b0ec92c (-s 1: 932/0/62/3/3; e7b0ec92c's figures, not the harness branch's 956/0/41/2/1). Hazard: the default
  test config (2 forks x 4g, DEBUG logging to stdout) OOM-killed the shared Gradle daemon once (heap dumps deleted).

- **Checkpoint 2026-12-10: Request 31 (a) done, not reproduced** (`bench/BC-r30/NOTES.md`, section "Request 31 (a)";
  ~0.35 CPU-h, one core; (c) accepted by the coordinator, who reports the bug). The reproducer genome has no
  suitable B (its only joiner is W's coordinator). A fault-free search (Scenario, keys 1, ops 2, epoch changes
  and recovery coordinators forced; precursor fatal) found one backlog execution reading remotely with
  StableFastPath (control-epochs genome 7915832320130336927, node 2, after 6,939 runs), so the remote-read step
  happens without the timed store, but its txn was same-epoch (no slice), and node 2 was not bootstrapping (its self
  read was presumably slow: a second trigger, unverified). Exploring around it: 0 cross-epoch hits. The full
  conjunction (remote backlog read x cross-epoch txn x a contacted replica that gained ranges) was not reached; no
  finding reproducer pinned. Nothing queued.

- **Checkpoint 2026-12-09 (night): Request 30 (b) partial, not yet constructed** (Results, "Request 30 (b)";
  `bench/BC-r30/NOTES.md`; ~0.15 CPU-h; ended for context). The path, read from the sources: StableFastPath reads
  come only from FAST or BACKLOG execution; BACKLOG = a recovery coordinator B of a single-key R re-executes the next
  STABLE single-key W (ExecuteTxnBacklog). B reads itself via `LocalExecute` (full txn, safe) and contacts other
  replicas with StableFastPath only if its self read is slow or insufficient; the timed store supplied the slow
  self read (node 3). A contacted C that gained ranges since W's txnId epoch gets a non-null (possibly empty)
  slice, which replaces its definition. Without the timed store, the remaining route is **B's self read
  unavailable** (B newly owns W's key, not yet bootstrapped). Bench probe (`R30Probe`, forced drops and
  progress-log runs on the reproducer genome): R recovered by 5, 3 or 7 each backlog-executes W but reads only
  itself; all pass. Flips cannot DROP (Perturbations never picks it), so forced drops are not replayable by
  DirectedBurn. `ReadSliceObserver` gained `read:<kind>[:cross-epoch][:by-other]` denominators (committed;
  Fingerprints identical; tests pass). Next: Request 31.

- **Checkpoint 2026-12-09 (later): Request 29 done** (Results, "Request 29"; `97f979c6`; `bench/BC-r29/SUMMARY.md`;
  ~0.5 CPU-h, one core). `ReadSliceObserver`: report-only observations under `-conformance` (precondition: a read
  request whose txn slice omits read keys the replica executes; harm: its ReadOk then lacks one; a control; and
  `read-slice` denominators by request kind); fatal on demand. Fingerprints identical; the three tests pass;
  `BurnTest -s 1` 956/0/41/2/1; on the 5467270987498213525 reproducer the harm observation fires at node 7's read.
  **Result: the precondition is as rare as the harm.** 0 preconditions, harms and control misses in 62,555 runs
  without and 79,187 with `-data-latency` (control-epochs and privileged-epochs-fixed, keys 1 and 2); no
  StableThenRead(StableFastPath) slice at all in 10k runs with per-kind counts (slices that occur are
  StableWithTxnAndDeps and ReadTxnData, full slices). The rare step is the StableFastPath stable read carrying a
  newly-owned-ranges slice (`Commit.WithTxn.HasNewlyOwnedTxnRanges`: only if txnId's epoch is not the current one and
  the replica gained ranges); once it omits a key, the reply lacks it. **No fault-free reproducer; the counter adds no
  power.** Next: Request 30 (reading only).

- **Checkpoint 2026-12-09: Request 28 (a) and (c) done** (Results, "Request 28"; `2da8878f`; `bench/BC-r28`;
  ~1.05 CPU-h, one core). (c) `ListRead.read` now takes its unavailable ranges from the SafeCommandStore inside the
  task, not in the chained (possibly delayed) closure; Fingerprints identical, the three tests pass, `BurnTest -s 1`
  956/0/41/2/1; **the 5467270987498213525 reproducer still fails identically** (output equal to `BC-tdsord/run.txt`
  but for times), so the failure is not that hazard. (a) **Null, underpowered:** no failure of any kind in 299k
  keys-1 and 144k keys-2 Scenario runs on control-epochs and privileged-epochs-fixed without `-data-latency`; no
  reproducer. With the timed store the rate was ~1e-5 per run (1 in 112k), so 0 in 144k (< 2.1e-5 at 95%) does not
  tell whether the bug needs the timed store's schedules. Next (proposal, Request 29): a passive precondition
  counter (a StableThenRead whose non-null txn slice lacks read keys the receiving replica executes), powered where
  the harm is not.

- **Checkpoint 2026-12-08 (night): R69's oracle change reviewed; A's timed-store invariant diagnosed, report only**
  (Results, "R69 review and genome 5467270987498213525"; `bench/BC-tdsord/DIAGNOSIS.md`; ~0.1 CPU-h; branch at
  `943ff3f1`). (1) **The weakened check can mask real lost writes** at a not-yet-bootstrapped replica: a missing
  first or last post-bootstrap append, any extra append after the reference's timestamp, a wrong base, and keys
  with no readable replica all pass; proposals below (base as prefix; anchor appends on the replica's bootstrap
  point; count deferrals). (2) **Not a timed-store artefact; a probable Accord bug:** the coordinator's read data
  lacks the key (prev null, not a future read) because node 7's ReadOk is empty: a StableFastPath StableThenRead
  carries a txn slice of node 7's newly owned ranges (non-null, keys []), and `ReadData.read` uses it instead of
  the command's own definition, so node 7, which owned the key since epoch 1, reads nothing. Temporary traces in
  ReadData/StableThenRead were reverted (tree clean, rebuilt, reproducer still fails). Request 28.

- **Checkpoint 2026-12-08 (later): queue 72 (Request 23) read; its control failures diagnosed, report only**
  (Results, "Request 23 read"; `bench/BC-r23diag/DIAGNOSIS.md`; ~0.1 CPU-h). All 5 replay deterministically.
  **(A) The 4 agreement Disagreements (keys 2, blind writes, Scenario, control-epochs and privileged-epochs-fixed on
  2 genomes): a harness artefact of blind writes x epoch changes**, not the timed store (fail without it) and not
  Accord: a replica that joins a range in a new epoch applies a blind write before it holds the earlier write's
  value (legitimate in Accord: writes after a bootstrap point do not wait for the fetch), and `ListWrite.applySync`
  builds a blind write's value by appending to the replica's local latest value (`-> [2]` vs `[1, 2]`); the fetched
  older value then loses the timestamp merge. Pass with `-blind-writes 0` or `-epoch-changes 0`. Unrelated to the
  privileged finding (the unprivileged control-epochs fails identically). **(B) The invariant (privileged-epochs-fixed
  t0) is the known control-epochs setDone finding** (`Topology 3 is not ready`), without the timed store too; t1's
  over-budget run is the known inconclusive kind. Schedule lines clean (40k+ runs). **Value:**
  replica-execution-detects 4/4 under both directors, MTTD 0.2 s; -detects-fixed 0/4; rates as Request 22.
  Request 27 (the blind-write store fix, Track A).

- **Checkpoint 2026-12-08: Request 26 done** (Results, "Request 26"; `371fd0ce`; `bench/BC-np6b`; ~0.55 CPU-h,
  one core). Branch fast-forwarded to `directed-burntest` `158c8f02` (the coordinator's merge of R25/NP6 was
  `0619f498`). `-deps-plus-no-medium-path` now takes `false` | `with-deps` | `without-deps` | `true` (both: the
  first meaning, printed as before). (a) On the privileged controls the scopes partition `true`'s failures exactly:
  with-deps 1.68e-3 / 6.8e-4 / 1.70e-3 per run (medium-path-quorum-fixed / privileged-multi-key-fixed keys 2 /
  privileged-epochs-fixed), without-deps 2.78e-3 / 1.60e-3 / 2.78e-3. (b) Harm search with NP6 off, forced fast
  path x NoMediumPath, no faults: **0 failures in 650k without-deps runs (keys 1 and 2), but also 0 in 300k
  with-deps runs (the positive control), so the search is underpowered** (harm < ~1e-5 per run even forced) and
  says nothing about without-deps. Matched pair: genome 0x5F4016C6 fails forced with-deps, passes forced
  without-deps. Fingerprints identical; gates pass; `BurnTest -s 1` 956/0/41/2/1. Next: nothing queued; a powered
  search would need a directed steer (e.g. the finding's gene shape) or ~10 CPU-h.

- **Checkpoint 2026-12-07 (later): Request 25 done and NP6 built and measured** (Results, "Request 25 and NP6";
  Decisions 22; `bench/BC-np6`; ~0.3 CPU-h). `e7ee1b3b`: attribution counting only (medium-path-quorum's set gains
  `FAST_QUORUM_MEDIUM_PATH`; `Propose.mergeDeps` counts any lost dep, `Deps.equals`); the three K3x seeds are now
  `activated true ... attributed yes`; known-schedule Fingerprint `3cf0678e96851ea3 actions e6291bc11ebbdf08`
  (only its activation summary line: TXN_DISCARD_PREACCEPT_DEPS 2 -> 3), the other three identical (Scenario
  `3b97ed3b913d544d`, schedule `0e94702cd5b4de5b`, features `df5d89b621b8416c`: these are HEAD's values, PLAN.md
  section 2 is stale). `a7572526`: rule NP6_DEPS_PLUS_NO_MEDIUM_PATH behind `-deps-plus-no-medium-path` (default
  false); on the finding's reproducer it fires at R's recovery commit. All directed tests, DirectedBurnTest x2,
  WritesTest pass; `BurnTest -s 1` 956/0/41/2/1. **Measured (40k matched runs per config and arm):** OFF 0
  failures in 200k; ON fails 4.45e-3 (medium-path-quorum-fixed), 2.28e-3 (privileged-multi-key-fixed, keys 2),
  4.48e-3 (privileged-epochs-fixed), 0 on track-stable-fixed and control (not applicable). Every sampled failure is
  NP6, on WithDeps and WithoutDeps transactions. **Verdict:** NP6 reports the design deviation (the precondition)
  ~1e3-1e4x more often than the harm, so it must stay off on @control; it is a diagnostic until the user decides
  Request 24. Next: Request 26 (scope NP6 to WithDeps and measure, if wanted).

- **Checkpoint 2026-12-07: the coordinator's urgent diagnosis (gen-6 control failure 0x5F4016C6; K3x cases)
  done, report only** (Results, "Gen-6 control failure"; `bench/BC-g6ctl/FINDING.md`; ~0.1 CPU-h). Branch
  fast-forwarded to `directed-burntest` `1754b749`. **(1) A real safety violation in fault-free Accord**, replaying
  deterministically: `DirectedBurn -config medium-path-quorum-fixed -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7
  -votes 0.5 -gates 0.3 -director schedule -schedule-defaults 6 -genome 1598035654` (also privileged-multi-key-fixed).
  A privileged (PrivilegedCoordinatorWithDeps, fast quorum 4 of electorate 6, rf 7) NoMediumPath read R commits
  locally on the fast path with deps {} and executes without the write W; R's recovery commits it at t0 with the
  AcceptOK-found W merged into its stable deps, so W's later recovery sees no reject and commits W at t0 = 100 <
  200. The paper's medium path (N l.117-125) keeps such deps in dep^+, and S (R l.28-31) would then invalidate W.
  **Forcing TrackStable on the same genome: passes, W Invalidated**; NoMediumPath: fails. Unsafe combination:
  PrivilegedCoordinatorWithDeps x NoMediumPath (drawn by the stock RANDOM config too). NP5 skips NoMediumPath by
  design. **(2) K3x: not nondeterminism** (fresh-JVM replays: fail with the switch on, pass off, every time):
  activation under-counting. medium-path-quorum's switch also enables fast-quorum-medium-path's behaviour, counted
  as `FAST_QUORUM_MEDIUM_PATH` (not in the config's set); discard-preaccept-deps counts only when `txnIdCount`
  changes, missing per-key dep loss in multi-key txns. Requests 24 (decide the finding's handling) and 25
  (attribution fixes). **Sightings** (Decisions 21).

- **Checkpoint 2026-12-06 (later): Requests 17/18 (queue 60, NP5_DEPS_PLUS) read. Verdict: NP5 is clean and
  valuable in sample and within TUNED; no out-of-sample gain on HELDOUT2** (Results, "Requests 17 and 18 read").
  (17) Schedule lines (keys 1, 2): 0 non-clean trials. Scenario "bad 7" confirmed as the coordinator read it: 5 trials
  with over-budget runs (per-run CPU limit, epochs configs; fp7 had 2 and 9 such runs, fp8 3 and 14) and 2 invariant
  detections at keys 2, trial 1, the same genome (run 34633) in control-epochs and privileged-epochs-fixed:
  `Topology 3 is not ready. Current topology 2` from `ShardDurability.ShardScheduler.start` -> `Node.epoch()`;
  replayed at head it fails identically **with `-conformance false`**: the known control-epochs finding
  (`bench/findings/2026-11-20-control-epochs-setDone.md`), not NP5. No conformance detection anywhere. (18) Detected
  trials (TUNED + HELDOUT2, of 64 + 64): base 19 + 43 = 62, prev 31 + 55 = 86, new 36 + 55 = 91. TUNED mean P@120s
  0.30 / 0.48 / 0.56; HELDOUT2 (group) 0.67 / 0.86 / 0.86. The 5 gained TUNED trials: propose-no-mark-unstable
  0/4 -> 4/4 (in sample; MTTD 0.4s; keys 2 0/4 -> 4/4, MTTD 1.2s) and discard-preaccept-deps 3/4 -> 4/4 with MTTD
  77s -> 0.6s (NP5 fires first in all 4; not designed for it; the control passes on the same genome).

- **Checkpoint 2026-12-06: Request 22 read (queue 71, at `b0b64d99`; `bench/BC-tds2`); Request 23 written.**
  **Clean:** with `-data-latency 0.3/1 -data-latency-ms 5/200` and the conformance oracle, the 8 @control configs
  under the schedule director pass 2500/2500 runs each at keys 1 and at keys 2 (40k runs, 0 FAIL lines), and under
  Scenario 1 x 40s each in both modes (~0.6M runs, 0 detections). Funnels (MB arm, keys 2, blind writes, 10k each):
  `replica-execution-detects-fixed` 0 failures (its check catches a future write in 7.25e-2 of runs);
  `replica-execution-detects` 726 failing runs (7.3e-2 per run, the same rate: every opened window fails),
  702 unattributed at that commit (no site-2 counter yet; attributed since `b4545d5d`); the TUNED
  `replica-execution` and its `-fixed` twin both fail 743 runs (7.4e-2), identically, i.e. the harm is the
  configuration both share, so attribution against `-fixed` can never credit the TUNED fault (relevant to the
  user's question on redefining it). **Request 23** (Requests; ~6.2 CPU-h, `bench/BC-tds/r23.sh`): the full
  false-positive run with the timed store on, and replica-execution-detects' detection rate.

- **Checkpoint 2026-12-05 (night): Request 21 done, and site 2 counted** (Results, "The timed data store",
  "Attribution"; `bench/BC-reattr`). (1) `replica-execution-fixed` is out of @control (ungrouped, kept, its description
  and a comment naming it the configuration `Configure.validate` forbids); `replica-execution-detects-fixed` stays the
  valid control. TUNED unchanged. PLAN.md section 5's CONTROL list still names it (the coordinator's file). (2)
  `Commands.replicaExecute` now always evaluates `validateReply` on the fast-apply path and counts a REPLICA_EXECUTION
  activation where it fails under the fault (then fast-applies as before); the fixed path is unchanged. With
  `-data-latency 0.5/1`: MB arm (keys 2, 1000 runs) 72 failures, **all attributed**, each with a site-2 activation;
  NARROW (keys 1, 300) 59 failures, failed|activated 1.00, `-detects-fixed` 0. (3) Attribution check: a
  `KnownDetections.SCHEDULE_PINNED` entry, `replica-execution-detects` `NARROW + SCHEDULE + -data-latency 0.5/1`,
  genome `1592590344`, invariant (`KnownDetectionsTest` checks it detects and passes without the fault). FaultFunnels'
  probe separates the two sites' activations. **Fingerprints identical** (Scenario `3b97ed3b913d544d`, schedule
  `083921c2eb400c45`, known-schedule `89c18d243ec7d15d`, features `f1f395c758d0d96a`: the @control change touches no
  line, as the corpora name their configs); the ten gate tests pass; `BurnTest -s 1` 956/0/41/2/1.

- **Checkpoint 2026-12-05 (evening): the timed data store built (`5d07fb92`); its check stopped at a control
  failure, as instructed** (Results, "The timed data store"; `bench/BC-tds`; ~0.3 CPU-hours). Scenario options
  `-data-latency` (law of a genome's chance per data-store operation) and `-data-latency-ms` (law of the maximum
  delay, default 100): a delayed ListRead/ListWrite runs on the node's scheduler after 1..max ms, outside the store's
  FIFO queue (`TimedDataStore`; Scenario's ListRead now takes the workload's executor, identity unless the option is
  on). Off by default: Scenario, schedule and known-schedule Fingerprints identical; **features `f1f395c758d0d96a`**
  (the new item `data-latency` only: `adcc8aa258e5375a` without it); the ten gate tests pass; `BurnTest -s 1`
  956/0/41/2/1; glossary entry `data-store`. **It opens site 2's window:** `validateReply` in replica execution
  detects a future write in 7.6e-2 of runs (0 in 150k before), and `replica-execution-detects` now fails (invariant
  in `ListUpdate.apply` via `replicaExecuteFastApply`; unattributed only because site 2 has no activation count),
  while `-detects-fixed` passes. **Control finding:** with `-data-latency 0.3/1 -data-latency-ms 5/200`,
  `replica-execution-fixed` fails in **36.6% of runs** (keys 1, 914/2500; keys 2 also, 379 before the stop); the other
  8 controls pass at keys 1 (2500 runs each, conformance on), and control, medium-path-quorum-fixed and
  no-medium-path-fixed at keys 2. Diagnosis (3 reproducers alike): `Commands.replicaExecuteSlowApply` computes the
  writes from the replica's own read, which (delayed) saw a write at or after executeAt, before its status check:
  the race `Configure.validate` names when it forbids ReplicaExecution.ALL without `dataStoreDetectsFutureReads`
  ("the read may race with its own write"). So it is **not a protocol bug: `replica-execution-fixed` is a
  configuration the implementation declares invalid** (my 2026-12-04 note), and the timed store makes that
  visible. Not run (stopped): keys-2 controls after the third, Scenario controls, the detects funnels. **Requests 21
  (the control's fate) and 22 (the remaining check)** below.

- **Checkpoint 2026-12-05 (later): the coordinator's replica-execution funnel task done** (Results, "replica-execution
  with blind writes"; `bench/BC-refunnel`; ~0.3 CPU-hours, one core). **Verdict: neither site's harm is reachable in
  this harness, and `replica-execution-detects` does not change that; no failure in 330k runs.** (1) Site 1 (the
  coordinator's read of a blind write already PreApplied: Redundant instead of a ReadOk with the uniqueHlc) is
  harmless by construction, not by timing: the fixed path reads nothing for a blind write, so a later conflicting write
  applied first (it happens, ~3e-4 per run) cannot matter; the fault can only cost the coordinator its own ReadOk.
  Measured (arm MB, keys 2, ops 1-4, 40k matched runs): activated 1.06e-2 per run; in 423 of 426 such writes the
  coordinator still got a ReadOk from another replica, and in the other 3 the client got RecoveryApplied
  (CheckOnResult), which the verifier accepts. A harm needs an acknowledgement or liveness oracle, not a data-model
  change. (2) Site 2 (a replica's own execution of a non-blind write skips `validateReply`) is reached only with
  writes bypassing the safe store (the detects config): the check runs in 21% (keys 2) / 37% (keys 1) of runs under
  `-detects-fixed` and **never fails (0 in 150k runs)**, while the coordinator's ReadData check does fail
  (6e-4 per run, its race with the replica's apply, guarded in both arms). Why: data reads and writes are tasks on
  the store's FIFO queue; the replica's read is queued when the write becomes ReadyToExecute; a later conflicting
  write waits locally for it, and the one write that skips local waiting (an Apply with READY_TO_EXECUTE,
  `applyDirect`) is sent only to a replica that itself reported every dependency applied (per-node
  `CoordinationFlags`). **Harness change that would open the window:** data-store operations that take simulated
  time and do not keep FIFO order with the store's other tasks (e.g. ListRead/ListWrite on a per-store
  data executor with random latency, as a real store's read stage). General: it affects every read and write path
  (ReadData's listeners and validation, fast reads, ephemeral reads, bootstrap), so it changes all reproducers and
  would need a legacy option value; not built (proposal below, Requests). Probe extended (`FaultFunnels`, measurement
  only, plus a null-by-default `ListData.onValidate` hook); Fingerprints identical. Request 19 (queue 63) can be
  read as a false-positive run; its value arms should show nothing. **Sighting** (Decisions 20).

- **Checkpoint 2026-12-05: not-accept-precommitted re-run with Track A's hold (R56) and SPLIT (R54)** (Results, "(c)
  with Track A's hold and SPLIT"; `bench/BC-naphold`; ~1 CPU-hour, one core). **The funnel stops at step 5 as
  before: 0 of 1.0M runs**. Step 4 (a PreCommitted store with a NotAccept in flight) is unchanged at 1.0-1.4e-4 in
  every arm (M, MH, MHS, MHSA, MHX, MHXA), and every activation is at a store promised beyond. **Missing:** the hold
  releases on R's BeginRecovery reaching r, which makes the NotAccept stale and rejected; X needs it released after
  its own fetch, with R's ballot rounds lost to X (a release AFTER_FETCH coupled to SPLIT's lost ballot fate for the
  same recipient), and a NotAccept holder that is an earlier invalidation. No genome detects. The funnel probe's
  local-activation crash (an artefact counted as an attributed failure) is fixed (`FaultFunnels`, measurement only).

- **Checkpoint 2026-12-04 (later): the coordinator's coverage task (does the list store satisfy
  `dataStoreDetectsFutureReads`?) done, report only** (Results, "dataStoreDetectsFutureReads and the list store").
  **Yes:** per key it stores the latest write's timestamp (with its unique HLC, merged by maximum), every read
  returns it, and `ListData.validateReply` rejects any value at or above the read's unique HLC (asserting the rest),
  which is what `ReadData` relies on when it skips listeners or bypasses the safe store. The flag is already on in
  half of all directed control runs (`burn()` draws it unless overridden), with MAY_BYPASS_SAFESTORE writes in ~1/6;
  only ReplicaExecution.ALL with detection is never run. **Request 19**: a `replica-execution-detects` pair
  (test-side config, an optional fastWriteExecution override in `ProtocolConfig`), its false-positive check (~1.3
  CPU-h) and value run (~1.3 CPU-h). No code changed. **Implemented (coordinator's follow-up) at `197f977e`**:
  the pair (the -fixed one in @control, the fault one ungrouped) and `ProtocolConfig.fastReadExecution` /
  `fastWriteExecution` overrides applied after `burn()`'s draws; adding the configs changes no Fingerprint line
  (all four identical: Scenario `3b97ed3b913d544d`, schedule `083921c2eb400c45`, known-schedule `89c18d243ec7d15d`,
  features `db2959332feafd9c`, as Fingerprint's corpora name their configs explicitly); the nine gate tests pass;
  `BurnTest -s 1` 956/0/41/2/1; smoke clean (`bench/BC-red-smoke`). Request 19 re-pinned there, with
  `-blind-writes 0/0.2/0.5` and a no-blind-writes copy of the check. Branch fast-forwarded to `directed-burntest`
  `b1cd8612` first (for `-blind-writes`). No glossary entry needed (no director option; the glossary has no config
  list); PLAN.md section 5's CONTROL list should gain `replica-execution-detects-fixed` (the coordinator's file).
  Held-out names: a filtered print of FaultBench's group lines showed UNSEEN names on a continuation line, the same
  names PLAN.md section 5 lists; no descriptions or sites.

- **Checkpoint 2026-12-04: the coordinator's task (the not-accept-precommitted search over the recovery-round seeds
  on the near-miss genome `0x5EED1BC9`) done** (Results, "(c), round search"; `bench/BC-napsearch`; ~1.1 CPU-hours,
  one core). New `FaultFunnels -search-schedule` (Decisions 19; measurement only; Fingerprints identical: Scenario
  `3b97ed3b913d544d`, schedule `083921c2eb400c45`, known-schedule `89c18d243ec7d15d`, features `d40cca4b04d9eb60`;
  KnownDetections, DirectedHarness, DirectedBurn x2 pass). **Verdict: not reached; 0 of 1.06M variants reach step 5.**
  The promise half is reachable by round genes alone: a shard-A replica that learns T only from the recovery's Apply
  (the only promise-free source: BeginRecovery, Accept and Commit/Stable raise the promise to their ballot) and X = 7
  PreCommitted with promise ZERO by fetching from it, in ~110k variants. But no variant both sends a NotAccept and
  reaches the recovery's Apply: on this genome the only NotAccept is the original coordinator's ballot-0 proposal,
  sent late only in the liveness tail (which runs only while the outcome is unknown, i.e. before any Apply) or early
  (G6 timeout) before the recovery, which then invalidates. Settling needs a genome whose stale NotAccept comes from
  an invalidation at b1 < b2 (Scenario's route). **For Track A:** the route needs per recipient **two fates in the
  deciding recovery: one shared by its ballot rounds (BR, Accept, Commit/Stable), one for its Apply** (S = lost,
  delivered; X = lost, lost; quorum = delivered, any), plus a per-recipient hold of the earlier NotAccept across the
  recovery's rounds; SHARED cannot express S, FINAL expresses it only at ~p_lost^3 per replica (table in Results).
  Requests 17/18 are queued (queue 60). **Next:** read Requests 17/18; optionally a round search seeded at a genome
  with an invalidation-ballot NotAccept, if Track A's modes produce one.

- **Checkpoint 2026-12-03 (16:00): the coordinator's 14:10 task (achievability funnels for the four TUNED faults
  the schedule director never detects) done** (Results, "Achievability funnels"; `bench/BC-funnels`; ~1.3 CPU-h,
  one core). New tools `FaultTrace` and `FaultFunnels` (measurement only). **Verdicts:**
  (a) **propose-no-mark-unstable: reachable** under the schedule director (F52-TJ-hard's genome under TJ replays at
  head: agreement, attributed); rate ~7e-9 per run (1 in 152M recorded) vs Scenario 2.6e-6. Narrows at an Accept
  round of L that discovers an undecided earlier E (4-9%), then jointly at "a replica holds L Stable without E" and
  "E then decided before L" (each ~2e-4 per run; joint 0 in 120k). Scenario has 5-6x more "E decided before L after
  L's activation". TJ = M at every step. (b) **replica-execution: unreachable in this harness** (ListRead's keys
  always include the written keys, so `unsafeToExecute` is always true and both branches agree; the second site
  needs MAY_BYPASS_SAFESTORE, forbidden with dataStoreDetectsFutureReads false). Its 3 "detections" were
  unattributed (identical on replica-execution-fixed). (c) **not-accept-precommitted: not shown reachable**; the
  binding step is not the fetch gate but the promise: a replica PreCommitted with a stale NotAccept in flight
  (~1e-4 per run, as Scenario's 2e-4) must not have promised the deciding recovery's ballot: 0/12 under the
  schedule director, 2/2 (both detected) under Scenario. Needs per-flow absences of a replica. (d)
  **privileged-multi-key: never genuinely detected** (the 7 recorded are oracle false positives); no harm route
  known; its plausible precondition occurs ~1% of runs without failure: undecided. No current conformance rule
  sees (a), (c) or (d). **Sighting** (Decisions 18). **Follow-ups (evening):** Request 16 done (`c708ca9f`);
  (c)'s hand-built schedule: not settled. Every fetch reply passes on the deciding recovery's promise, so the
  sources must know the decision without that promise (Results, "(c), hand-built schedule"). **Open question 9
  done: NP5_DEPS_PLUS** (the paper's medium-path dep^+; FAULT-tagged; under `-conformance` only): on
  propose-no-mark-unstable 7.2e-3 failing runs per run (was ~7e-9); 0 on 36k short control runs; KnownDetections,
  DirectedHarness, DirectedBurn, ParallelBenchHeldOut pass; Fingerprints identical. **Requests 17 (false positives)
  and 18 (value) are ready.**
- **Checkpoint 2026-12-03 (12:00): Request 15 read** (Results, "Request 15 read"; `bench/BC-proxy`: `f57.py`,
  `run-s5.sh`; ~2 CPU-h, one core). (1) **Within the SEQUENCE family the panel predicts nothing**: its rows are flat
  (rec Q NEITHER 1.04-1.09x across S4bO/TJ/S5/TJC/W12; others within 10-25%) while failing-run rates move 1.6x with
  the crash law (pooled over 4 faults S4bO 143, TJ 142, S5 121, TJC 88, W12 89 per 20M runs); discard's rates differ
  (p 0.005) and rec Q NEITHER is rejected for it; recoveries per run do not explain the effect either. Verdicts
  updated: the panel is a proxy for large structural contrasts only. (2) **Failing-run rates should be the main
  metric**, recorded per seed and analysed as matched pairs (close arms fail on the same genomes), attributed, per
  CPU-hour from the same process, pooled with a fault x arm check; resolution table in Results (independent Poisson:
  1.3x needs ~19M runs per arm for discard, ~57M for the 4e-6 faults, ~38M per arm pooled over 4; 5M resolves ~1.45x
  pooled). Blind spot: faults below ~1e-6 per run. (3) 20 failing runs on 200k matched seeds x 5 arms x 4 faults: all
  activated and attributed; 5 seeds fail in two arms. New `ActivationRates -failures true` (prints each failing seed,
  outcome, attribution; counts unchanged). **Next:** a paired analysis once a queue records seeds; candidate route rows
  for the crash-law effect (recoveries at two or more ballots per transaction; crashed first recovery followed by
  another), if the coordinator wants the panel to see it.
- **Checkpoint 2026-12-02 (22:15): the coordinator's 18:30 task done: RarePanel/ActivationRates validated against
  the hard sets** (Results, "Proxy validation"; `bench/BC-proxy`; ~2.6 CPU-hours, one core, a second for 10 min).
  **Verdicts (9 hard TUNED faults, 12 arms):** predicted: **discard-preaccept-deps** and **medium-path-quorum** by
  `rec Q NEITHER` (pre-specified; b ~1, 60% of the arms' heterogeneity over all arms, 25-40% over the -ops 1-2 arms),
  **recover-accept-skip-wait** by its activation rate (pre-specified; direction only) and by `rec Q NEITHER`
  (exploratory, b 1.8 [0.95, 2.7], 77%); weakly **privileged-skip-earlier-wait** (`rec Q NEITHER` exploratory, C-stbl-c
  over all arms; its arms differ only at p 0.07). **Not predicted: privileged-coord-wp** across workloads (its rows
  rise 4-16x per run with -ops, its detections do not; b 0.3, b = 1 rejected p 1e-5). **Undecidable** (the arms'
  detection rates do not differ detectably): committed-no-wait, recover-await-committed, fast-quorum-medium-path,
  propose-no-mark-unstable, and privileged-coord-wp among schedule arms. **Three cautions for Track A:** (1) activation
  rates are flat (+-15%) across schedule arms and predict none of their gains, except recover-accept-skip-wait's
  direction; (2) pooled over 7 faults the panel rows **over-state the workload arms' gain per CPU-hour ~2x** (W14, W vs
  W12: observed/predicted 0.52 [0.33, 0.82], 0.46 [0.28, 0.74]; observed ratio 0.89 / 0.85, no detectable change);
  (3) **within the SEQUENCE family** (S3N2...W12, where today's choices are), only discard's detections differ
  (p 0.02); nothing is validated there, and the panel's differences between those arms are extrapolations. Step 3:
  `RarePanel -route-rows true` (13 Track C case rows; `14848fe3`); none beats `rec Q NEITHER`; C-rec-8b is the only
  route row with signal (rare). Fingerprints identical to PLAN.md's (Scenario `3b97ed3b913d544d`, schedule
  `083921c2eb400c45`, known-schedule `89c18d243ec7d15d`, features `db29d07e6f632a10`). Request 15 (power within
  SEQUENCE) below. **Next:** as the coordinator directs.
- **Checkpoint 2026-11-30 (evening): the coordinator's 15:30 task (from Track U) done** (Results, "RarePanel and
  Open question 3's funnel"; Decision 17). **RarePanel** (`673a9570`; Fingerprints identical; KnownDetections,
  DirectedHarness, DirectedBurn, ParallelBenchHeldOut pass) is the reusable panel tool. Run on generation 5, P,
  S3N2 and S4b (`bench/BC-panel2`, 844k matched runs per arm). **Open question 3: the harm is unreachable, (a),
  structurally.** Over 102 instances: no X-less fast vote for T inside Q, and q_f > n - |Q| in all, so the upper
  bound on T's X-less fast quorum was below q_f in all. In 306 counterfactual replays that kept T going (coordinator
  alive, PreAccept rest delivered or cut ALL), T fast-committed 21 times, never without X. The delivery fates
  explain why T rarely continues (72/102 coordinator crashes, short cuts, lost rests), not why the harm is absent.
  Proposed: close Open question 3 as a divergence argued safe. Panel: the SEQUENCE arms raise NEITHER quorums
  2.3-2.5x, Q3 2x and U's F7 1.5x; F8 goes from 1 run to 5-6 (p ~0.06); C-rr-4a falls from 16 runs to 4-5.
  **Sighting (2026-11-30):** a `sed` of FaultBench's group lines printed the names (only) of three UNSEEN
  configurations, on a continuation line my filter missed: `recover-await-unstable-dep` (already known), and two
  new to me. No descriptions, switches or sites. Nothing in this task uses them.
  **Next:** Track A may use RarePanel for its screens. A `-keys 2` panel would count C-rr-4a better (the coordinator's call).
- **Checkpoint 2026-11-30 (morning).** Request 14 read (Results): `wp-unreported-then-fast-commit-without-dep`
  0 / 0 over 67 instances of the situation; Open question 3 stays open at low priority. **Hygiene** (`a4f89689`,
  prompted by the third sighting): ParallelBench prints held-out groups (UNSEEN, HELDOUT2) as group scores only in
  `summary.txt`, `-summarise`/`-compare` and its progress lines (`(GROUP) trial k detected`), with no
  per-configuration lines, reproducers or unattributed details, unless `-heldout-details true`; trials.tsv and the
  worker logs keep everything. New `ParallelBenchHeldOutTest` (made-up records; add it to the after-change tests);
  checked on `BC-measure6-new` by counting `h2-` mentions without printing them (0). Fingerprints identical (features
  `cacf02353e4d7f61`, the current baseline); the six tests pass. Not covered: FaultBench's own single-process output
  (per-config lines, e.g. `bench/BC-wp3/*.out` if run on held-out groups) and the worker logs. **Next:** as the
  coordinator directs (candidate: exact boundary count for Open question 3; Track C counters for rare cases).

- **Checkpoint 2026-11-29 (evening).** Open question 3's observations committed (`6896cb54`, conformance-only,
  observed; KnownDetections outcomes unchanged; Fingerprint and tests not run, no CPU free); **Request 14** is their
  run (Requests). No other oracle work without a benchmark seemed worth starting: the remaining open questions (1, 2's
  route keys and coordinator-accepted rejects) need either the authors (drafts in Open question 8) or targeted runs.
  **Next:** read Request 14; then Track C counters on the rare cases if wanted.
- **Requests 12/13 read** (2026-11-29 evening; Results, "Requests 12 and 13"): false positives clean (32.8M runs);
  TUNED P@120s base 0.30, prev 0.41, new 0.47, hard 0.30; HELDOUT2 (group) 47/54/53/54 of 64 trials: the
  out-of-sample gain is all from GENERAL rules; RA2 detects `recover-await-committed` 4/4 in 36-325 runs (base 0).
  Third sighting (HELDOUT2 per-config summary lines) recorded there. Increment 6 merged (`def53b55`).

- **Checkpoint 2026-11-29 (afternoon)**, while queue 43 runs Requests 12/13 at `9cccc36f`/`5ca9d6c4`: Track C's
  **C-stbl-c** counter (`06159f72`, conformance-only; Fingerprints identical; the six tests pass): on short controls
  (`bench/BC-ctl26`, 0 detections) C-stbl-c ~1,400-2,400 and the boundary sub-case C-stbl-c-bc ~300-430 per
  4 CPU-minutes (C-coverage.md, Status). Open questions without benchmarks: 3 sharpened by reading (the
  implementation's report depends on the entry having deps, not on the vote; l.97-100 do need non-coordinators' WP,
  so the divergence stands; settling it is a small targeted run, later); 8 new: drafts of the question to the authors
  (Open question 1) and of the elision remark (Open question 5). **Second sighting** (reading `CommandsForKey`'s
  recovery eligibility, filtered): effect lines of two fault switches (names unknown) were still visible after their
  `activatedIf` lines were removed; I stopped reading there. Filtering `activatedIf` lines is not enough: their
  effect lines survive. **Next:** read queue 43 (Requests 12/13) when the coordinator resumes me.

- **Increment 6** (2026-11-29, fresh session on the cleaned history; Results, "Increment 6"): the user's two decisions.
  (A) **RA1_AWAIT_SUPERSEDED** (general) and **RA2_AWAIT_STABLE** (fault-motivated: `recover-await-committed`),
  RecoverAwait replies checked at the replying replica's stores. RA2 fires on `recover-await-committed` in **~1.1e-2 of
  random generation-5 runs** (239 violations in 20,000 funnel runs; harm 0/20,000, ~1e-7..1e-6 per Track U), and
  on both of Track U's reconstructed genomes at decision 30-57. (B) **provenance tags and `-hard-oracles true`**
  (tags table under Decisions 16): RR8, RA2, ReplicaAgreement's REJECTED check and MaxConflictOracle are off in hard
  mode. Short controls: one false-positive class found and fixed (RA2 on the partial recovery's
  `HasDecidedExecuteAt` wait at `-keys 2`, `bench/BC-ctl24`); after the fix, `bench/BC-ctl25` (keys 2, both directors)
  [see Results]. **Next:** Requests 12 (false positives) and 13 (value), under Requests.
  **Sighting (2026-11-29):** a `grep recover-await` over the test sources printed one FaultBench line with the
  description of an UNSEEN config (`recover-await-unstable-dep`), and a filtered print of `RecoverAwait.onNotWaiting`
  showed the two lines after a removed `activatedIf` (its effect, `witnessed = true`). To keep RA1/RA2 from being fitted
  to it, their deps test is RD3's (written in increment 1: any dep, stable or not), not the implementation's
  stable-dep test. The coordinator may want to discount `@unseen` results of this commit for that fault.
- **Request 11 read** (2026-11-24, at `732fec3a`, loop seed 28; `bench/BC-fp6-*`): **accepted: zero `conformance`
  detections, and no non-clean trial of any kind**, 64/64 trials x 600s (`@control`, 8 configs x 2 trials per arm):
  schedule `-keys 1` 9.5M runs, schedule `-keys 2` 8.0M, Scenario `-keys 1` 11.3M, Scenario `-keys 2` 9.7M; 38.5M
  runs in all. This is the first clean false-positive run at track-A's new defaults and with multi-key controls. It
  covers every rule including RR8 (after the no-op fix `d1174e86`) and RR7 (after `732fec3a`). The `control-epochs`
  bootstrap exception (Request 7, 10) did not recur at this seed. The oracle at `732fec3a` is ready to merge.
  **Next:** step 4 below (multi-shard generator proposals), and the open questions 1-6 as before.
- **Open question 7 resolved** (2026-11-24, `732fec3a`): the RR7 Scenario detections were **legitimate behaviour,
  so RR7 (b) was too strong**: an oracle fix, no finding. The read's t0 votes were cast (1, 5, 6, 7) but only one
  reached its coordinator. The coordinator proposed invalidation itself at ballot 0, and a recovery committed it. The
  write was pre-accepted only after that, so its empty deps are correct. RR7 (b) now stands down once an invalidation
  is chosen. Both genomes pass and fire the new observation; tests pass; Fingerprints identical; short Scenario
  control check clean (`bench/BC-ctl23`). **Request 11 is ready** at `732fec3a`.
- **Request 10 read** (2026-11-24, at `b9ca51b2`; Results, "Request 10"). **False positives: 18 control detections
  in 4 genomes, two classes.** (1) RR8 on earlier transactions accepted as a no-op (10 detections, 2 genomes, schedule
  director, the multi-key configs and `-keys 2` arm): an oracle bug (per-store facts vs per-key NotAccept), **fixed
  in `d1174e86`** (both genomes pass; the in-sample genome still detected). (2) **RR7_REJECT_NOT_FAST under Scenario**
  (8 detections, 2 genomes, single key): **not yet diagnosed** (Open question 7); reproducers in
  `bench/BC-fp5-diag/`. Value: TUNED P@120s 0.28 -> 0.41 (0.45 as measured, less `privileged-multi-key`'s 3 RR8
  false positives), hard configs P@600s 0.19 -> 0.39; HELDOUT2 group 0.71 -> 0.81 (out of sample, no RR8);
  UNSEEN 0.00 -> 0.00; overhead 1-3%. RR8 out of sample: **nothing** beyond its in-sample config. **Next:**
  diagnose the RR7 genomes (first), then Request 11.
- **Merged `directed-burntest` `3a9a3480`** (2026-11-23, `b9ca51b2`, no conflicts): track-A's rework and new
  schedule defaults, `@heldout2`. Fingerprints (conformance off) schedule `d910738ed5a038d7`, Scenario
  `0eb4d766afcbc06c` (as expected); KnownDetections, DirectedHarness and DirectedBurn (twice) pass; `BurnTest -s 1`
  956 / 0 / 41 / 2 / 1. The merge changes `Accept.java` and `BeginRecovery.java` (not read: they may hold `H2_*`
  sites). A short control check at the merge (`bench/BC-ctl22`, schedule, 30s per config) was cut short by machine
  load (load ~5.5 on 5 cores): `control` and `medium-path-quorum-fixed` clean, the rest not run. **Request 10
  revised** for the merge (Requests). Checkpoint: waiting for Request 10.
- **C-rr-4a's absence explained** (2026-11-21; `C-coverage.md`, "Why C-rr-4a is unreached"): real, not the counter.
  The baseline's `-keys 1` (one shard) excludes it structurally. It needs a multi-shard earlier transaction that a
  recovery re-proposes with commit-round deps. General generator directions are listed there for step 4 and the
  participant/quorum review. C-rr-4a's example now names the earlier transaction and its deps (conformance-only).
- **Increment 5** (2026-11-21, `0131b32e`; Results, "Increment 5"): **RR8_OPTIMISED_WAIT**, the optimised W at
  replicas where a privileged coordinator is involved, and a rule id `OBSERVATION_MADE_FATAL` for observations made
  fatal (was `RD3_WAITS`). Clean on `@control` 1 x 30s, both directors (`bench/BC-ctl21`); tests pass; Fingerprints
  identical. In-sample: `privileged-skip-earlier-wait` detected 2/2 within 20 runs (`bench/BC-rr8-psew`). Its
  out-of-sample value is **Request 10** (after Track A's rework). Request 9 read (in `C-coverage.md`).
- **Request 8 read** (2026-11-21, at `07c983be`; Results, "Request 8"): the oracle's only effect on detections is
  RD3 on `recover-accept-skip-wait` (4/4 at MTTD 0.1s in both arms; base 1/4 at 120s, 2/4 at 600s on the matched
  trials). Every other TUNED trial ended identically, at the same run, with and without it (deterministic arms).
  No RR7/RP1/NP*/RD2 detections on TUNED or UNSEEN. TUNED P@120s 0.33 -> 0.37; hard configs P@600s 0.25 -> 0.31
  on matched trials (0.21 -> 0.31 against all 8 stack2 trials, but half of that is the trial subset). UNSEEN
  0.00 -> 0.00. Overhead ~2-3% runs/CPU-s. **`BC-cases`' 3 NP3 and 3 RD2 detections** (request 6, at `1813a65c`)
  are the two pre-fix oracle bugs: replayed at head with the legacy schedule options, all 6 pass, and each fires
  the matching exemption (`np3-recovery-learned-decision` / `commit-invalidate-learned`) on the same transaction
  (`bench/BC-cases-replay`). **Next** (on hold with experiments): the paper's optimised W at replicas where the
  implementation claims to follow it (privileged involvement), the gap that `privileged-skip-earlier-wait` shows;
  Request 9 when re-queued.
- **Request 7 read** (2026-11-20, at `07c983be` = `bench-merge1`: `directed-burntest` + track-A's new defaults +
  `9c099c98`): **zero `conformance` detections** over 16 + 16 trials x 600s (~9.5 x 10^6 schedule and ~1.2 x 10^7
  Scenario runs), including the new director behaviour (direct Recover/Invalidate starts racing live coordinators).
  One control failure that is not the oracle's: `control-epochs` (Scenario) `invariant`, an implementation
  exception in bootstrap (Results, "Request 7"); reproduces without `-conformance`. The outputs carry no
  `rr7-elision-*` lines (ParallelBench workers do not print them); a short control check after the merge
  (`bench/BC-ctl20`) shows them, with no `rr7-elision-wrong-reject-not-durable`. Merged `bench-merge1` (`fecca02c`; code identical to `07c983be`; Fingerprints Scenario `0eb4d766afcbc06c`, schedule `a6980a651f7854fd` =
  track-A's `fd5698da`). **Request 8 is next** (at the merge commit).
- **B1** (rules table): first pass done (below), from one reading pass shared with C. Recovery rules are detailed; the
  PreAccept/Accept/Commit rules are listed with their sources and observability, for increment 2.
- **B2, increment 1** (recovery): `RecoveryConformance` (commits below). Opt-in `-conformance true`; draws nothing
  from any random stream (Fingerprints identical). Clean on short control runs (both directors, all 8 `@control`
  configs) after two oracle fixes; checked on `TUNED` configs in short runs (Results).
- **Increment 2** (resumed 2026-11-19): RD4 (recovery Accept deps), RR6 (WP for privileged coordinators), and the
  normal path's message-level invariants NP1 (Inv 4/7 at ballot 0), NP2 (Inv 5), NP3 (AcceptOK quorum before
  Commit, N l.117-125), NP4 (Inv 10), in `PathConformance` (owned by `RecoveryConformance`, same option); and Track
  C's case counters (see `C-coverage.md`). Clean on short control runs (both directors, all `@control`) after four
  oracle fixes (Results, increment 2). Requests 3 and 4 below.
- **`BC-fp3-scenario`'s NP3 detection diagnosed** (2026-11-19, late): an oracle bug (NP3 did not know that a
  recovery whose replies report the value Stable may commit without an AcceptOK quorum), fixed in `1de88bae`; not
  covered by increment 4. Also C-qi-6 (`9c099c98`). **Request 7 should run at `9c099c98`** (oracle-only changes since
  `90167f7c`). Request 6 (`BC-cases`) cannot answer its case-count question (my specification error: trials.tsv keeps
  no per-feature counts); Request 9 replaces that part.
- **Request 5's RD2 detections diagnosed** (coordinator's urgent item): an oracle bug (ballot-less CommitInvalidate
  attributed to a preempted recovery), not an implementation deviation; the fast path was impossible and the
  invalidation was chosen by a higher-ballot recovery. Details under Results; fix tightened in `90167f7c`; Request 7 is the
  fresh false-positive run. `BC-fp3-scenario` may show the same mechanism (as `BC-ctl9` did under `Scenario`).
- **Checkpoint 4 reached** (fresh session, 2026-11-19): increment 4 committed (RR7, RP1, C-qi cases, the oracle's
  ballot-less CommitInvalidate fix), clean on short control runs; one divergence found and argued safe (Open question 5:
  rejects caused by the implementation's transitive dependency elision contradict Prop. `prop:cond-S`, seen after real
  fast commits on controls; safe because elision requires a durable commit, which the oracle now checks). Requests 7 and 8 below. Request 5 (queued at `1813a65c`) will show RD2 false positives of
  the CommitInvalidate bug (3 already in `bench/BC-fp3-schedule`); please read it as such, or rerun as Request 7.
  Of the uncommitted work found at the start: RR7 and C-qi-1..5 finished and committed; nothing set aside.
- **Checkpoint 3 reached**: increment 3 committed and clean on short control runs; Requests 5 and 6 below.
  Request 3's two control detections (increment 2) were an oracle bug already fixed in increment 3 (diagnosis under
  Results); Request 5 is now the false-positive run for increments 2 and 3 together, at `1813a65c`.
- **Increment 3** (resumed 2026-11-19, after merging `directed-burntest` at `5acb96f7`: A1+A2, increment 1, D's
  DecisionMargins; schedule Fingerprint `d37961608d4d5b0d`): RR3 now reads S per key (the implementation's reading);
  rejects are classified by cause (Open question 2, resolved in part); RD2 covers privileged coordinators (the
  `isCoordIn` boundary clause, l.100) when the coordinator replicates every shard; cases C-rec-8b/8c/9/6b/6c, C-rr-*,
  C-np-* counted; optional per-run case features (`-case-features true`, CASE:<name>). Requests 5 and 6 below.
- **Increment 1 measured** (coordinator, 28eedf1c): no false positives over ~10^7 control runs, both directors
  (`bench/BC-fp-schedule`, `BC-fp-scenario`); RD3 detects recover-accept-skip-wait 4/4 at 120s and 600s (MTTD 0.2s,
  17,245/h vs 5.5/h); all other TUNED detections unchanged within noise; TUNED mean P@600s 0.31 -> 0.36; UNSEEN 0/6.
  Merged into `directed-burntest`.
- **Checkpoint 1 reached** (end of step 2): requests for the false-positive run and the per-rule measurement are under
  Requests. Next (on resume): RD4 (Accept deps), the WP/`isCoordIn` rules for privileged coordinators, then the
  PreAccept/Accept/Commit rules of the normal-path table (Inv 4-7, 10 as message-level checks), and C's case
  counters.

## Decisions

1. **Which pseudocode.** `osdi26/code/alg_*.tex` is the newer version, despite the directory names: its recovery was
   last changed 2026-09-14 (`0fac0df`, "Fix line 83"; `99f3aa6` "Disable the fast path for proxies", 2026-09-08),
   `sosp26/code/alg_recovery.tex` on 2026-04-01. osdi26 has the `optimized` variant (privileged "shard
   coordinators", PreCommit, the medium path, `isCoordIn`, the optimised `W`). Line numbers below are osdi26's
   (`alg_normal_exec.tex` = N, `alg_recovery.tex` = R, `alg_exec.tex` = E); proof = `osdi26/proof.tex` (newer,
   2026-10-27).
2. **Rule forms are implied by both the paper and the implementation's permitted divergences.** Where the two differ
   (`conformance-plan.md` items 3, 3a, 4, 8; privileged coordinators; the medium path; the implementation's
   `PreCommitted`, which is *not* the paper's `precommit`), a rule is weakened to what both require, or the case is
   skipped and counted (`skipped`). Examples: RD1 permits the decision of either the paper's order (maximum ballot,
   then phase) or the implementation's (phase, then ballot: "phase trumps ballot"); RR3 uses the *conservative* S
   (a candidate counts only if its deps lack the recovered transaction for every key, its definition is known, and
   it qualifies both when the request was delivered and when the reply was sent), and reports the converse (a reject
   with no liberal candidate) as an observation, not a violation.
3. **Safety direction first.** Every rule is a precondition of the paper's action that the implementation also
   intends; the converse directions where the implementation is legitimately more conservative (rejects more, waits
   more) are observations only.
4. **Observing the recovery coordinator's own reply.** Self-addressed messages bypass the network. Rather than infer
   them, I added two no-op hooks to main code: `ReplicaEventListener.onLocalRequest(node, request)` and
   `onLocalReply(node, request, reply, delivered)`, called by `LocalDelivery` (the `delivered` flag is false if the
   local delivery had already timed out, so its callback is not told). `ListAgent.testLocalDeliveries` forwards them
   (as `testBranchEvents` does). Behaviour-preserving: Fingerprints identical.
5. **Timing.** Decisions are checked at the next `beforeDecision` (once local work has drained), because a decision
   can be sent from inside the local task that committed what it awaited, before the store's state is written back
   (found as a false positive, below). Reply checks use the state when the request was delivered *and* when the
   reply was sent (intersection), so interleaved local work cannot create a candidate.
6. **Q is the coordinator's quorum, not the replies seen.** A reply counts only if the coordinator still awaits it
   (`DirectedNetwork.isAwaiting`, new): a reply to a request that already timed out never reaches the callback (a
   false positive under the Scenario director, below).
7. **Scope** of increment 1: key transactions (reads and writes) in a single epoch; sync points, ranges, epochs,
   truncation and `Retired` replies are skipped and counted.
8. **Sources (increment 2, per the coordinator):** the latest pseudocode (osdi26) is primary; the TLA+ spec is a
   cross-check only (the local `AccordSpec.tla` lags its notes by two fixes).
9. **Normal-path rules are existential and lenient.** Inv 4/5/7 say "there exists a quorum of PreAcceptOKs such
   that ...", so NP1/NP2 count, per shard, the replies the coordinator received that satisfy the condition; deps
   containment is per transaction for any key. Implementation differences handled (each found as a false positive,
   Results): a privileged coordinator pre-accepts itself without a local PreAccept (its vote is implicit); a
   replica may elide a decided (or invalidated) earlier transaction from later deps (transitive coverage, as
   `ReplicaAgreement` accepts); a coordinator may commit at ballot b without an AcceptOK quorum when it learns the
   value is already committed (`AcceptRedundant`, or a Commit/Apply/Read sent at a lower ballot: Commits are
   ballot-monotone, `conformance-plan.md` #4).
10. **Violations** are `RecoveryConformance.Violation` (an `AssertionError`), thrown at the next decision; FaultBench
   classifies them as `conformance`.
11. **RR7 (increment 4) reads Prop. `prop:cond-S`/`prop:coord-reject` as a timeless statement**: a pre-accepted
   replica's reply that rejects the fast path (`supersedingRejects`) claims the fast path cannot have been taken. So it
   is a violation if, before or after the reply, (a) the original coordinator commits on the fast path
   (`StableFastPath` at ballot 0 and t0, as `Commit` or `StableThenRead`), or (b) the t0 votes cast by electors
   (PreAcceptOKs sent, delivered or not; conservative: a privileged coordinator's implicit vote is not counted) form a
   fast quorum in every shard of the route. (b) needs no coordinator to finish, so it sees far more cases than (a).
   This is the direct test of the implementation's extra rejects (route key, unstable dep, earlier accepted): whatever
   the cause, the conclusion must hold.
12. **Rejects that the implementation's transitive dependency elision may explain are reported, not failed**
   (observations `rr7-elision-reject`, `-after-fast-commit`, `-with-fast-quorum`; the last two can be made fatal with
   `-Daccord.directed.conformanceFatal=...` to get reproducers). Liberal test: some transaction held by the replica
   that may supersede us (accepted or decided, later t0 or executeAt, not a stable dep at all its keys) reaches us
   through deps known at any node, and id is committed at some node (elision needs that). They contradict Prop. `prop:cond-S` (Open question 5, a finding), but they occur on
   controls (~1 per 100 CPU-s under `Scenario`); they are safe by the durability guard, which is checked instead
   (Open question 5). RR7 proper covers the rest.
13. **RP1** (N l.57; R l.65/l.100: `shardCoord(id, S)` is a replica of S): the implementation has one coordinator for
   all shards, so a privileged transaction's coordinator must replicate every shard of its route. Checked once per
   transaction, at its coordinator's first Commit with a route or at its first recovery decision.
14. **Diagnosis aids:** `-Daccord.directed.conformanceLenient=<RULE,...>` reports those rules' violations as
   observations (`lenient:<RULE>`) so a run continues (e.g. to see whether a harm oracle later fires); failure messages
   of RD2 (invalidations) and RR7 now name the shards, slack, awaited transactions' states and the candidates' deps.
15. **RA1/RA2 (increment 6): RecoverAwait replies.** R l.116-131: the recovery waits until each W member is
   committed at `cbal >= b'` (b' its highest ballot reported in Q, l.111) and proposes t0 only if none supersedes
   (l.126: noop, ts' < t0, or id in dep'). The implementation delegates the test to the replica (`RecoverAwait`), which
   answers Accept/Reject/Unknown, so a replica's Accept is the claim "committed without superseding". Checked once
   local work has drained after the reply, at each store of the replier that owns the awaited transaction in the
   request's scope: **RA1** (general): no decided record (PreCommitted/Committed/Stable) with ts' > t0 lacking id;
   **RA2** (fault-motivated): for W proper (earlier, simple wait), an Accept resting on the deps clause needs those
   deps stable, because only commits at `cbal >= b'` carry the final deps (Invariant `inv:stbl-cmt-ms-t`), the
   request does not carry b', and the implementation prefers phase over ballot (permitted #3; `Recover`'s own TODO
   says it must therefore wait for Stable). Protects the proof of Invariant `inv:stbl-ms-t`, case (c) slow path,
   "q sends RecoverOK after AcceptOK": the slow-path transaction (T_E) is in the recovered one's W at ballot b_q, the
   recovery waits for a commit at > b_q, which then has the final deps D, so id (T_L) is in D. A commit below b_q
   (Track U's route: Committed at b_0, re-proposed at b_1 without T_L) breaks exactly that step. Scope: plain key
   transactions, one epoch; only the waits whose answers decide (Until `HasStableDeps`, `HasCommittedDeps`,
   `CommittedOrNotFastPathCommit`; RA2 not for the last, WP's wait, as l.109 adds WP members at ballot 0, so any
   commit qualifies); not `awaitPartialSimple`'s `HasDecidedExecuteAt` wait, whose answer is unused (the false
   positive of `bench/BC-ctl24`). The deps test is RD3's (any dep; see the sighting under Status). Diagnosis
   observations split RA2 by the paper's own form: `ra2-commit-below-a-higher-accept` (the commit is below some
   ballot the transaction is accepted at anywhere: l.120 would not count it) vs `ra2-commit-at-the-highest-ballot`;
   undecided records behind an Accept are observed (`ra-accept-undecided`), not failed.
16. **Provenance and hard mode (increment 6).** Every conformance `Rule` carries a `Provenance`: GENERAL (from the
   rules tables, worked through handler by handler from the pseudocode and proofs) or FAULT (written after a
   specific known fault showed the gap; `Rule.motivatedBy` names it). `-hard-oracles true` (`ScenarioOptions.hardOracles`,
   printed in reproducers) turns the FAULT features off: their conformance violations become observations
   (`hard:<RULE>`), ReplicaAgreement skips its REJECTED check, and MaxConflictOracle is not attached. Caveat: the
   TUNED faults' names and descriptions were known when increments 1-4 were written, so GENERAL means "from the
   rules table, not prompted by a fault", not "written blind". The tags:

   | feature | provenance | motivated by / note |
   |---|---|---|
   | RR1, RR3, RR4, RR5, RD0, RD1, RD2, RD3 (increment 1) | GENERAL | rules table; RD3's one detection (`recover-accept-skip-wait`) was found afterwards, in a TUNED sweep |
   | RR6, RD4, NP1-NP4 (increment 2) | GENERAL | rules table |
   | RR7, RP1 (increment 4) | GENERAL | RR7 from Open question 2 (the implementation's extra rejects); RP1 from the table |
   | RR8 (increment 5) | **FAULT** | `privileged-skip-earlier-wait` (its miss in Request 8 prompted the rule) |
   | RA1 (increment 6) | GENERAL | l.120 at the replica; written with RA2, at the user's request, but not for a fault's case |
   | RA2 (increment 6) | **FAULT** | `recover-await-committed` (the user's decision after Track U's R6) |
   | `OBSERVATION_MADE_FATAL`, `-Daccord.directed.conformanceFatal/Lenient` | DIAGNOSIS | off by default; not usable in ParallelBench workers |
   | the exemptions (e.g. `np3-recovery-learned-decision`, `commit-invalidate-learned`, RR7's elision class) | (none) | they remove false positives, so add no detections |
   | ReplicaAgreement, REJECTED executeAt check | **FAULT** | `rejected-no-medium-path` (checkpoint 14: "written for it") |
   | MaxConflictOracle | **FAULT** (conservative) | written with the epoch faults (its javadoc cites `max-conflict-ignores-newer-epoch`); no detection so far |
   | ChosenValues, ReplicaAgreement's other checks, the verifier, liveness (`-liveness-detects`) | GENERAL | judged from their descriptions (not my code); the coordinator may know better |

17. **RarePanel (2026-11-30; the coordinator's task, reassigned from Track U).** A measurement tool, not an oracle:
   `RarePanel -configs @control -seconds S -arms "name=<schedule-params>|..." -details <file>` runs the same genome
   seeds in every arm, interleaved (seed i in all arms, then i+1; configuration i mod the list), always with
   `-director schedule -conformance true`; shared options default to Request 14's (`-keys 1 -ops 1-2 -rf 5,5,5,7
   -electorates 0.7 -votes 0.5 -gates 0.3`; any other option is passed through). `-seconds` bounds each arm's run
   CPU (`Result.cpuNanos`, excluding the panel's own analysis and counterfactual replays). Rates: per run (Wilson
   95%) on runs with the situation, per CPU-hour of runs (Poisson 95%, Wilson-Hilferty). Rows (fixed in
   `RarePanel.ROWS`, so arms compare like for like): Open question 3's situation, its harm, and two funnel steps;
   `wp-not-reported-after-later-vote`; C-stbl-c and -bc; NEITHER-coordinator recovery and invalidation quorums
   and two NEITHER sub-cases (QuorumParticipation via `QuorumAudit.Audit`); Track U's F2, F5-F8 computed without
   the fault (F3/F4 are the fault's branches; skipped, so F5 is "F2 and some unstabilised Commit(b0, T_E)", a
   superset of U's F5); C-rec-8c, C-rec-9, C-rr-4a. Measurement support: `Round.notes` (the levels engine's cut
   level, head, reply level, per-recipient late fates, sequence segments as drawn and as fired; never read by the
   director), `RecoveryConformance.onUnreportedWp`. Fingerprints identical (`673a9570`). **Only privileged
   configurations reach Q3** (`medium-path-quorum-fixed`, `track-stable-fixed`, `privileged-multi-key-fixed`,
   `privileged-epochs-fixed`): Unoptimised `control` gave 0 in 173k runs, so a Q3-only screen should list those.

18. **Achievability funnels (2026-12-03).** Per fault, a chain of observable steps from its switch and its
   detecting reproducers (traced with `FaultTrace`), checked on each fault's reproducer (the probe must pass every
   step there) before measuring. Chains are per transaction or pair; marginals separate the parts. Rates are
   reported with the step factor, and a director contrast (Scenario) where it detects. The tools change nothing in
   runs. **Sighting (2026-12-03):** printing `Commands.maybeRejectAccept` (for not-accept-precommitted's switch),
   my filter (`grep -v 'h2_'`, case-sensitive in that command) let through the condition line of an `H2_02`
   switch (a ballot comparison on non-NotAccept Accepts). Nothing in this task uses it; HELDOUT2 results of later
   oracle work that touches Accept ballots should be read with that in mind.
19. **Round search (2026-12-04).** `FaultFunnels -search-schedule F [-search-keys R] [-search-targets T]
   [-search-salts S] [-search-steps N] [-search-seed s] [-search-restart K] [-search-out D] [-search-list true]`:
   hill-climbing with neutral drift over the genes of one schedule's rounds on one genome (each step 1-2 changes:
   a field stepped as `LEVELS_ROUND` does, `Mutations.mutateRound`, or 1 in 3 a fresh draw from the schedule's
   distribution, `Mutations.redrawRound`; or a salt redrawn), scored by the probe (`Probe.score`, sub-goals per
   fault) after per-recipient targets. Restarts from the base after K steps without a gain. Measurement only: the
   `levelsRound` operator was split into `mutateRound` with identical draws, and `RoundEngine.openedRoundKeys` /
   `computedKeyOf` only read keys the engine computed; Fingerprints identical. ~370 replays per CPU-second on this
   genome. Not fault-specific steering of any generator: it is a construction tool for one reproducer question.
   **Sighting (2026-12-04):** a filtered print of `Commands.commit` showed an empty block (`{ }`) where an
   `activatedIf` line had been removed, in the StableFastPath-after-promise branch; no condition or effect visible.
   Nothing here uses it.

20. **replica-execution funnel (2026-12-05).** The probe serves all four replica-execution configs (fault, -fixed,
   -detects, -detects-fixed), so the window of site 2 is counted under the fix (`ListData.onValidate`, test-only,
   null by default: every `validateReply` that can detect, with its caller found by stack walk), where a failed check
   is exactly where the fault would apply with wrong data. **Sighting (2026-12-05):** a `grep READY_TO_EXECUTE` over
   the main sources printed one `CommandsForKey` line naming an `H2_22` switch beside a TUNED fault's activation
   (no condition or effect). I did not read further; nothing here uses it.
21. **Gen-6 diagnosis sightings (2026-12-07).** (a) Filtering `activatedIf` lines does not hide a fault branch's
   body: printing `Shard.fastQuorumSize(FastPath)` showed one branch's body (an alternative quorum formula without
   the `+1`), and `Recover.java` ~l.526-530 / `Propose.onAccepted` ~l.175-181 bodies (TUNED medium-path faults). (b)
   Printing `ProtocolModifiers` l.745-770 to read one comment showed the **descriptions of 11 fault switches**
   (persistInsufficientEpochsIsFinal ... propagateDefinesAtZeroBallot), just above the held-out-set-2 marker (no H2
   names). I do not know which, if any, are UNSEEN; I used none. (c) For the K3x attribution I read, deliberately,
   the activation sites of two TUNED faults (`Propose.mergeDeps`/`mergeNewDeps`, `Propose` l.93-94/177-181,
   `ProtocolModifiers` l.794-808). Nothing in the oracle or the director changed.
22. **Request 25 and NP6 (2026-12-07, approved by the coordinator).** (1) Attribution: medium-path-quorum's set
   gains `FAST_QUORUM_MEDIUM_PATH` (explicit, not a generic "count by enabled switch", which would also reach
   held-out configs blindly); `Propose.mergeDeps` counts on `!merged.equals(newDeps)` (main code, instrumentation
   only; the coordinator's "test-side only" read as "no behaviour change"). (2) NP6 is a separate rule
   (`NP6_DEPS_PLUS_NO_MEDIUM_PATH`, so its rate is separable from NP5), scoped to NoMediumPath transactions with a
   privileged fast path (either privileged variant; Unoptimised NoMediumPath is the paper's unoptimised protocol,
   which merges AcceptOK deps legitimately); tagged GENERAL (motivated by a found bug, not an injected fault);
   option `-deps-plus-no-medium-path` (default false, printed only when true). Skip counters for the default path
   unchanged. **Sighting:** a grep of FaultBench for three control configs printed lines 274-275 and 310-311: the
   name and description of `recover-rejects-for-non-elector` and four epoch-config names
   (max-conflict-ignores-newer-epoch, max-conflict-epoch-major-merge, persist-insufficient-epochs-final,
   invalidate-requires-promises). Unknown whether UNSEEN; unused. From now on I avoid the ProtocolModifiers
   comment block (l.~700-800) and print FaultBench lines only by exact config name.
23. **Sighting and temporary instrumentation (2026-12-08 night).** Printing `ReadData` l.392 (with fault names
   masked) showed `Faults.replicaExecution` in `actionFor`'s OBSOLETE condition (a TUNED fault's switch). For the
   diagnosis I added trace lines to `ReadData.read`/`readComplete` and the `StableThenRead` constructor, ran the
   reproducer, and restored both files from copies (tree clean, rebuilt, reproducer re-checked); nothing committed.

## The rules

Observability: **pkt** = from messages (`ProtocolModel`, the request/reply objects); **loc** = from a replica's local
state (`LocalCommands`); **hook** = local deliveries via the new hooks; **no** = not observable without more
instrumentation. Status: **oracle** = checked by `RecoveryConformance` (rule id); **inc2** = planned next increment;
**permitted** = known divergence (`notes/conformance-plan.md` # or memo); **finding?** = divergence not in the notes
(see Open questions).

### Recovery: BeginRecovery handler (R l.20-53; Lean `applyRecoverGate`, `recD`, `recS`, `recW`, `recWP`)

| rule | source | implementation | observability | status |
|---|---|---|---|---|
| join b only if `bal < b` | R l.21; Lean `applyRecoverGate` | `Commands.recover` → `RejectedBallot` | loc (promised at delivery) + pkt/hook (reply) | oracle **RR1** (Ok ⇒ prior promise ≤ b) |
| `bal := b` | R l.23 | `Commands.recover` | loc | not checked (low value) |
| D: own deps ∪ conflicts with `t0' < t0` if init/preaccept | R l.25-32 | `applyInternal`: `LatestDeps`, `SynchronousDepsCalculator` | pkt (reply `deps`) + loc | not checked at the replica; used by RD4 |
| adopt payload if init | R l.30 | `Commands.recover` (pre-accepts) | loc | not checked |
| S (superseding) non-empty ⇒ reply rejects | R l.34-35, l.49; Def. 1 (`recovery.tex`); Prop. `prop:cond-S` | `Visitor.visit` per key: `IS_NOT_PROPOSED_OR_STABLE_DEP` → `supersedingRejects` | loc + pkt/hook | oracle **RR3** (per key since increment 3: a candidate lacking us at some shared key its deps cover; still restricted to the transaction's own keys, definition known, and stable between delivery and reply) |
| reject ⇒ S non-empty | (converse) | the implementation rejects more: (a) per key; (b) at route keys the transaction does not access (a home key); (c) a dep present only as UNSTABLE (found by an Accept round) does not count as witnessing; (d) an earlier transaction accepted to execute after t0 without depending on us (l.39-41 would wait) | loc + pkt | observations `reject-route-key`, `reject-unstable-dep`, `reject-earlier-accepted`, residue `reject-without-superseding`/`reject-other` (Open question 2) |
| W (potentially superseding, unoptimised: accepted, `t0' < t0 < ts'`) reported, unless rejecting | R l.39-41 (non-optimised clause); Def. 2 | `Visitor.visit`: `RECOVER_REPLY_WAIT_ACCEPTED`, `..._WAIT_UNSTABLE_DEP` → `simpleWait` | loc + pkt | oracle **RR4** |
| W (optimised: every undecided earlier conflicting txn, any phase) | R l.41 (`optimized`); Lean `recW` ("what makes the medium path safe") | waits for earlier pre-accepted only if a privileged coordinator is involved (`RECOVER_REPLY_WAIT_PRIVILEGED`) | loc + pkt | oracle **RR8** where either transaction has a privileged coordinator (increment 5: pre-accepted or accepted-noop, definition known; earlier *accepted* with ts' < t0 is not waited for by the implementation in any case, not checked); unprivileged: **finding?**, observed only (C-rr-7, Open question 1) |
| WP: later pre-accepted txns whose coordinator's deps lack us | R l.44; Lean `recWP`; Prop. `prop:coord-reject` | `supersedingCoordRejects` (`IS_NOT_COORD_DEP`, `SELF_COORD` not voted; `PrivilegedCoordinatorWithDeps` only) | pkt (D0 from the PreAccept the replica received) + loc | oracle **RR6** (replicas that voted t0 for it; see Open question 3) |
| reject ⇒ the fast path was not taken: no fast commit by the original coordinator, no fast quorum of t0 votes cast | Props `prop:cond-S`, `prop:coord-reject` | `supersedingRejects` | pkt/hook (votes, commits) + loc (elision class) | oracle **RR7** (increment 4; the transitive-elision class is a **finding**, observed only: Open question 5) |
| reply reports `abal, ts, phase` (and `isCoordIn`) | R l.49-51 | `RecoverOk(status, accepted, executeAt, ...)`, merged over stores (`reduce`) | pkt/hook + loc | partly: RR5 |
| a pre-accepted replica reports the ts it voted | R l.42 + l.51 (durability, `conformance-plan.md` §7) | `RecoverOk.executeAt`, `selfAcceptsFastPath` vs earlier `PreAcceptOk.witnessedAt` | pkt/hook | oracle **RR5** (unprivileged only) |

### Recovery: coordinator (R l.57-150, `HandleRecoverOK`/`HandlePostWaiting`)

| rule | source | implementation | observability | status |
|---|---|---|---|---|
| decide only with a recovery quorum Q (n−f per shard) | R l.59 | `RecoveryTracker` (`recoveryQuorumSize`) | pkt/hook (replies the coordinator still awaits) | oracle **RD0** |
| U = max `abal`; stable/commit/accept(precommit) in U ⇒ commit/accept its `(t, D)` | R l.61-85 | `Recover.recover`: `maxAccepted` (phase first, ballot within Accept/Commit phases) | pkt | oracle **RD1** (paper's or implementation's choice; invalidated/accepted-invalidate ⇒ invalidate) |
| phase trumps ballot in choosing U | — | `Status.max` | — | permitted (`conformance-plan.md` #3) |
| privileged coordinator in Q (no accept/commit in U) ⇒ invalidate | R l.88-92 | `RECOVER_REJECT_COORDINATOR_IN_QUORUM` | pkt/hook | oracle **RD2** (no t0 proposal) |
| fast-path condition fails in some shard ⇒ invalidate | R l.94, l.145-147; Inv. `inv:fast-cond-rec` | `RecoveryTracker.inferFastPathDecision` (`rejectsFastPath` over electors) | pkt + topology | oracle **RD2** (both directions, unprivileged; electorates generalise `e`) |
| any reply rejects, or WP elector outside Q at the boundary ⇒ invalidate | R l.97-103; Prop. `prop:coord-reject` | `supersedingRejects`, `extraRejects` (an unwitnessed coordinator outside Q counts as one reject) | pkt | oracle **RD2** (rejects ⇒ no t0; unprivileged: invalidate only if one of these, or an awaited txn may supersede) |
| `isCoordIn` boundary clause (`|Q∩S| − e + 1`) | R l.65, l.100 | `extraSelfVotes` / `coordinatorAcceptsFastPath` (a coordinator outside Q whose vote no reply reports counts as one reject) | pkt | oracle **RD2** (privileged, when the coordinator replicates every shard; both directions) |
| wait for W (committed at `cbal ≥ b'`): any superseding ⇒ invalidate; all not ⇒ Accept(t0, ∪dep_q, tx) | R l.109-131 | `awaitSimple(HasStableDeps)`, `awaitSupersedingCoord`, `RecoverAwait.onNotWaiting`; `Unknown` ⇒ retry at a new ballot | loc (records of awaited txns) + pkt | oracle **RD3** (t0 proposed ⇒ every reported earlier W member committed somewhere invalidated, before t0, or depending on us); ballot condition not checked |
| wait for Stable rather than Committed deps | R l.120 says committed | `HasStableDeps` (TODO in `Recover`) | — | permitted (stronger); its converse (Accept on Committed-only deps for W proper) is **RA2** |
| RecoverAwait reply (the replica's half of the wait): Accept only if committed without superseding, on final deps | R l.111, l.120, l.126; Inv. `inv:stbl-cmt-ms-t`, `inv:stbl-ms-t` | `RecoverAwait.onNotWaiting` | loc (replier's stores, after drain) + pkt/hook (request, reply) | oracle **RA1** (decided record superseding), **RA2** (W proper: deps not yet stable) (increment 6) |
| late RecoverOK outside Q may short-circuit the wait | R l.133-139 | not implemented | — | permitted (fewer behaviours) |
| from all-pre-accepted replies, propose only t0 or noop | R l.108-147 | `propose(SLOW, txnId, ...)` | pkt | oracle **RD2** |
| Accept(t0) deps ⊇ ∪ dep_q | R l.128; Inv. `inv:slow-ms-t` (7) | `LatestDeps.mergeProposal` | pkt | oracle **RD4** (each reply's deps, via `mergeProposal` of that reply alone, within the union of the Accept(b)s sent) |
| decide a payload only if circulated in own MRecover | `conformance-plan.md` #2 (restart rule) | restarts on payload discovery | pkt | permitted (model gap) |

### Normal path (for increment 2)

| rule | source | implementation | observability | status |
|---|---|---|---|---|
| PreAccept only if `bal = 0 ∧ phase = init` | N l.31; Lean `applyPreAcceptGate` | `Commands.preaccept` (promised check; `STABLE_FAST_PATH_AFTER_PROMISE`) | loc + pkt/hook | inc2 (no fast `PreAcceptOk` after a recovery promise) |
| PreAccept ts = max(conflicts' ts) + 1 or t0 | N l.33, l.42 | `maxConflicts`, `PREACCEPT_VOTE_*` | loc (max conflict) + pkt | inc2 (vote t0 only if no conflicting ts ≥ t0 known; "expired" votes permitted) |
| PreAcceptOK deps D = conflicts with `t0' < t0`; order of votes | N l.37, l.50; Inv. `inv:preacc-order` (10) | `PreAccept.calculateDeps`, `maxConflicts` | pkt/hook (keys from the PreAccept received) + loc | oracle **NP4** (undecided earlier-voted conflicting txns with vote < t0' are in D'; no vote below an earlier-voted conflicting t0'; conflicts symmetric by `witnesses`) |
| fast path: fast quorum (n−e, electors) of t0 votes ⇒ commit t0, D = ∪D_q | N l.66-71; Inv. `inv:fast-ms-t` (5) | `CoordinatePreAccept`/`ExecuteFlags` | pkt/hook | oracle **NP2** (StableFastPath at 0: per shard ≥ fq electors' received t0 votes with deps within D) |
| privileged: shard coordinators ⊆ Q | N l.57 | privileged fast quorum sizes | pkt + hook | inc2 |
| privileged: `shardCoord(id, S)` replicates S, for every S of the route | N l.57, R l.65 | `TopologyCollector.BestFastPath`/`SupportsPrivilegedFastPath` (single key, coordinator an elector of its shard) | pkt (route) + topology | oracle **RP1** (increment 4) |
| else Accept(0, max t_q, ∪D_q) | N l.75; Invs `inv:zero-ms-t` (4), `inv:slow-ms-t` (7) | `Propose` | pkt/hook | oracle **NP1** (t ≥ t0; per shard ≥ slow quorum of received replies with t_q ≤ t and deps within D) |
| Accept gate `bal ≤ b ∧ (b=0 ⇒ preaccept) ∧ (abal = b ⇒ not committed)` | N l.101 | `Commands.accept` (phase trumps ballot) | loc + pkt | inc2 (Ok ⇒ promise ≤ b) |
| AcceptOK deps = conflicts with `t0' < ts` | N l.110 | `Accept.apply` | loc + pkt | inc2 |
| AcceptOK quorum ⇒ medium (ts = t0: Commit+Stable, D, D+) or slow commit | N l.117-125; Invs 6, 14 | `Propose` → `Stabilise`/`Commit` | pkt/hook | oracle **NP3** (Commit at b after Accept at b: AcceptOK quorum received, same executeAt; skipped if the value was known committed) |
| Commit gate (`bal ≤ b` relaxed) | N l.130; `conformance-plan.md` #4 | `Commands.commit` | loc + pkt | permitted (#4) |
| Stable only after CommitOK quorum (slow) | N l.149-153 | `Stabilise` | pkt | inc2 |
| Agreement/one value per ballot (Inv 11, 13) | proof | — | pkt | covered by `ChosenValues` (harm-level) |
| execute when deps committed/stable and earlier executed | E l.8-14 | `Commands.maybeExecute` | loc | covered by `ReplicaAgreement`/verifier |

## Results

### Request 30 (b) (approved 2026-12-09; partial; `bench/BC-r30`)

See Status and `bench/BC-r30/NOTES.md`. Denominators (privileged-epochs-fixed keys 2, ~3.3k runs each, with and
without `-data-latency`): StableThenRead(StableFastPath) ~190-250 reads, **never cross-epoch and never by another
node**; cross-epoch reads are StableSlowPath (~460-880) and recovery StableWithTxnAndDeps (by-other ~20). Steered
options (`-keys 1 -ops 2-2 -recovery-coordinators 1 -epoch-changes 1`) did not change that. Local exploration of
the reproducer genome without `-data-latency` (`-explore 2000`, 1, 2, 4, 8 flips, precondition fatal): 0 hits.
The probe's forced runs reach backlog execution of the cross-epoch W by nodes 5, 3 and 7, but each reads only
itself (LocalExecute), so no remote StableFastPath and no slice; this confirms the timed store's role (a slow
self read makes B contact remote replicas) and leaves an unavailable self read as the fault-free route.

### Request 29 (approved 2026-12-09; `97f979c6`, `bench/BC-r29`)

`ReadSliceObserver` (owned by RecoveryConformance, so `-conformance` only; observations, never rules): it learns each
transaction's read keys as the union of the txn slices in PreAccept, BeginRecovery, Commit and ReadData requests, and
on each ReadData to replica n computes the expected keys (read keys in the request's scope that n owns at executeAt's
epoch). Observations: `read-slice` and `read-slice:<kind>` (denominators), `read-slice-omits-executed-read-key`
(precondition), `...-then-read-ok-lacks-it` (harm: a ReadOk without an omitted key, not reported unavailable),
`read-ok-lacks-executed-read-key-otherwise` (control). Remote replies are matched by (coordinator, request id,
replica); local reads through `onLocalReply`. Sanity on the reproducer (`-Daccord.directed.conformanceFatal=...`): the
harm fires exactly as diagnosed (`[1,90,194(KW),6] at [3,101,0,6] to 7 by StableThenRead(StableFastPath): slice read
[] omits [57116:0] of expected [57116:0]; ReadOk lacks [57116:0] (data {}, unavailable null)`); the control does not.

Measurement (FaultBench, Scenario director, one 200 s trial per cell, the reproducer's options; table in
`SUMMARY.md`): **0 preconditions, 0 harms, 0 control misses** in 62,555 runs without `-data-latency` (95% upper bound
4.8e-5 per run) and 79,187 with it (3.8e-5). `read-slice` occurs in ~0.5-5% of runs, but those slices are full
(StableWithTxnAndDeps, ReadTxnData); StableThenRead(StableFastPath) with a slice occurred 0 times in 10,057 runs with
per-kind counts. Both keys-1 no-latency cells stopped at the known control-epochs setDone finding (genome
6530937337742610971, the same loop seed). **Reading:** the precondition is not more common than the harm (with the
timed store ~1e-5); the rare event is reaching a StableFastPath stable read whose `HasNewlyOwnedTxnRanges` slice is
non-null (txnId's epoch is not the coordinator's current epoch and the replica gained ranges), and it then omits the
keys the replica owned at txnId's epoch, which the replica reads from the slice instead of its own definition. So a
passive counter cannot confirm the bug fault-free at this budget; a powered check would have to steer toward that
path (a recovery or late execution sending StableFastPath across an ownership change), or construct it directly.

### Request 28 (a) and (c) (approved 2026-12-09; `2da8878f`, `bench/BC-r28`)

**(c)** `ListRead.read` computed `safeStore.unsafeToReadAt(executeAt)` inside the chained closure, which runs as a
later store task or, with `-data-latency`, on the node's scheduler after a delay, outside the task in which the
SafeCommandStore is valid. It is now computed before the chain (the closure keeps only the ListStore and the
ranges; `unavailable` only decides whether `ListStore.get` checks read access). Fingerprints identical (Scenario
`3b97ed3b913d544d`, schedule `0e94702cd5b4de5b`, known-schedule `3cf0678e96851ea3`, features `df5d89b621b8416c`);
DirectedBurnTest, DirectedHarnessTest, KnownDetectionsTest pass; `BurnTest -s 1` 956/0/41/2/1. The
5467270987498213525 reproducer (`bench/BC-tdsord/repro.args`) fails identically after the fix (same 425-line
output, `ListUpdate.apply` line 81), so the hazard is not its cause.

**(a)** Fault-free search without `-data-latency` (`bench/BC-r28/SUMMARY.md`, `search.sh`): Scenario director, 300 s
trials, the original options otherwise (`-ops 1-2 -rf 5,5,5,7 ... -blind-writes 0/0.2/0.5 -conformance true`).
keys 1: 0/6 trials, 299,033 runs; keys 2: 0/6 trials, 144,296 runs, 13 over-budget runs (the known inconclusive
kind). No failure, so no reproducer. **Null and underpowered:** with the timed store the same keys-2 configs failed
this way once in 112,081 runs (~1e-5); 0 in 144k bounds the rate without it at < 2.1e-5, so it neither confirms the
bug occurs without the timed store nor shows that it needs it. The diagnosis's argument stands (the slice
substitution in `ReadData.read`/`unsafeToExecute`, `partialTxn != null ? partialTxn : command.partialTxn()`, does not
use the delay; the delay only shapes the schedule that makes node 3's recovery re-read from node 7 with a slice).
A powered check would count the precondition, not the harm (Request 29).

### R69 review and genome 5467270987498213525 (the coordinator's task, 2026-12-08 night; `bench/BC-tdsord`)

**(1) R69's `ReplicaAgreement.checkData` change** (`4d6ef1e2`): a value with blind appends at a replica not
readable for the key is excluded from the prefix check and only its appends up to the longest value's timestamp
must occur as a contiguous run somewhere in that value. What it lets through (each a real lost/extra write):
- a lost **first or last** post-bootstrap append (the remaining appends are still a contiguous run); only gaps
  inside the run are caught;
- an **extra** append (e.g. an invalidated txn's write) with timestamp above the reference's: `blindAppendsUpTo`
  drops it;
- a wrong **base** (the BlindValue's last full value), never compared, though bases are self-contained values
  (fetched, or written after the bootstrap point) and so always valid to compare as a prefix;
- the run's position is not anchored (a match anywhere in the reference), and a key with **no** readable replica
  is not checked at all; a replica that never finishes bootstrapping is weakened for good (a stuck bootstrap goes
  unnoticed).
Proposals: (a) compare the base as a prefix always; (b) anchor on the replica's bootstrap point B for the key (its
command store's safe-to-read / bootstrap bound): its appends with executeAt in (B, ts] must equal exactly the
writes to the key in that interval (from a readable BlindValue's per-append timestamps, or from the run's record
of applied writes), not merely occur in it; (c) count deferred comparisons per run so the weakening is visible.

**(2) genome 5467270987498213525** (`DIAGNOSIS.md`): deterministic; fails with `-blind-writes 0` and
`-conformance false`, passes without `-data-latency` or with `-epoch-changes 0`. `ListUpdate.apply`'s invariant
fails because prev is **null** (the key is absent from the read data), not because of a future read, so it is not
the FIFO-bypass race. W = [1,90,194(KW),6] (read-write, key 57116, executeAt [3,101,0,6]) is recovered by node 3,
which sends node 7 a `StableThenRead` of kind StableFastPath; its partialTxn (HasNewlyOwnedTxnRanges: sliced to
node 7's newly owned ranges) is non-null with keys [] (to 4 and 5: null). `ReadData.read` (and `unsafeToExecute`)
use `partialTxn != null ? partialTxn : command.partialTxn()`, so node 7, whose store executes 57116 and whose command
holds read [57116], reads nothing and replies ReadOk{{}}, accepted for its shard. **Probable Accord bug** (fault
free; the timed store only changes the schedule into it). Side note: `ListRead.read`'s delayed closure uses the
SafeCommandStore after its task (a harness hazard to fix in TimedDataStore's read path, unrelated here).

### Request 23 read (queue 72, at `c9a9d5fc`; `bench/BC-r23-*`, diagnosis `bench/BC-r23diag`; 2026-12-08)

- **False positives** (`@control` x 2 trials x 300 s, `-conformance true -data-latency 0.3/1 -data-latency-ms
  5/200`): schedule director keys 1 and keys 2 + blind writes: 0/16 each. Scenario keys 1: privileged-epochs-fixed
  t0 invariant (the known setDone finding) and t1 inconclusive (cpu); others 0. Scenario keys 2 + blind writes:
  control-epochs and privileged-epochs-fixed 2/2 each (agreement; same genomes in both configs; MTTD ~17 s), others 0.
- **Diagnosis** (`DIAGNOSIS.md`): the agreement failures are the blind-write emulation's dependence on local state
  under bootstrap (harness artefact; trace: node 3 `WRITE ... key:57116 -> [2]` where old replicas have `[1, 2]`); they
  need blind writes and epoch changes, not the timed store; the invariant is the 2026-11-20 finding. Neither relates
  to the privileged-with-deps finding.
- **Value:** `replica-execution-detects` 4/4 under both directors (MTTD 0.2 s, ~5 activations/s), `-detects-fixed`
  0/4. **Rates** (ActivationRates): keys 1 ops 1-2: base 0/20k for both; with the timed store `-detects` fails
  18.4% (all activated, attributed), `-detects-fixed` 0/20k; keys 2 + blind writes: 8.0% (activated 13%,
  failed|activated 0.61), `-fixed` 0/10k; TUNED `replica-execution` and `-fixed` both 18.7%, never activated (the
  configuration Configure.validate forbids, as found in Request 21).

### Request 26 (approved 2026-12-08; `371fd0ce`, `bench/BC-np6b`)

`bench/BC-np6b/summary.txt` has the tables; `Reg.java` registers two test-only configs (by reflection, nothing
committed): `wd-nmp` (fastPaths PrivilegedCoordinatorWithDeps, privilegedOnlySingleKey, NoMediumPath) and
`wod-nmp` (PrivilegedCoordinatorWithoutDeps, NoMediumPath), and runs ActivationRates on them.
- **Scopes** (40k matched runs per config, as `bench/BC-np6`): with-deps 67 / 27 / 68 and without-deps 111 / 64 /
  111 failing runs (medium-path-quorum-fixed / privileged-multi-key-fixed / privileged-epochs-fixed): exactly
  178 / 91 / 179, the `true` counts, so no run has both kinds before its first. Forced (3k runs): wd-nmp 9.3e-3,
  wod-nmp 1.47e-2 per run.
- **Harm search** (NP6 off; G6 defaults): wod-nmp keys 1 ops 1-2: 0/500k; wd-nmp keys 1 ops 1-2: 0/300k; wod-nmp
  keys 2 ops 1-4 blind writes: 0/150k. **A null without power**: the positive control shows nothing either, so the
  harm is below ~1e-5 per run even with the combination forced (queue 75: one genome in ~2M runs). The finding's
  genome under the forced configs: wd-nmp fails (agreement), wod-nmp passes (R's fast quorum is then 5, which its
  4 local votes do not reach).
- **Reading for the user's report:** the deviation exists for both privileged variants (without-deps somewhat more
  often), but only with-deps is shown harmful; without-deps is unshown either way at this budget.

### Request 25 and NP6 (the coordinator's approval, 2026-12-07; `e7ee1b3b`, `a7572526`, `bench/BC-np6`)

- **Attribution (`e7ee1b3b`):** queue 75's three K3x seeds replayed with ActivationRates: all `activated true`,
  `attributed yes`. Behaviour unchanged: all 14 known-schedule run lines identical before and after (dumped with
  `bench/BC-g6ctl` snippet KS, reflection on `Fingerprint.knownSchedule`); only its corpus line's activation
  summary changes (TXN_DISCARD_PREACCEPT_DEPS 2 -> 3), hence the new known-schedule Fingerprint.
- **NP6 (`a7572526`):** NP5's check for NoMediumPath transactions with a privileged fast path, rule
  `NP6_DEPS_PLUS_NO_MEDIUM_PATH`, option `-deps-plus-no-medium-path true` (with `-conformance true`). On
  `0x5F4016C6` it fails at decision 50 (R's CommitSlowPath at ballot [1,201,0,9] carries W, its Accept proposed []).
- **Control measurement** (`bench/BC-np6/run.sh`, `summary.txt`; G6 defaults, `-ops 1-4 -blind-writes 0/0.2/0.5`,
  arms OFF/ON matched by seed):

  | config | OFF | ON |
  |---|---|---|
  | medium-path-quorum-fixed | 0/40k | 178/40k (4.45e-3) |
  | privileged-multi-key-fixed (keys 2) | 0/40k | 91/40k (2.28e-3) |
  | track-stable-fixed | 0/40k | 0/40k (n/a: TrackStable) |
  | control | 0/40k | 0/40k (n/a: Unoptimised) |
  | privileged-epochs-fixed | 0/40k | 179/40k (4.48e-3) |

  8 sampled ON failures replayed: all NP6; PrivilegedCoordinatorWithDeps and -WithoutDeps (keys 2: my 5 samples
  were WithoutDeps; *corrected 2026-12-08:* WithDeps occurs there too, 27 of 91, as privileged-multi-key-fixed is not
  single-key only); mostly recovery ballots, one at ballot 0. **Reading:** the
  deviation is common (~0.2-0.45% of privileged runs), the harm rare (one genome in queue 75's ~2M G6o runs per
  privileged config). Off by default it changes nothing; on, it would fail privileged controls by design. Whether
  WithoutDeps x NoMediumPath can be harmed is not shown: its fast quorum (5 here) equals the unoptimised one, so
  quorum intersection may protect it, and a WithDeps-only scope would then be the tighter rule (Request 26).

### Gen-6 control failure 0x5F4016C6 and the K3x cases (the coordinator's urgent task, 2026-12-07; `bench/BC-g6ctl`)

Full write-up with the step-by-step trace: `bench/BC-g6ctl/FINDING.md` (traces `ft.txt`, `trace.txt`, `ts.txt`;
snippets `MP.java` (force the medium-path draw), `NoFault.java` (a config with its switches off, fresh JVM),
`Repro.java` (resolve options to a reproducer line)). Summary:

- **Reproducer** above (Status); `ReplicaAgreement$Disagreement: [1,200,64(KR),1] is missing dependency
  [1,100,2(KW),5] for 0#57116 at 1:6=Applied@[1,200,64(KR),1] (deps [])`; same with `-conformance true`.
- **Invariant:** replicas' stable deps must (transitively) include every conflicting txn executing earlier; here
  strict serialisability fails outright: W (write, executeAt 100) precedes R (read, 200) on key 57116, but R read [].
- **Rounds:** R's coordinator 1 (privileged, with deps) fast-commits locally at t0 with deps {} (votes 1,3,7,9), its
  Commits never leave (gene "stop"); 9 recovers R (ballot 201, Q {2,3,7,9}), proposes t0 with {}; W pre-accepts
  (t0 votes only 6, 8), W's coordinator crashes after a nacked Accept; R's AcceptOKs (6,2,8) bring {W}; 9 commits R
  at t0 with deps {W} (CommitSlowPath, StableWithTxnAndDeps); node 1 executes R with {} and 9 applies R's result [];
  8 recovers W (ballot 60001, Q {2,3,6,8}): no reject (R Stable with W in deps), no WP; W committed at t0.
- **Verdict: a real bug of the implementation, not an artefact.** Deviation from the paper: a t0 commit after an
  Accept carries AcceptOK-found deps as stable deps (NoMediumPath merges them, `Propose.onAccepted`); the paper
  keeps them in dep^+, which S ignores, so W would be invalidated. Forcing TrackStable on the same genome: passes,
  W Invalidated. The unoptimised fast quorum (5) would be safe by intersection; PrivilegedCoordinatorWithDeps (4) is
  not without the dep/dep^+ split. The same genome's failures on three TUNED configs in queue 75 (privileged
  configs, faults not activated) are this bug.
- **K3x:** deterministic (each seed: 2 ActivationRates replays fail; 2 fresh-JVM runs with the switch on fail,
  2 with it off pass). Cause: activation under-counting, so the detections are the faults' genuine harm,
  misattributed. medium-path-quorum 0x5F308EA6: `FaultTrace` shows `ACTIVATED FAST_QUORUM_MEDIUM_PATH` (the
  privileged switch turns on `fastQuorumMediumPath`; Propose counts the non-privileged fault unless the privileged
  condition holds). discard-preaccept-deps 0x5F2FB028, 0x5F37A2F8: no activation counted; `mergeDeps` counts only
  when `txnIdCount` changes, so a dep dropped on one key but kept on another of a 3-key txn is missed.

### Requests 17 and 18 read (queue 60, NP5_DEPS_PLUS; `bench/BC-fp8-*`, `bench/BC-measure7-*`; 2026-12-06)

*Request 17 (false positives, @control 2 x 600s, loop seed 61, conformance on).* Schedule keys 1 and keys 2: all
trials clean. Scenario: non-clean trials only these (trials.tsv columns outcome / overBudget / limits):

| line | config, trial | outcome | over-budget runs |
|---|---|---|---|
| keys 1 | control-epochs 0, 1; privileged-epochs-fixed 1 | - | 1 each (cpu) |
| keys 2 | control-epochs 0; privileged-epochs-fixed 0 | - | 6 each (cpu) |
| keys 2 | control-epochs 1; privileged-epochs-fixed 1 | invariant (run 34633) | 1 each |

Over-budget runs are the per-run CPU limit on the slow epochs configs (fp7: 2 at keys 1, 9 at keys 2; fp8: 3 and
14), not failures. The two invariants are one genome (`-genome -6842884432068501794` line in trials.tsv):
`IllegalArgumentException: Topology 3 is not ready. Current topology 2` at `ActiveEpochs.knownIndexOf` <
`Node.epoch` < `Node.nextStaleReservedTxnIdWithFlags` < `ShardDurability$ShardScheduler.start`, reproduced at head
with and without `-conformance`: the pre-existing control-epochs finding. **NP5 has no false positive in 39.5M
runs** (8.5M + 8.1M schedule, 12.5M + 10.4M Scenario: zero conformance detections).

*Request 18 (value, @tuned,@heldout2 x 4 x 120s, loop seed 62, schedule director).* Detected trials:

| arm | TUNED (of 64) | HELDOUT2 (of 64, group) | TUNED mean P@120s | HELDOUT2 mean P@120s |
|---|---|---|---|---|
| base (no oracle) | 19 | 43 | 0.30 | 0.67 |
| prev (oracle without NP5) | 31 | 55 | 0.48 | 0.86 |
| new (with NP5) | 36 | 55 | 0.56 | 0.86 |

TUNED changes prev -> new: propose-no-mark-unstable 0/4 -> 4/4 (MTTD 0.4s; the fault NP5 was motivated by, so in
sample) and discard-preaccept-deps 3/4 -> 4/4, MTTD 77s [26, 372] -> 0.6s [0.2, 2.2] (prev detected it by an
invariant at 6-65s; new by NP5 at 0.07-1.1s). Discard's NP5 violations are textually identical to
propose-no-mark-unstable's on the same trials (the matched genomes reach the same commit carrying the same Accept-only
earlier write as a stable dep: both faults lose the unstable mark, one by discarding the PreAccept deps, one by not
marking), and the control passes on the genome (`-genome -8193262364905689867`), so they are attributed. Every other
TUNED config unchanged. Keys 2 (`-configs propose-no-mark-unstable,not-accept-precommitted,privileged-multi-key`):
propose-no-mark-unstable 0/4 -> 4/4 (MTTD 1.2s); the other two 0/4 in both. **HELDOUT2: no change** (55 = 55 detected
trials, P@120s 0.86 both): NP5 adds nothing out of sample there. Verdict: NP5 is a GENERAL-looking rule (the paper's
medium-path dep^+) whose value so far is in sample plus one related TUNED fault; tag stays FAULT (Decisions 16).

### Request 22 read (queue 71, at `b0b64d99`, `bench/BC-tds2`; 2026-12-06)

| part | runs | result |
|---|---|---|
| schedule director, 8 @control configs, keys 1 / keys 2, conformance on | 2500 per config and keys (40k) | 0 failures |
| Scenario (ParallelBench 1 x 40s per config, modes directed and guided), keys 1 | ~0.6M | 0 detections (16 trials) |
| funnel `replica-execution-detects-fixed` (MB, keys 2, blind writes) | 10k | 0 failures; own-read check fails (handled) in 7.25e-2 |
| funnel `replica-execution-detects` | 10k | 726 failing (7.3e-2), invariant; 24 attributed (site 1 too), 702 unattributed (no site-2 counter at this commit) |
| funnel `replica-execution` (TUNED) / `replica-execution-fixed` | 10k each | 743 / 743 failing, identical; unattributed / (no faults) |

The detects pair is what the timed store was for: the fault fails exactly where its fix's check catches a future
write (7.3e-2 vs 7.25e-2 per run). The TUNED fault's failures are the forbidden configuration's, shared with its
`-fixed` twin, so they are never attributable. Under the scenario director the controls ran ~860-1540 runs/s
(epochs configs ~42-147), about as without the option.

### The timed data store (the coordinator's task, 2026-12-05; `5d07fb92`, `bench/BC-tds`)

*Build.* `TimedDataStore.wrap(genome, base)` returns `base` unless `-data-latency` is set; else, per operation
(each `executor.apply(store)` of a ListRead read or a ListWrite apply), with the genome's chance a per-store
`AbstractAsyncExecutor` whose `execute` is `node.scheduler().once(run, 1 + nextInt(max), ms)`. Chance and maximum
are drawn per genome from laws (`Genome.fromLaw`, shared with `-blind-writes`, whose draws are unchanged) on a
stream seeded by the genome's base seed (`^ 0xDA7A57E0`), and the per-operation draws follow in execution order
(deterministic). In the directed simulation the clock is frozen, so a delayed operation completes at a later clock
advance, after any number of director decisions, in delay order among delayed operations and outside the store's
FIFO order; its callback (a ReadData reply, a replica's apply, a command's Applied) runs there. Bootstrap fetches keep
the store's queue (ListFetchCoordinator builds its own ListRead). `ScenarioOptions` prints both options in reproducer
arguments (absent = off = legacy). FeatureCoverage item `data-latency` (` -data-latency 0.3/0.9 -data-latency-ms
5/200`, 40 runs) claims `S.dataLatency`, `S.dataLatencyMillis`.

*Effect on replica-execution (FaultFunnels, arm MB, keys 2, ops 1-4, blind writes, `-data-latency 0.5/1`, 2000
runs):* under `-detects-fixed`, `validateReply` in `Commands` (replica execution) detects a future write in 7.6e-2
of runs (passes in 2.0e-1), in ReadData 1.1e-2; 0 failures. Under `replica-execution-detects` many of the same seeds
fail (`ListUpdate.apply`'s `prev.timestamp < executeAt` invariant from `replicaExecuteFastApply`: the skipped check);
FaultBench reports them unattributed ("faults not activated, but it passes without them") because site 2 has no
activation count (one, `0x5EED004F`, also activated site 1 and is attributed). So the fault becomes detectable by
a general harness mechanism. Its rate was not measured (the check stopped first).

*Controls (ActivationRates, schedule director, arm D = `-data-latency 0.3/1 -data-latency-ms 5/200`, `-conformance
true`, 2500 matched runs per config, seed 0x5EED0000):*

| config | keys 1 failed | keys 2 failed |
|---|---|---|
| control, medium-path-quorum-fixed, no-medium-path-fixed | 0 | 0 |
| replica-execution-fixed | **0.366** (914, all invariant) | 379 before the stop |
| track-stable-fixed, privileged-multi-key-fixed, control-epochs, privileged-epochs-fixed, replica-execution-detects-fixed | 0 | not run |

*Attribution (2026-12-05, night; `bench/BC-reattr`).* Site 2 now counts an activation (`Faults.activatedIf` after a
failed `validateReply`, evaluated in both arms; previously the fault skipped the call). Under the fault this adds
only `ListData.validateReply`'s own assertions, which the fixed arm makes in the same state. Results with
`-data-latency 0.5/1`: MB arm (keys 2, ops 1-4, blind writes, 1000 runs) 72 failing runs, all invariant and
attributed, 72 with a site-2 activation (7.2e-2 per run); NARROW (keys 1, ops 1-2, 300 runs) activated 0.197,
failed 0.197, failed|activated 1.00; `-detects-fixed` 0 of 300. Pinned in `KnownDetections.SCHEDULE_PINNED`.

*The control failure.* `ProtocolModifiers: replicaExecution=ALL ... fastWriteExecution=DISABLED
dataStoreDetectsFutureReads=false` (the config forces detection off). Reproducer (`bench/BC-tds`, seed 0x5EED0447):
`DirectedBurn -config replica-execution-fixed -director schedule -schedule-defaults 5 -keys 1 -conformance true
-data-latency 0.3/1 -data-latency-ms 5/200 -genome 1592591431`. Stack: `ListUpdate.apply` (the read value is not
before executeAt) < `Txn.execute` < `Commands.replicaExecuteSlowApply`, the same in 0x5EED0450, 0x5EED05A1, 0x5EED09C0.
Without detection the replica's slow apply computes the writes (and the result it reports through
`reportLocalExecution`) from the delayed read before checking the command's state; the read saw this write's own value
or a later one (the coordinator's Apply landed while the read waited). `Configure.validate` forbids exactly this
configuration ("ReplicaExecution.ALL requires dataStoreDetectsFutureReads ... the read may race with its own write"),
and only the REPLICA_EXECUTION fault flag lets it through, which `-fixed` keeps by setting the per-run values directly.
**Verdict: an invalid control, not a protocol bug.** The valid control (`replica-execution-detects-fixed`) passes.
If the coordinator wants it confirmed beyond reading: the same reproducer with `dataStoreDetectsFutureReads` on should
pass (that is `replica-execution-detects-fixed`'s setting, which passed 2500/2500 at keys 1).

### replica-execution with blind writes (the coordinator's task, 2026-12-05; `bench/BC-refunnel`)

*Setup:* `FaultFunnels`, arm MB = Track A's M (`A-r52/tj.params,m.params`) with `-blind-writes 0/0.2/0.5`, `-keys 2
-ops 1-4 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`, matched seeds; `run.sh` (40k runs per config at
0x5EED0000) and `detects-fixed-v2-k{2,1}.txt` (100k / 50k at 0x5EED1000000, with the per-call `validateReply` counts).

*Site 1* (`ReadData.actionFor`: OBSOLETE for the coordinator's read of a blind write already PreApplied; the fix
executes it, which reads nothing and replies with the uniqueHlc). Per run, 40k:

| | replica-execution | -detects | -fixed | -detects-fixed |
|---|---|---|---|---|
| 1 single-key blind write | 0.24 | 0.24 | 0.24 | 0.24 |
| 2 its ReadData sent | 8.0e-2 | 8.0e-2 | 7.9e-2 | 7.9e-2 |
| 3 a replica PreApplied with it in flight | 1.10e-2 | 1.10e-2 | 6.7e-3 | 6.7e-3 |
| 4 delivered there | 1.07e-2 | 1.06e-2 | 6.4e-3 | 6.4e-3 |
| 5 activated | 1.06e-2 | 1.06e-2 | - | - |
| failed | 0 | 0 | 0 | 0 |
| step-4 W: coordinator got no ReadOk | 7.5e-5 (3) | 7.5e-5 (3) | 0 | 0 |
| step-4 W: client Applied / RecoveryApplied / Lost | 405 / 3 / 18 | 405 / 3 / 17 | 241 / 0 / 15 | 241 / 0 / 14 |
| a later conflicting write applied there first | 3.0e-4 | 3.0e-4 | 1.75e-4 | 1.75e-4 |

(The fixed arms reach step 3 less often because the applied replica answers at once, so fewer reads stay in
flight.) The fault's only effect is the coordinator's missing ReadOk; it is masked by another replica's ReadOk in
423/426, and the other 3 reach the client through CheckOnResult (RecoveryApplied). Lost occurs equally under the fix.
The later conflicting write that Track A suspected is applied before the read in ~3e-4 of runs, but the read of a
blind write reads no key, so it cannot see it. **Not reachable as a failure by any schedule:** the harm is an
acknowledgement replaced by a later poll, which this harness's verifier treats as correct.

*Site 2* (`Commands.replicaExecute`: the fault skips `validateReply` before a fast apply; only with
MAY_BYPASS_SAFESTORE, i.e. the detects pair). Under `-detects-fixed`: `validateReply` in `Commands` called in
2.1e-1 of runs (keys 2, 100k) and 3.7e-1 (keys 1, 50k), **failing 0 times**; in `ReadData` (the coordinator's
read of a non-blind write) it fails in 6.0e-4 / 6.8e-4 of runs (answered Redundant, in both arms: not the fault's
site). No failure under `replica-execution-detects` (40k). The window needs a write at or above the replica's
uniqueHlc to reach the store's data between the write becoming ReadyToExecute (its read queued) and that read
running. Store data operations are FIFO tasks on the store's queue (`DelayedCommandStore.pending`; the directed
harness builds ListRead/ListUpdate with `Function.identity()`, the store itself); later conflicting writes wait
locally for this one; the bypassing Apply (`READY_TO_EXECUTE`, `applyDirect`) reaches only replicas whose own
PreAccept reply reported every dependency applied (`ExecuteFlag` per-node ready set), and the read's callback
rechecks `safeToRead`/the topology stamp. So the window cannot open here without another defect.

*What would open it:* data-store operations that take simulated time and are not ordered with the store's other
tasks: e.g. ListRead/ListWrite on a per-store data executor with random latency (and optionally reordering),
which models a real store's read and write stages. Then W's replica read could run after the coordinator's Apply
of W (or of a later write released by it) wrote the key, which is the race the fix's check guards. It is general
(every read and write path: ReadData with listeners or validation, fast and ephemeral reads, replica execution,
bootstrap writes), so it changes every run and every reproducer, and needs an option with the legacy value
(instant, FIFO) for old reproducers; it may also expose other races (useful) and new false-positive classes of
the conformance oracle (none expected: the oracle watches messages). For site 1 a different oracle, not a harness
change: "a live coordinator acknowledges a write that a quorum applied" would see it, but the implementation
treats that as allowed, so it is not a protocol rule.

### Achievability funnels for the four undetected TUNED faults (the coordinator's 14:10 task, 2026-12-03; `bench/BC-funnels`)

Tools (measurement only; nothing in generated runs changes): `FaultTrace` (a compact message/activation/feature
trace of one reproducer, either director, with attribution) and `FaultFunnels` (per fault, the harm route's steps
counted over fresh genomes per arm, as chains and marginals; `-failures true` prints failing seeds; `-examples K`
the deepest passing seeds; `-director scenario` for contrast). Arms: TJ and M (`arms.txt`); shared `-rf 5,5,5,7
-electorates 0.7 -votes 0.5 -gates 0.3`. Scripts `run1.sh`..`run6.sh` (one JVM at a time, `nice`).

**First: the recorded history** (every `bench/*/trials.tsv`, by director and keys):

| fault | schedule director | Scenario director | genuine? |
|---|---|---|---|
| propose-no-mark-unstable | 1 in 151.6M runs (keys 1; F52-TJ-hard), 0 in 8.0M (keys 2) | 4 in 1.54M (keys 1) | yes (all attributed) |
| not-accept-precommitted | 0 in 14.6M (keys 2) | 18 in 66k (keys 2) | yes |
| privileged-multi-key | 7 in 12.1M (keys 2) | none recorded | **no: all 7 are oracle false positives** (3 NP3 `BC-cases`, the `1de88bae` bug; 3 RR8 `BC-measure5-quick`, fixed in `d1174e86`; 1 ChosenValues `sched-lr-faults`, REFACTOR_PLAN) |
| replica-execution | 0 activations in ~7M runs | 3 liveness in `liveness-replica` | **no: the same 3 genomes fail identically on replica-execution-fixed** (unattributed); 0 activations ever |

So two of the four have never been genuinely detected by anything, and the per-run gap between the directors is
~400x (propose-no-mark-unstable) and >1000x (not-accept-precommitted).

**(a) propose-no-mark-unstable.** *Switch:* `Propose.trackStable` does not mark deps < txnId that the Accept round
reported (not proposed in it) UNSTABLE. *Route* (`FaultTrace` of F52-TJ-hard's schedule-director detection,
`pnmu-F52.trace`; the 4 Scenario ones are the same shape): E (a write) and L (a read), E < L. L's PreAccept quorum
misses E at some replicas; E's PreAccept then reaches those after L (E bumped there: witnessedAt > L). L's Accept
round (a recovery's slow Accept, after a medium-path Accept whose Commit was lost) gets E from AcceptOKs, so E
enters L's committed deps as a *stable* dep. A replica X that had witnessed E at an executeAt after L's stores L
Stable with deps lacking E and serves L's read without waiting for E. E's recovery then cannot exclude E's fast
path (2 of its 3 replies at t0, and L's stable dep on E is no reject) and commits E at t0 < L. ReplicaAgreement:
"L missing dependency E". The probe reproduces this chain on the F52 genome (all 8 steps, attributed).

| step (chain; keys 1) | TJ 1-2 | M 1-2 | TJ 1-4 | M 1-4 |
|---|---|---|---|---|
| 1 conflicting pair E < L, E a write | 0.31 | 0.31 | 0.59 | 0.59 |
| 2 an Accept round of L | 0.20 (0.64) | 0.20 | 0.47 (0.79) | 0.47 |
| 3 activated in L's round | 8.9e-3 (**0.045**) | 8.6e-3 | 4.3e-2 (0.093) | 4.2e-2 |
| 4 E undecided at the activation | 6.0e-3 (0.68) | 5.8e-3 | 3.3e-2 (0.77) | 3.3e-2 |
| 5 a replica holds L Stable+ with deps lacking E | 1.7e-4 (**0.028**) | 1.7e-4 | 2.6e-3 (0.079) | 2.2e-3 |
| 6 E decided before L (final) | 0 (**0/5**) | 0/5 | 0/79 | 1/65 (passed: see below) |
| failed | 0 / 30k | 0 / 30k | 0 / 30k | 0 / 30k |

(per run; step factors in brackets; `pnmu-1-2.txt`, `pnmu-1-4.txt`, 30k runs per arm.) Marginals per run (1-2):
E undecided at activation and then decided before L, whatever the execution order, 1.7-2.0e-4; L Stable without E
somewhere but E not decided before L, 1.7e-4. The harm needs both on the same pair; observed 0 in 120k runs
(independence would give ~5e-6 per run at 1-2). At 1-4 step 5 over-counts (a dep may be elided legitimately,
transitively; Open question 5): the one chain completed under M passed. **Where it narrows and why:** (i) step 3,
an Accept round of L that *discovers* an earlier undecided E (4-9% of Accept rounds); (ii) steps 5-6 jointly: E must
be witnessed after L at a replica of L's read (so E's own fast path fails) and yet be decided *before* L, which only
a recovery of E can do, by not excluding E's fast path from a quorum holding enough t0 votes. These pull in
opposite directions on E's PreAccept (late at L's replicas, early at E's recovery quorum), and E's recovery must
come after L is Stable. A distribution with little mass there, not a capability gap: **reachable under the
schedule director** (F52's genome under TJ is a schedule-director reproducer; replayed at head today: agreement,
attributed). M and TJ do not differ at any step.
*Contrast, the Scenario director* (`pnmu-scn-1-2.txt`, 20k runs, same probe): steps 1-5 alike (activation 1.2e-2,
E undecided 5.8e-3, L Stable without E 1.5e-4), but **E undecided at activation and then decided before L: 1.0e-3
per run, 5-6x TJ/M** (1.7-2.0e-4). Its recorded per-run rate is ~400x the schedule director's (2.6e-6 vs 6.6e-9),
so beyond that marginal the two steps must also co-occur far more often under Scenario (its plans recover E
after L as one story). **For Track A:** the mass to add is "a recovery of an earlier transaction that cannot
exclude its fast path, *after* a later conflicting transaction is Stable" (recoveries started late relative to
a conflicting transaction's commit, with quorums including the replicas the earlier one reached first).

**(b) replica-execution: unreachable in this harness (out of scope), by construction.** *Switch:* two sites.
(1) `ReadData.actionFor` answers OBSOLETE to a read of a write already PreApplied when it is safe to execute
(`unsafeToExecute` false); activations are counted only here. `unsafeToExecute` is false only for a write whose
`read().keys()` does not intersect the keys it executes, i.e. a blind write. The harness's `ListRead.keys()`
always includes the written keys ("those including necessary for writes"; `Scenario` builds blind writes with
`userReadKeys` empty but `keys` = all keys), so `unsafeToExecute` is always true and both branches return OBSOLETE:
the fault and its fix behave identically here. Measured: 0 single-key writes with no read keys in 12k runs (TJ, M,
1-2, 1-4; `re-*.txt`); 0 activations in ~7M recorded runs. (2) `Commands` (replica fast apply) skips
`validateReply` under the fault, but only on the `fastWritesMayBypassSafeStore()` path, which
`ProtocolModifiers` forbids unless `dataStoreDetectsFutureReads` (an invariant), and the configuration sets it false.
So neither site can differ. Site (2) also has no activation count, so a detection through it would be reported as
unattributed. The 3 "detections" were a liveness false positive of the time (failing identically without the
fault). To make the fault reachable: a data model with genuine blind writes (a read with no keys), a harness change.

**(c) not-accept-precommitted.** *Switch:* `Commands.maybeRejectAccept` lets a NotAccept through at a replica
already PreCommitted (it then still faces the ballot check). *Route* (`nap-scen.trace`, KnownDetections' Scenario
reproducer at keys 2; the probe reproduces all steps on it, attributed): a two-shard T; node 1's progress log finds
no route and invalidates T at ballot b1 (BeginInvalidate reaches Y = node 7, which promises b1; the NotAccept(b1) to
Y stays in flight); a recovery at b2 > b1 decides T from a quorum without Y (its BeginRecovery to Y never arrives)
and its Commit to Y is lost; Y's Waiting fetch (Await, then CheckStatus answered for the *other* shard only) gives Y
the executeAt without this shard's deps: PreCommitted (and no definition); then NotAccept(b1) arrives: promised b1
<= b1, accepted, and `NotAcceptedWithoutDefinition` cannot be built for PreCommitted (invariant). Keys 2 are needed
because a fetch within one shard returns the deps (Committed, not PreCommitted).

| step (chain; keys 2) | TJ 1-2 | M 1-2 | TJ 1-4 | M 1-4 |
|---|---|---|---|---|
| 1 a transaction of 2 keys | 0.63 | 0.63 | 0.77 | 0.77 |
| 2 NotAccept sent for it | 0.31 (0.49) | 0.31 | 0.53 (0.69) | 0.53 |
| 3 decided while a NotAccept is in flight to a replica not yet PreCommitted | 0.22 (0.71) | 0.22 | 0.42 (0.79) | 0.41 |
| 4 a store PreCommitted with a NotAccept in flight to it | 2.0e-4 (**9e-4**) | 1.5e-4 | 1.5e-4 (**4e-4**) | 1.0e-4 |
| 5 ... and not promised beyond the NotAccept's ballot | **0/4** | 0/3 | 0/3 | 0/2 |
| activated / failed | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

(`nap3-1-2.txt`, `nap-1-4.txt`, 20k runs per arm.) Off the chain: the switch fires at 1-2.5e-4 per run, always at
a PreCommitted store that has **promised a higher ballot** than the NotAccept's, so the ballot check rejects it
(harmless; this is the "activated 0.0005" ActivationRates shows). Any replica PreCommitted: 3.2% of runs (1-2),
6.6% (1-4), always right after a CheckStatusOkFull (a fetch reply). Diagnostic arms at 1-2 (20k each): TJF
(`fetchChances=1/1/1/1`) gave runs *identical* to TJ at every step, so that parameter does not reach the gate this
way (or no Waiting fetch on these runs is gated): **the fetch gate is untested here, not exonerated**; TJR
(`restSupersededDrop=0`) and TJFR: step 4 4/20k, step 5 0/4, as TJ. **Where it narrows and why:** not where Track
U found it (the fetch gate, then all-or-nothing; since R-simplify P8 the gate is a per-phase chance and the
PreCommitted state arises 3-7% of runs) but at steps 4-5: a replica must be PreCommitted while a stale NotAccept is
in flight to it (~1e-4), *and* must not have promised the deciding recovery's ballot (0 of 12 instances in all
arms). In the Scenario route Y promised only the invalidation's ballot because the deciding recovery's
BeginRecovery to Y failed and its Commit to Y was lost, so Y learnt the decision only by fetching. Under the
schedule director a PreCommitted replica has always seen a higher ballot. Candidate reason (not yet measured): the
recovery's rounds reach every replica unless cut, and a cut replica is rarely also the one whose stale NotAccept
survives and that fetches across shards. A distribution with little mass, plus the order of three independent
fates on one replica; no capability seems missing (fail BeginRecovery to Y, drop the Commit to Y, hold the
NotAccept, run Y's Waiting fetch). **Reachable under the schedule director: not shown.** I did not construct a
schedule: Track U's (`bench/U-today/nogate/*.schedule`) no longer parses at head (`-schedule-slow` retired), and
writing one in today's levels text is beyond this session. Today's schedule director: < 1 in 14.6M runs.
*Contrast, the Scenario director* (`nap-scn-1-2.txt`, 10k runs): NotAccept rounds are rarer (0.11 per run vs
0.31) and so is PreCommitted (1.0% vs 3.2%), but step 4 is the same (2e-4) and **step 5 passes 2/2** (both runs
fail, attributed, at a store without the definition). So the discriminating step is exactly the promise: **the
replica must have missed the deciding recovery entirely** (no BeginRecovery, Accept or Commit at its ballot
delivered), yet hold the invalidation's promise, and then fetch. The schedule director draws each round's cut
independently, so a replica that misses all of one flow's rounds while another flow's request to it stays in
flight is a product of independent draws; Scenario makes it one decision (requests to a node failed while it is
"away"). **For Track A:** per-flow (not per-round) absences of a replica: a recovery flow that never reaches one
replica, correlated across its rounds, while that replica's earlier flows (an invalidation) keep a request in
flight to it, and a fetch by that replica afterwards.

**(c), hand-built schedule (the coordinator's follow-up, 2026-12-03 evening; `bench/BC-funnels/nap-build`).** Tools:
`ScheduleDump` (a genome's schedule text), `FaultTrace -schedule-file`, `FaultFunnels -schedule-files` (each
schedule replayed on one genome: chain depth, outcome). Base: the TJ near-miss genome `0x5EED1BC9` (reaches step 4:
the original coordinator 6 sends NotAccept at ballot 0 late, at 106, after recovery 4 at ballot 102 decided T).
175 variants, the base's own fault lines removed: one node isolated (`fault NODE id=X heal=h`, X in 1-7, h from 0.1
to 4.0 or none), recipient isolations of T's rounds R0-R3 (early/late, recipients 0-5), and two nodes isolated at
once (6 and X). **None got past step 4.** Why, traced (`n0-6-1.0.wide.trace`): with node 6 isolated through
the whole recovery (its BeginRecovery, Accept and Commit at 102 all dropped), 6 later fetches and becomes PreCommitted.
But **every CheckStatusOk it receives carries `promised:[1,102,0,4]`**, and the fetch merges that promise. So 6
has "promised beyond" without ever hearing the recovery. The promise condition is therefore about the *fetch
sources*: each source that answers Y must know T's decision without having promised the deciding ballot (it
learnt the decision only from a Commit or Apply). In the Scenario route, source 5 was Applied via an Apply
(Maximal), with promised 0. Isolations cannot express this: they cut a node's Commit/Apply as well as its
BeginRecovery/Accept. The text format has no per-recipient, per-round fate, and isolation onsets are drawn
anchors. **Verdict: not settled by construction.** No protocol capability is missing (per-round DROPs of a
recovery's BeginRecovery and Accept to a replica, with its Commit/Apply delivered, are in the director's
vocabulary), but the conjunction (those losses at every source Y's fetch reaches, Y's own promise <= the stale
NotAccept's, the NotAccept held past the fetch) is a product of independent per-round draws. **Structural
ingredient the distributions lack:** *ballot rounds and decision rounds of one flow with correlated, opposite fates
at the same recipient* (a replica that receives a recovery's decision but none of its ballot rounds), together with
Y's fetch reaching only such replicas. To settle reachability by construction, either the text format gets a
per-recipient fate override (a tool change for Track A), or one searches over the levels seeds of the recovery's
rounds on this genome. Under the fault `-schedule-fetch-gate` plays no part.

**(c), round search (the coordinator's task, 2026-12-04; `bench/BC-napsearch`, README there; one core, ~1.1
CPU-hours).** Tool: `FaultFunnels -search-schedule F` (Decisions 19): a local search over the genes of the rounds
whose keys match `-search-keys`, from the schedule's materialised form, on genome `-seed`; optional per-recipient
targets and salt redraws. Probe sub-goals added to the not-accept-precommitted funnel (measurement only): **P** an
Apply sent; **A** a replica knows the decision with promise ZERO; **B** a store PreCommitted with promise <= the
NotAccept ballot (with or without a NotAccept in flight). *Reading the implementation first* (filtered): BeginRecovery,
Accept and Commit/Stable all raise a replica's promise to their ballot (`Command.stable`: `Ballot.max(ballot,
promised)`; `commit`: promised = ballot), and a fetch merges its sources' promises, so **the only fetch source that
passes on no promise is a replica that learnt the decision from an Apply alone** (confirmed: in the variants below,
replicas reaching A are PreApplied via Apply only). On this genome the stale NotAccept has ballot 0 (the original
coordinator 6's), so X must end with promise ZERO: no recovery round at 102 may reach X, and X's fetch sources must
all be Apply-only replicas of the other shard (a same-shard source gives deps too: Committed/Applied, not PreCommitted).

| batch | start | keys searched | targets | variants | P | A | B | NotAccept sent (depth >= 2) | P and depth >= 2 | depth 5 |
|---|---|---|---|---|---|---|---|---|---|---|
| t1-t6 | base, best-2210 (+G6, +pl) | T0's REC, then all T0 | none / X=6,S=2 | 64.5k | 50k | 43k | 0 | 13k | **0** | 0 |
| r1, r5 | base-g6-pl, base | all T0 rounds, salts | none | 200k | 6.7k | 2.5k | 0 | 191k | **0** | 0 |
| r2-r4 | base-g6-pl | all T0 rounds, salts | X=6/S=2, X=7/S=2, X=7/S=1 | 300k | 230k | 191k | 10.6k | 61k | **0** | 0 |
| s1-s3 | to1 (6's PreAccept times out in round events: NotAccept(0) at call 14) | all T0 rounds, salts | X=7/S=2, X=7/S=1, none | 300k | 213k | 206k | 99k | 78k | **0** | 0 |
| q1-q2 | to1, 6's PreAccept round frozen | REC, WAITING, COORD/AC (the NotAccept round) | none, X=7/S=2 | 200k | 0 | 0 | 0 | 200k | **0** | 0 |

(targets: the recovery's BeginRecovery, Accept and Commit delivered to 3 and 5 and not to S or X, its Apply delivered
to S and not to X; salts `plog:T0`, `unplanned:T0.HOME`, `unplanned:T0.WAITING`; G6 = `timeoutDelays`, pl =
`progressLog`; counts rounded.) **Verdict: not reached on this genome; the fetch half is reachable, the stale
NotAccept half excludes it.** (1) *The promise half is in the director's vocabulary:* with the targets met (round
genes only), an Apply-only source exists (A) and X = 7 becomes PreCommitted with promise ZERO by fetching from it
(B) in ~110k variants. (2) *But in ~1.06M variants a NotAccept was never sent in a run whose recovery reached Apply*
(P), so step 5 is never reached. Traced why (`b2210.trace`, `to/to*.trace`, `q2best.trace`): on this genome the
only NotAccept is the original coordinator's ballot-0 invalidation proposal, sent either **late**, by its Home
progress-log run in the liveness tail, which runs only while the client's outcome is unknown (a recovery that
reaches Apply completes the work and the run ends at once, ~call 70, before 6 times out); or **early** (when its
PreAccept round times out in round events, G6), at call 14, before the recovery begins, when it is delivered to the
recoverer (node 4) or its quorum, which then invalidates T (`q2best.trace`: CommitInvalidate at 44), or else wins
the invalidation; in 200k variants of the NotAccept round's and the recovery's genes with the early timeout kept,
the recovery never reached Apply. Neither is a missing capability: holding an early NotAccept to every replica of
the recovery's quorum (and the recoverer) until they have promised 102, and to X until X's fetch is answered, is
expressible; it is a conjunction the per-round draws do not reach locally. **What would settle it:** a genome where
the stale NotAccept comes from an invalidation at b1 < b2 (Scenario's route) rather than the original coordinator's
ballot 0, or a search seeded at a Scenario-like genome; I did not do that (no such schedule-director genome is
known; the budget was this genome). Today's per-round fates make the route a product of ~10 per-recipient
conditions; the precise pattern is below, for Track A.

**The per-recipient fate pattern the route needs (for Track A's SHARED/FINAL modes).** Flows: N = the stale
proposer's NotAccept round (ballot b1); R = the deciding recovery at b2 > b1 (rounds BeginRecovery, Accept,
Commit/Stable: the *ballot rounds*, each raising the recipient's promise to b2; then Apply: ballot-free); F = X's
Waiting fetch (Await, then CheckStatus rounds). Recipients, per shard (T spans shards A and B; N goes to the home
shard B):

| recipient | R's ballot rounds (BR, Accept, Commit/Stable) | R's Apply | N (NotAccept, b1) | F (X's fetch) |
|---|---|---|---|---|
| Q: a quorum per shard, incl. the recoverer's own store | delivered, replies heard | any | not delivered before R's BeginRecovery reaches it (dropped, or held past it) | its answers not heard by X before S's |
| S: a replica of shard A only | **none delivered** (lost, or held past F's answer) | **delivered**, before F reaches S | (not a recipient) | F's CheckStatus to S delivered and answered first |
| X: a replica of shard B outside Q | **none delivered** before N reaches X | none delivered before N reaches X | **held** until F has made X PreCommitted, then delivered | X's own flow |

So per recipient *per flow*, R needs **two fates: one shared by its ballot rounds and an independent one for its
final (Apply) round**, with S = (lost, delivered), X = (lost, lost), Q = (delivered, any). **SHARED** (one fate per
recipient for all of R's rounds) cannot express S at all (it ties Apply to the ballot rounds). **FINAL** (a
per-recipient final-round fate, intervening rounds random) expresses S's and X's Apply fates, but each still needs
its three intervening ballot rounds all lost (~p_lost^3 each, ~p^6 jointly). The mode that expresses it is SHARED
for the ballot rounds plus FINAL for the Apply, i.e. **(ballot-round fate, final-round fate) per recipient**. Across
flows, N needs a per-recipient **hold of an earlier flow's request across a later flow's rounds** (held to Q until R's
BeginRecovery, to X until after F), which neither mode addresses; and on genomes like this one, N must be sent early
(G6 timeouts), as the late NotAccept only exists while the outcome is unknown, i.e. before any Apply.

**(c) with Track A's hold and SPLIT (the coordinator's task, 2026-12-04/05; `bench/BC-naphold`, README there; one
core, ~1 CPU-hour; branch fast-forwarded to `directed-burntest` `a02be8ae` for R56).** Funnel at keys 2 on
not-accept-precommitted, arms M (TJ + M's crash laws), MH (+ `holdChance` 0.5, `holdKindWeights` 0.1/0.8/0.1), MHS
(+ `fateSplitShare` 0.3), MHSA (+ `holdAllChance` 0.7), and the strongest MHX (`holdChance` 1, kinds 0/1/0, SPLIT 0.6)
and MHXA (+ `holdAllChance` 1); 1.0M runs in all (`seed + i` matched within each file):

| arm (runs, ops) | 2 NotAccept sent | 3 decided, NotAccept in flight | 4 PreCommitted, NotAccept in flight | 5 not promised beyond | activated (all rejected: promised beyond) | failed | B: a store PreCommitted unpromised (marginal) |
|---|---|---|---|---|---|---|---|
| M (100k, 1-2) | 0.31 | 0.22 | 1.3e-4 | **0** | | 0 | 8.7e-3 |
| MH (100k, 1-2) | 0.33 | 0.23 | 1.3e-4 | **0** | | 0 | 7.8e-3 |
| MHS (100k, 1-2) | 0.32 | 0.23 | 1.3e-4 | **0** | | 0 | 6.9e-3 |
| MHSA (100k, 1-2) | 0.34 | 0.24 | 1.3e-4 | **0** | | 0 | 6.4e-3 |
| M/MH/MHS/MHSA (50k each, 1-4) | | | 1.0-1.2e-4 | **0** | | 0 | |
| MHX (200k, 1-2) | 0.33 | 0.24 | 1.1e-4 | **0** | 5.5e-5 | 0 | 5.1e-3 |
| MHXA (200k, 1-2) | 0.36 | 0.26 | 1.4e-4 | **0** | 6.5e-5 | 0 | 3.3e-3 |

Holds are drawn and enacted (`inv-MHS.txt`, 2,000 runs: a hold drawn in ~70% of runs, an AC round held in 25%,
released met 19%, unmet 18%). **Verdict: the funnel stops where it did, at step 5 (0 in 1.0M runs, vs Scenario 2 in
10k); the hold and SPLIT leave step 4 unchanged (1.0-1.4e-4 in every arm), and every activation is at a store
already promised beyond the NotAccept's ballot.** The hold makes the unpromised PreCommitted replica (B) *rarer*
(8.7e-3 -> 3.3e-3). **Why, and what is still missing.** (1) *The release is at the wrong moment for X.* A met hold
delivers the held NotAccept to r immediately after R's BeginRecovery reached r, i.e. just after r promised R's
ballot, so the NotAccept is always rejected: the hold builds the *stale* case (the replicas of R's quorum) but not
X's. X needs the NotAccept held **past X's own fetch** (release when r's Waiting fetch of T is answered, or once r is
PreCommitted), and with R's BeginRecovery, Accept and Commit never reaching r. A's R56 notes list this release ("X's
hold until its fetch F is answered") as not built. The unmet path (R's BeginRecovery to r lost) rejoins the pending
set with no condition on X's fetch. (2) *No coupling of the same recipient across the two genes.* The route needs
the recipient whose held NotAccept is released late to be the recipient for whom R's SPLIT ballot fate is lost
(X), and S (Apply only) to be in the other shard. The hold's draw (keyed by R's label) and R's SPLIT fates (keyed per
recipient) are independent, so the conjunction is still a product. (3) *The NotAccept's source.* The hold's holder
is X's coordinator in ~95% of drawn holds, whose AC rounds are mostly Accepts; the NotAccept of the Scenario route
comes from an invalidation at b1 by an earlier flow (holder "previous recovery", ~5% of drawn holds, and only for R's
index > 1). I did not measure which holds held a NotAccept (the funnel does not see the hold). **Proposal for Track
A (general, not fault-specific):** a release mode for a held request to r, *after r's next fetch of the transaction
is answered* (a Waiting/Home CheckStatus reply delivered to r), drawn per hold (e.g. `holdReleaseWeights` MET /
AFTER_FETCH / UNMET), and, for SPLIT flows, a keyed option to make one recipient's ballot fate lost *together with*
its held request's AFTER_FETCH release (the X row), plus a holder that is the previous flow's invalidation.
**A probe bug, fixed:** the funnel's activation hook cast the last delivered message to NotAccept; an activation
by a local NotAccept (at its sender, not a delivery) then threw inside the run, which counted as an attributed
failure (seed `0x5EED8C45`, ops 1-4, arms M and MH: `ClassCastException`, passes without the probe). It now marks
"activated outside a NotAccept delivery (local?)". FAIL lines print the root cause. The two Scenario detections
of `nap-scn-1-2.txt` re-checked with the fixed probe: genuine (`Cannot instantiate NotAcceptedWithoutDefinition for
status PreCommitted`). Earlier schedule-director funnels recorded no FAIL, so none was affected. **No genome
detects.**

**dataStoreDetectsFutureReads and the list store (the coordinator's coverage task, 2026-12-04; from the code, no
fault sites read; report only).** *What the flag promises* (`accord.api`, `accord.messages.ReadData`; there is no
javadoc): with it, (1) a read whose execute flags carry a unique HLC does not register listeners during its
execution (`requiresListenersDuringExecution`), and (2) reads (`fastReadsMayBypassSafeStore`) and writes
(`fastWritesMayBypassSafeStore`) may bypass the safe store; in both cases `ReadData.reply` instead asks the data
to validate itself, `Data.validateReply(txnId, executeAt, safeToReadHlc)` with `safeToReadHlc` = the read's unique HLC
(or executeAt's hlc), and answers Redundant if it fails. `Configure.validate` also requires the flag for
`ReplicaExecution.ALL` ("it does not validate the command state after a read, and so the read may race with its own
write"). So the promise is: **for every key a read returns, the returned data carries the timestamp of the latest
write applied to it, so that any write with a unique HLC at or above the read's is recognisable.** The default
`Data.validateReply` asserts `safeToReadHlc == 0`, i.e. a store that cannot detect must never be asked.
*The list store satisfies it:* (a) `ListStore` keeps per key one `Timestamped<int[]>`, the write's executeAt with
its unique HLC (`ListWrite.applySync` → `write(key, executeAt, ...)`), merged by maximum timestamp
(`Timestamped.merge`, which asserts that timestamp order and unique-HLC order agree and that values are prefixes in
that order), so an applied later write is never hidden by an earlier one applied after it; (b) `ListRead` puts each
key's stored `Timestamped` into `ListData` (keys: the stored value or EMPTY at `Timestamp.NONE`; ranges: every
present key, so a key a later write created is included); (c) `ListData.validateReply` returns false if any value's
unique HLC >= `safeToReadHlc` (this includes the read's own write, stored at the read's executeAt), and asserts
for the rest that the value precedes executeAt and its hlc is below `safeToReadHlc`, so a miss is an invariant
failure, not silent; (d) fetched (bootstrap) data is merged with its timestamps (`writeUnsafe` → merge), and reads
of unowned or retired keys are refused by `checkReadAccess`. Caveats, none a gap: detection is per key (all the
protocol needs: a future write conflicts on a key), conservative (a value in an unavailable range can make a read
Redundant), and a deleted key would be invisible, but the list store never deletes a key's value outside range
removal, which `checkReadAccess` guards. *Already exercised:* `BurnTestBase.burn` (used by the directed harness too)
draws `dataStoreDetectsFutureReads` at random per run unless a config overrides it, and then fast read/write
execution from all three values; so every `@control` run has it on half the time and MAY_BYPASS_SAFESTORE for
writes in ~1/6 of runs (confirmed in directed runs' logs, `bench/BC-cases-replay`, privileged-* configs that leave the flag unset as
the controls do: "fastWriteExecution=MAY_BYPASS_SAFESTORE dataStoreDetectsFutureReads=true"), with no false positives over ~10^7 control runs; plain `BurnTest` draws
`ReplicaExecution` at random as well. The configuration never run by the directed tests is **ReplicaExecution.ALL
with detection on**: the only configs with ALL (`replica-execution`, `-fixed`) force it off. **Verdict: yes, the list
store genuinely detects future reads; Request 19 proposes the config pair.** Note for the coordinator: per
`Configure.validate`, ALL without detection is permitted only through a `Faults` flag, so today's
`replica-execution-fixed` control is a configuration the implementation declares invalid. *Correction
(2026-12-04, implementing Request 19):* it passes because `Configure.validate` checks only the static `Configure`
fields, while `burn()` sets the per-run values on `ProtocolModifiers` by reflection afterwards, so no per-run
combination is validated; the new override code applies the MAY_BYPASS_SAFESTORE rule itself.
`replica-execution-detects-fixed` is the valid control.

**(d) privileged-multi-key: never detected; no harm route known.** *Switch:* `TopologyCollector` allows privileged
coordinator fast paths for transactions of several keys or shards (cf. `fc4a76988`: "disable ... for multi key
transactions (even when locally owned) until correctly implemented"; no test in that commit, no reproducer
anywhere; the 7 recorded detections are oracle false positives, above). Steps measured (keys 2; `pmk-*.txt`):

| step | TJ 1-2 | M 1-2 | TJ 1-4 | M 1-4 |
|---|---|---|---|---|
| a transaction of 2 keys | 0.63 | 0.63 | 0.77 | 0.77 |
| activated (a privileged multi-key TxnId; its keys in 2 command stores at the coordinator) | 0.25 | 0.25 | 0.36 | 0.36 |
| it commits on the (privileged) fast path | 8.1e-3 | 7.6e-3 | 1.6e-2 | 1.6e-2 |
| a recovery of it or of a conflicting transaction begins before it is Stable everywhere | 6.8e-3 | 6.8e-3 | 1.4e-2 | 1.35e-2 |
| failed | 0 / 10k | 0 / 10k | 0 / 10k | 0 / 10k |

The plausible precondition (a recovery that must reason about a privileged multi-key fast path) occurs ~1% of runs,
~20,000 per CPU-hour, with no failure in 40k runs or 12M recorded. Either the harm needs a condition not named
here, or it is unreachable in our scope (one epoch, no topology change). Verdict: **undecided**; the fault's
switch fires constantly, so it is not an activation problem. Without a route, no schedule can be built.
With `-conformance true` (`conf-k2.txt`, keys 2, -ops 1-4, 10k runs per arm, TJ and M): 0 failures on
privileged-multi-key and on not-accept-precommitted; on propose-no-mark-unstable (`conf-k1.txt`, keys 1): 0
failures although the switch fires in 5% of runs. So no current rule sees any of the three faults' first deviation.

**Per-fault verdicts (for the user):**

| fault | reachable under the schedule director? | where its funnel narrows | kind |
|---|---|---|---|
| propose-no-mark-unstable | **yes** (a TJ reproducer exists; ~7e-9 per run) | an Accept round discovering an undecided earlier write (4-9%); then that write decided *before* the later transaction while a replica already holds the later one Stable without it (joint < 1e-5) | little mass (late recoveries of the earlier transaction); an oracle rule could see the switch at 1-5% of runs (Open question 9) |
| replica-execution | **no: unreachable in this harness** | step 1: no blind write has an empty read (ListRead), and the second site needs a mode the configuration forbids | out of scope (harness data model); never genuinely detected |
| not-accept-precommitted | **not shown** (0 in 14.6M; no schedule built; round search on the near-miss genome: 0 of 1.06M variants, 2026-12-04) | a PreCommitted replica with a stale NotAccept in flight (~1e-4, as Scenario) that has *not* promised the deciding recovery's ballot (0/12; Scenario 2/2) | little mass: needs a replica absent from a whole recovery flow (per-flow, correlated absences); the fetch gate is not the binding step |
| privileged-multi-key | **unknown** (no harm route known) | no failure after its plausible precondition (~1% of runs) | never genuinely detected; needs a route (the authors?) before any generator work |

**General recommendations for Track A** (no fault-specific steering; each is a structural distribution change, to
be screened like any other): (1) *per-flow absences*: let a replica be absent from all rounds of one flow (a
recovery or invalidation that never reaches it), correlated across that flow's rounds, rather than per-round cuts
only; (2) *late recoveries relative to conflicting commits*: recoveries of an earlier transaction started after a
later conflicting one is Stable (both faults' Scenario routes have that order); (3) *keys 2 in the benchmarks*:
not-accept-precommitted needs two shards and privileged-multi-key multi-key transactions, so both are invisible at
keys 1 (the user's agreed keys-2 benchmarks cover this); (4) the history table above should replace "N detections ever" in the stock-take: two of
the four have no genuine detection at all.

- Commit `34d003dc`: `RecoveryConformance` (RR1, RR3, RR4, RR5, RD0, RD1, RD2, RD3), hooks, `-conformance`,
  FaultBench classification. Fingerprints identical.
- False positives found and fixed (oracle bugs, not implementation deviations):
  1. RD3 on `control` (schedule director, genome `-6136842893877540468`): the decision (Accept t0) was sent from
     inside the local task that commit-invalidated the awaited transaction (`Infer.InvalidateAndCallback` →
     `RecoverAwait` reply → `Propose`), before the store's state was written back. Fix: check decisions once local
     work has drained.
  2. RD1/RD2 on several controls (Scenario director, e.g. `control -genome 4391342622283751609`): the coordinator's
     request to the original coordinator timed out (`TIMEOUT Awaiting{6<-5:7:Recover}`) before it was delivered;
     the late reply was counted in Q though the callback never saw it. Fix: count only replies the coordinator still
     awaits (`DirectedNetwork.isAwaiting`; `onLocalReply`'s `delivered`).
- Commit `2fb8435b`: the two fixes above, and each store's keys of the recovered transaction taken from the
  request (a store that did not know the transaction creates its command in the replying task, so the reply-time
  state lacked it and RR3/RR4 skipped that store: a gap, not a false positive). Fingerprints identical; `BurnTest -s 1`
  956/0/41/2/1; `KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` pass.
- **Short control runs** (one JVM, `nice`, 1 trial x 30s per config, all 8 `@control` configs):

  | bench dir | director | detections | RD0 | RD1 | RD2 | RD3 | RR1 | RR3/RR4 | RR5 |
  |---|---|---|---|---|---|---|---|---|---|
  | `bench/BC-ctl1` (schedule) | schedule | 0/8 | 137,610 | 86,899 | 50,711 | 18,084 | 620,709 | 296,889 | 202,656 |
  | `bench/BC-ctl1` (scenario, before fix 2) | Scenario | **8/8 false positives** (fix 2) | | | | | | | |
  | `bench/BC-ctl2` (after fix 2) | Scenario | 0/8 | 237,341 | 185,882 | 51,459 | 31,451 | 1,054,420 | 330,954 | 204,449 |
  | `bench/BC-ctl3` (after `2fb8435b`, loop seed 2) | schedule | 0/8 | 143,028 | 90,188 | 52,840 | 18,231 | 646,858 | 308,140 | 207,190 |
  | `bench/BC-ctl3` (after `2fb8435b`, loop seed 2) | Scenario | 0/8 | 212,378 | 163,670 | 48,708 | 29,545 | 956,748 | 316,387 | 194,492 |

  (counts are rule checks, cumulative over the 8 configs; RD2/RD3 apply only to decisions from pre-accepted
  replies.) Roughly 4 x 10^4 runs per director per sweep, so about 1.6 x 10^5 clean control runs so far: far short
  of the 10^6 the plan requires (Request 1).
- **Short TUNED runs** (`bench/BC-tuned1`, schedule director, 1 trial x 20s per config, loop seed 3, conformance on
  then off; the oracle draws nothing, so both arms run identical sequences until a detection):
  - `recover-accept-skip-wait`: **detected by RD3 after 7 runs (0.2 CPU-s)** with the oracle; not detected in 20s
    without it (its baseline is 5/8 at 600s, `bench/stack1-slowscatter`). Reproducer: `DirectedBurn -config
    recover-accept-skip-wait -director schedule -conformance true -schedule-cross-recoveries 1.0 -schedule-slow 1.0
    -schedule-scatter 0.5 -genome 4451139663428129716` (recovery of `[1,100,64(KR),1]` proposed t0 while
    `[1,90,18(KW),2]`, reported as awaited, was only pre-accepted / accepted-invalidate anywhere). FaultBench's
    attribution (the same genome passes with no faults) accepted it.
  - `stable-fast-ignore-promised`, `privileged-commit-fail-stable`: detected by `agreement` in both arms at the same
    run (36, 128): the oracle neither helped nor hindered.
  - the other 11 `TUNED` configs: not detected in 20s by either arm (a single 20s trial says nothing about rates).
  - Oracle checks over the on-arm: RD3 16,469 (1 violation, the detection above), RD2 46,045, RD1 80,462, RD0
    126,507; replies RR1 571,415, RR3/RR4 269,360, RR5 187,891; no other violation.
- Overhead: not measured yet (Request 2 records runs and CPU per trial for both arms).

### Increment 2 (rules RD4, RR6, NP1-NP4; case counters)

- False positives found on short control runs and fixed (oracle bugs, each a permitted implementation behaviour):
  1. NP3 (`control`, schedule, genome `-3948888492073679702`): a recovery at b re-proposed, then stabilised with 2
     of 3 AcceptOKs in one shard because the value had been committed at ballot 0 already (`Stabilise` at b). Fix:
     skip when a Commit at a lower ballot, or an Apply or Read, was sent.
  2. NP4 (`control`, schedule, genome `-8119891174310201602`): a replica elided a decided earlier transaction
     (`[1,200,146(KW),5]`, recovered and committed) from a later PreAcceptOK's deps, which instead held a later
     write depending on it (transitive coverage). Fix: skip earlier transactions the replica holds decided,
     invalidated or truncated.
  3. NP2 and NP1 (`privileged-multi-key-fixed`, schedule, genome `-6658595330333916993`): a privileged coordinator
     pre-accepts itself without a local PreAccept, so its vote never appears as a reply. Fix: count it implicitly.
  4. NP3 (Scenario director: `medium-path-quorum-fixed -genome 6316135190334957045`, `track-stable-fixed -genome
     -5588746095599978514`, `control-epochs -genome 2705261414507260819`): replicas answered the Accept with
     `AcceptRedundant(committedExecuteAt)` and the coordinator committed without an AcceptOK quorum. Fix: skip when
     any Accept reply was not ok.
  Also RR6 first fired on replicas that had voted *later* than t0 for the superseding transaction; I restricted it
  to replicas that voted t0 and record the rest as an observation (Open question 3).
- **Short control runs** after the fixes (all 8 `@control`, 1 trial x 30s each): `bench/BC-ctl4` (schedule, loop
  seed 4: 0/8; Scenario: 3 NP3 false positives, fix 4), `bench/BC-ctl5` (after fix 4: Scenario seed 4 0/8, schedule
  seed 5 0/8). Rule checks in `BC-ctl5` schedule: NP1 52,621, NP2 8,830, NP3 52,023 (7,230 skipped), NP4 380,054,
  RD4 15,526, RR6 257,743; all earlier rules as before; no violations.
- **Short TUNED run** (`bench/BC-tuned2`, same settings as `BC-tuned1`, oracle on; the off arm of `BC-tuned1`
  applies, since sequences are identical): the same detections as increment 1 (recover-accept-skip-wait by RD3 in 7
  runs; the two agreement detections at the same runs); **no new rule fired** (NP1 57,276, NP2 9,442, NP3 50,934,
  NP4 410,509, RD4 16,995, RR6 277,431 checks). A null result at this length; Request 4 measures it properly.
- Commit `1f29195c` (`PathConformance`, RD4, RR6, case counters, observations). Fingerprints identical; the
  three test suites pass.

### Increment 3 (per-key S, privileged counting, case counters and features)

- Merged `directed-burntest` (`5acb96f7`) first: Fingerprints Scenario `0eb4d766afcbc06c`, schedule
  `d37961608d4d5b0d` (the new baseline), unchanged by my commits since.
- Commit `1813a65c`. Fingerprints identical; `KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` pass.
- False positives found and fixed (oracle bugs; both under the Scenario director only):
  1. NP2 (`replica-execution-fixed -conformance true -genome -2942670441642488671`): the fast path's commit reached
     the read replicas as `StableThenRead`, whose deps I did not collect, so the replies' deps looked uncovered. Fix:
     count the original coordinator's `StableThenRead`s; NP2 only for the original coordinator.
  2. NP2 (`track-stable-fixed -genome -2416009449252962902`, `replica-execution-fixed -genome
     -1690694418560462338`): a fast path's `StableThenRead`s and Commits are sent in different drains (reads first),
     so the proposal seen at check time is partial. Fix: NP1/NP2 compare deps only at keys the observed requests'
     deps cover (`PartialDeps.covering`).
- Short control runs: `bench/BC-ctl6` (schedule seed 6: 0/8; Scenario: 1 false positive, fix 1), `bench/BC-ctl7`
  (Scenario seed 6: 5 false positives of fix 2; schedule seed 7: 0/8), `bench/BC-ctl8` (after fix 2: Scenario seed 6
  0/8, schedule seed 8 0/8). `BC-ctl8` checks (schedule / Scenario): RD0 127,973 / 171,373; RD1 88,895 / 134,006;
  RD2 39,078 / 37,367; RD3 and RD4 11,492 / 23,051; RR1 567,736 / 768,694; RR3, RR4, RR6 246,593 / 244,273; RR5
  161,633 / 149,522; NP1 54,607 / 91,886; NP2 9,018 / 57,884; NP3 53,307 / 85,323; NP4 375,159 / 775,495.
- Guided smoke test with `-case-features true` (`control`, 30s, baseline arguments): runs, no violation. Without
  fixed keys guided mode fails for a pre-existing reason (Open question 4).
- Short TUNED run (`bench/BC-ctl7/tuned-on.out`, schedule director, 20s per config, loop seed 3, on the merged code,
  before fix 2): recover-accept-skip-wait by RD3 in 12 runs; stable-fast-ignore-promised by `chosen` in 15 runs;
  nothing else in 20s; no new rule fired.

### Request 3's detections (increment 2 at `1f29195c`): an oracle bug, fixed in increment 3

- Request 3 (`bench/BC-fp2-schedule`, loop seed 7) found 2 `conformance` detections on a control, both
  `NP2_FAST_COMMIT` on `privileged-multi-key-fixed -keys 2` (schedule director, after 150 and 350 CPU-s):
  `DirectedBurn -config privileged-multi-key-fixed -keys 2 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates
  0.3 -director schedule -conformance true -schedule-cross-recoveries 1.0 -schedule-slow 1.0 -schedule-scatter 0.5
  -genome -1366362639437177254` (and `-genome 118872047530586655`).
- Diagnosis (scratch worktree at `1f29195c`, plus a diagnostic listing the coordinator's commit requests): the fast
  path of `[1,200,16(KR),3]` sent four `StableThenRead(StableFastPath)` with deps `[[1,100,2(KW),4]]` covering key
  47225, and one `Commit(StableFastPath)` with deps `[]` covering only key 57116. All 7 PreAcceptOKs voted t0, with
  deps `[[1,100,2(KW),4]]` at 47225 or none, so the commit's deps are exactly the union of the replies' (Inv 5 holds).
  The increment-2 oracle collected deps from Commits only, so the replies' dep at 47225 looked uncovered.
  **Oracle bug, not an implementation deviation**: the same bug as increment 3's NP2 fix 1 (the fast path's
  StableThenReads), which the Scenario director had hit earlier.
- Fixed in `1813a65c`: replaying both genomes at `1f29195c` with the increment-3 oracle files
  (`RecoveryConformance`, `PathConformance`, `RunFeatures`; the oracle draws nothing, so the runs are identical)
  gives no violation. The scratch worktree is removed.
- Re-validation at head (increment 3, merged code; the runs differ from `1f29195c`'s): `bench/BC-pmk`,
  `privileged-multi-key-fixed` with the baseline's arguments and `-keys 2`, schedule director, loop seed 7, 2 x 200s:
  **0/2 detected, no violation** (NP2 10,004 checks; NP1 188,427; NP3 181,927; NP4 1,664,911; RD0 343,747; RR1
  1,811,359). At the old oracle's rate (2 in ~500 CPU-s) about 1.6 would be expected in 400 CPU-s, so this supports
  the fix but is not strong evidence alone; Request 5 covers this config at length.

### Increment 4 (fresh session): RR7, RP1, C-qi cases; two oracle bugs fixed; a finding

- **Request 3's `Scenario` detections** (`bench/BC-fp2-scenario`: 2 x NP2 on `privileged-multi-key-fixed -keys 2`,
  genomes `-4540221816980359567`, `8149903988901924726`): confirmed as the oracle bug fixed by `1813a65c`. At head
  neither genome violates anything; disabling only the collection of `StableThenRead` deps (keeping their key
  coverage, i.e. increment 2's behaviour) reproduces both violations verbatim (`commits
  [StableThenRead:StableFastPath:[[1,100,64(KR),4]]]`, replies' deps uncovered).
- **Oracle bug 1 (RD2, ballot-less CommitInvalidate).** `bench/BC-ctl9` (the previous session's uncommitted code,
  `Scenario`, `track-stable-fixed -conformance true -genome -1649315098845055707`) and Request 5's partial results
  (`bench/BC-fp3-schedule` at `1813a65c`: RD2 on `medium-path-quorum-fixed`, `track-stable-fixed` and
  `privileged-epochs-fixed`, all `-genome 6591470078599909990`, i.e. one run) report "invalidated though no reply
  rejects, the fast path condition holds". A `CommitInvalidate` carries no ballot; the oracle attributed it to the
  sender's latest undecided recovery, but the sender had learned of another ballot's invalidation (e.g. a later
  recovery by the original coordinator at `[1,540007,0,6]`, whose NotAccept quorum invalidated it). Fix: if another
  ballot's NotAccept had an OK, or a BeginInvalidation was sent, the CommitInvalidate is not the recovery's decision
  (observation `commit-invalidate-learned`, which, made fatal, fires on Request 5's genome: confirmed). **Request
  5's RD2 detections are therefore false positives, fixed here.**
- **Oracle bug 2 (RR7's first form).** The previous session's RR7 failed on rejects explained by the implementation's
  transitive dependency elision; split into RR7 proper and the elision class (Decision 12). Three refinements were
  needed (each found as an RR7 detection on a control, `Scenario`): candidates that became accepted between delivery
  and reply (`control -genome -7561448108824424072`); transitive paths through transactions the replying node does
  not hold (`replica-execution-fixed -genome 1656260207360250292`); and RR7 (b) for privileged transactions, whose
  fast path also needs the coordinator's own (local, unobserved) t0 vote (`medium-path-quorum-fixed -genome
  -7682223337386248709`: 5 of 7 replicas voted t0, fq = 5, but the coordinator did not): (b) now skips them.
- **RR7 (b) is the powerful form.** Of the elision-class rejects in `bench/BC-ctl12` (`Scenario`, 8 x 30s), 4 came
  after a real fast commit and 9 while a fast quorum of t0 votes had been cast; RR7 proper: 69,074 checks.
- **Step 4 (privileged counting when the coordinator does not replicate every shard): unreachable in correct
  configurations.** Without faults, the implementation selects a privileged fast path only for a single key whose
  shard the coordinator replicates as an elector (`TopologyCollector.BestFastPath.one`, `SupportsPrivilegedFastPath`:
  "we cannot safely support fast decisions across multiple keys or local shards until we implement the full multi
  shard coordinator optimisation"); multi-key transactions are `Unoptimised`. So RD2's privileged counting needs no
  per-shard coordinator, and the case is checked as a rule instead (RP1): 0 violations in 21,304 checks
  (`bench/BC-ctl12`, both directors), and `privileged-coordinator-outside-a-shard` was never observed in
  `bench/BC-ctl9`. The paper's multi-shard optimisation (a coordinator per shard) is not implemented; if it is, RD2
  must count `isCoordIn` per shard.
- **Step 3 (are the extra rejects safe?)**: see Open question 2 (updated). In short: the implementation's reject
  conditions were re-read from `CommandsForKey.visit`/`BeginRecovery.Visitor`; an earlier transaction that is only
  accepted is never a reject cause (its deps are known only until its TxnId, so it is `NOT_ELIGIBLE` and awaited),
  so the TLC variant the previous session ran (`bench/BC-tla/ea`, `inv`: any accepted earlier transaction rejects)
  modelled a reject the implementation does not make; its simulations (~4.4M states, no violation) are moot and were
  not continued. Each extra reject is instead tested by RR7: no violation of RR7 proper on controls (below).
- **Short control runs** (all 8 `@control`, 1 x 30s, both directors): `bench/BC-ctl10` (aborted, superseded),
  `BC-ctl11` (seed 12: schedule 0/8; `Scenario` 1 RR7, refinement 1), `BC-ctl12` (seed 13: schedule 0/8, `Scenario` 1
  RR7, refinement 2), `BC-ctl13` (seed 14: schedule 0/8; `Scenario` RR7 on 3 privileged configs, one run, refinement 3), `BC-ctl14`
  (seed 15: both 0/8), `BC-ctl15` (seed 17, the elision class now also needs id committed somewhere: both 0/8; RR7
  proper 44,019 / 90,527 checks, RP1 9,529 / 13,851), `BC-ctl16` (seed 18, `Scenario`, final code: 0/8; RR7 proper
  84,752 checks; elision-class rejects 568, of which 10 were wrong (1 after a fast commit, 9 with a fast quorum of t0
  votes), and **none** without a commit at a quorum-intersecting majority, as Open question 5's argument requires).
  In all, about 1.4 x 10^5 control runs at the final code or one refinement before it, far short of the 10^6 the plan
  asks for: Request 7.
- A first form of the durability check, applied to *all* elision-class rejects (`BC-ctl14/15`, observation
  `rr7-elision-not-committed-at-quorum`, since removed) (`BC-ctl14/15`, 874 of 1,094 in the schedule director) showed that the liberal class also
  holds rejects that are not wrong at all (id committed slowly, at a ballot); the durability check is therefore made
  only for rejects shown wrong (`rr7-elision-wrong-reject-not-durable`).
- Commit `9b42cc97`. Fingerprints identical (Scenario `0eb4d766afcbc06c`, schedule `d37961608d4d5b0d`);
  `KnownDetectionsTest`, `DirectedHarnessTest`, `DirectedBurnTest` pass; `BurnTest -s 1` 956/0/41/2/1.

### Request 5's RD2 detections (`bench/BC-fp3-schedule`, at `1813a65c`): an oracle bug, not a deviation

The coordinator asked for a diagnosis of `RD2_FAST_PATH` on `medium-path-quorum-fixed`, `track-stable-fixed` and
`privileged-epochs-fixed` (one run: `-genome 6591470078599909990`, schedule director, `-schedule-bind order
-schedule-starts direct`).
- **Reproduced exactly**: only the two oracle files differ between `1813a65c` and head, so I compiled `1813a65c`'s
  `RecoveryConformance` and `PathConformance` into an overlay on head's classpath: `medium-path-quorum-fixed` fails
  with the same message ("recovery of `[1,200,34(KW),3]` at `[1,1000103,0,5]` invalidated though no reply rejects
  ..."). At head it passes.
- **What happened** (`ProtocolModel` for `[1,200,34(KW),3]`, a privileged transaction coordinated by node 3):
  1. PreAccept to `[1, 2, 4, 5]`: delivered to 1, 4, 5; node 1 voted t0, node 5 voted later, node 4 nacked, node 2
     never received it. So at most nodes 1 and 3 (the coordinator, implicitly) voted t0, below any fast quorum of
     the 5-replica shard (≥ 3). **The fast path was impossible.**
  2. Node 5 began recovery at `[1,1000103,0,5]` and gathered replies from 1, 2, 3 and 4, but **never sent any decision
     at that ballot**: no Accept, NotAccept, Commit or Apply at 1000103 appears in the trace.
  3. Node 1 began a recovery at the higher ballot `[1,1000106,0,1]` (replies from 3, 4, 5) and invalidated:
     `NotAccept@[1,1000106,0,1]` OK from 3, 4 and 5, plus node 1 itself: 4 of 5, a quorum. **The invalidation was
     chosen at 1000106.** At head, the oracle checks that recovery's decision too (RD0-RD2), and it passes.
  4. Node 5, having learned of the invalidation, sent `CommitInvalidate`. That message carries no ballot. The
     increment-3 oracle attributed it to node 5's latest undecided recovery (1000103) and judged it as that
     recovery's decision: the false positive.
- **So neither the privileged boundary clause nor the implementation is at fault.** The defect is in how the oracle
  attributes a ballot-less `CommitInvalidate` to a recovery. `bench/BC-ctl9`'s `track-stable-fixed -genome
  -1649315098845055707` (`Scenario`) is the same mechanism: 8's recovery at 605 is preempted by 6's at 540007, which
  invalidates.
- **Fix** (increment 4, `9b42cc97`, tightened in `90167f7c`): a `CommitInvalidate` is not taken as the sender's
  recovery's decision when another ballot's invalidation had already been *chosen*, i.e. its NotAccept OKs (plus its
  coordinator's local one) form a slow quorum in every shard of its scope, or when a BeginInvalidation was sent. In
  `9b42cc97` any single OK sufficed; I now require the quorum, so that a recovery cannot hide an invalidation of its
  own behind another ballot's merely proposed one. Controls stay clean (`bench/BC-ctl17`, both directors, 8 x 30s,
  seed 19). Such cases are observed as `commit-invalidate-learned`, which can
  be made fatal; both genomes above trigger it. RD2's rule itself is unchanged.

### `BC-fp3-scenario`'s NP3 detection (at `1813a65c`): an oracle bug, fixed in `1de88bae`

`NP3_ACCEPT_QUORUM: [1,200,144(KR),6] committed at [1,202,0,7] without an AcceptOK quorum of Shard[0#46800,0#49920]
... (3 of 4)` (`privileged-multi-key-fixed -keys 2 ... -genome 9178927169477078431`, `Scenario`). It reproduced at
head (`90167f7c`), so increment 4 did not cover it. A message trace (new option
`-Daccord.directed.conformanceTrace=[1,200,144(KR),6]`) shows:
1. Every PreAccept recipient voted t0. The privileged coordinator 6 became Stable locally, but its commits are not
   in the trace: it was stopped.
2. Node 1's progress log fetched the outcome from 6 (`CheckStatusOk ... maxSaveStatus:Stable`), so node 1 became
   Stable without any Commit message being sent to it.
3. Node 7 recovered at `[1,202,0,7]`. Its quorum included node 1's `RecoverOk{status:Stable, executeAt:t0}`, so the
   value was known to be decided (R l.61-67: commit and stabilise it; no Accept is needed). The implementation still
   ran an Accept round (`Accept{kind: SLOW ...}`, it seems to complete deps for the key where node 1's reply had
   `DepsUnknown`). It committed `CommitSlowPath` after 3 of the 4 AcceptOKs that shard needs (from 7, 4, 5), while
   6's `AcceptRedundant` was still in flight.
4. NP3's existing exemption covered a decision learned from a Commit sent at a lower ballot, or from an Apply or Read
   message. It missed a decision learned by fetching.

Fix: NP3 is skipped when a reply in the recovery's quorum reports the transaction decided (PreCommitted or later, not
invalidated or truncated). This is observed as `np3-recovery-learned-decision`, which can be made fatal; it fires on this
genome. The value is still checked by RD1 against those replies. This is the paper's own path (commit what U
reports), so the rule is not weakened beyond the paper. Controls stay clean (`bench/BC-ctl18`, `BC-ctl19`).

**RR7 (b) and privileged transactions, settled.** `9c099c98`'s first draft counted a privileged coordinator's own t0
vote, taken from its PreAccepts' `hasCoordinatorVote`. It then failed on `medium-path-quorum-fixed -genome
-7682223337386248709`: 6 of 7 had voted t0 for `[1,60101,66(KW),1]`, including its coordinator 1, yet a recovery
whose quorum held coordinator 1 invalidated it (R l.88-92). Replica 4 later rejected because a later read omitted the
now invalidated transaction from its deps. That is consistent with the paper: in the optimised protocol, t0 votes do
not make a fast path until the coordinator commits itself (osdi26 N l.69, PreCommit to `shardCoords`), and it cannot
do so after joining a recovery. So (b) stays off for privileged transactions, now for the right reason (Open
question 6).

### Request 7 (`bench/BC-fp4-schedule`, `BC-fp4-scenario`, at `07c983be`): no oracle detections

- **Conformance: 0** in 32 trials x 600s (`@control`, both directors, `-loop-seed 16`): schedule 0/16 (9.4 x 10^6
  runs), Scenario 0/16 except the failure below (1.2 x 10^7 runs). This is the first false-positive run with the
  director's direct Recover/Invalidate starts (track-A defaults), so the CommitInvalidate attribution (`90167f7c`),
  NP3's learned-decision exemption (`1de88bae`) and RR7/RP1/C-qi-6 held against them too.
- **One control failure, not the oracle's**: `control-epochs` trial 1 (Scenario), `invariant` after 285s, 45,981
  runs: `DirectedBurn -config control-epochs -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3
  -epoch-changes 0.5 -epoch-orders 0.5 -epoch-quorums 0.5 -epoch-learns 0.5 -second-epoch 0.5
  -recovery-coordinators 0.3 -max-conflict-shapes 0.5 -conformance true -genome -8115917411336118879`. Reproduced
  at the merge, **also without `-conformance`**. Stack: `Bootstrap.withMaxConflict` adopts the max conflict's epoch
  (`minEpoch = max(minEpoch, success.epoch())`, 3) while the bootstrapping node's current epoch is 2;
  `withQuorumBound` -> `DurabilityService.sync` -> `ShardScheduler.start` -> `Node.nextStaleReservedTxnId` ->
  `Node.epoch` -> `ActiveEpochs.maxEpoch(3, ...)` -> `getKnown(3)` throws `IllegalArgumentException: Topology 3 is
  not ready. Current topology 2` (`getKnown`'s caller is "expected to have verified" the epoch; nothing does).
  It is thrown inside `CoordinateMaxConflict`'s success callback, so `AbstractCoordination.onCallbackFailureExclusive`
  calls `setDone` a second time and `Invariants.require` throws the reported `IllegalStateException: null`. So two
  implementation defects, as I read them: (1) a bootstrap can take a TxnId epoch from a peer's max conflict before
  the node knows that topology (it should await the epoch, as coordinators do); (2) exception safety: a throwing
  success callback double-completes the coordination. Not in my track (epochs; `-max-conflict-shapes` and
  `-epoch-learns` are director mechanisms that make the node learn epoch 3 late). First occurrence in the bench
  directory (no other `trials.tsv` has it); `control-epochs` runs only ~160 runs/s under Scenario (as in
  `BC-fp-scenario`, `BC-fp3-scenario`: pre-existing), so it is rare per run. Not fixed; for the coordinator to route.
  The other Scenario epoch trial, `privileged-epochs-fixed`, was `inconclusive cpu=1` (as in `BC-fp3-scenario`).
- **`rr7-elision-*`: not in Request 7's outputs** (ParallelBench's workers print no `observed` lines; the same limit
  as Request 9's). From the short check after the merge (`bench/BC-ctl20`, `@control` 1 x 30s, seed 23; clean on
  both directors): Scenario `rr7-elision-reject=569`, `-after-fast-commit=19`, `-with-fast-quorum=8`;
  **`rr7-elision-wrong-reject-not-durable` absent**, consistent with Open question 5's safety argument (BC-ctl19 at
  the old defaults: 493 / 6 / 7). The schedule director with the baseline's `-keys 1` shows none (as in BC-ctl19).
  Also seen there: one `reject-earlier-accepted` (Open question 2 (b): a residue label).

### Request 8 (`bench/BC-measure4-*`, at `07c983be`): the oracle's contribution, measured

Arms: `BC-measure4-quick` (`@tuned,@unseen`, 4 x 120s, `-conformance true`) vs `BC-measure4-quick-base` (same
commit and arguments without it); `BC-measure4-long` (9 hard configs, 4 x 600s, with it) vs `stack2` (same commit,
8 x 600s, without it). Both arms use the same loop seed, so trial k runs the same genomes: every TUNED trial that
the oracle did not end ended identically in both arms (same outcome, message and run index; CPU-seconds 1-4%
higher with the oracle). So the oracle's effect is exactly its own detections:

- **`recover-accept-skip-wait`: RD3_WAITS, 4/4 in both arms**, MTTD 0.1s (runs 32-185). Base: 1/4 at 120s
  (`invariant`, 72s), 2/4 in stack2's matched trials 0-3 (3/8 overall; `invariant`/`agreement`, 70-520s). Rate
  ratio ~4,000x (quick) and ~7,000x (long, matched), p < 0.001.
- **No other conformance detection**, by any rule (RD0-4, RR1-7, RP1, NP1-4), on any TUNED or UNSEEN config.
  Detections by kind with the oracle, quick (16 TUNED x 4): `agreement` 11, `invariant` 5, `chosen` 3,
  `verifier` 1, `conformance` 4 (all RD3); base: 11, 6, 3, 1, 0 (RD3 replaced one `invariant` and added 3). Long
  (9 x 4): `conformance` 4 (RD3), `agreement` 4, `invariant` 3; stack2's trials 0-3: `agreement` 5, `invariant` 4
  (RD3 replaced one of each, on `recover-accept-skip-wait`).
- **Scores.** TUNED mean P@120s 0.33 -> 0.37 (16 configs). Hard configs, P@600s: 0.25 -> 0.31 against stack2's
  matched trials 0-3 (`bench/BC-stack2-t03`, a filtered copy of its trials.tsv); 0.21 -> 0.31 against all 8 trials,
  but `medium-path-quorum` (0.13 -> 0.27) and `privileged-skip-earlier-wait` (0.36 -> 0.49) differ only by the
  trial subset, not the oracle. UNSEEN group: P@120s 0.00 -> 0.00 (6 configs; the long run has none).
- **Overhead**: undetected trials, runs per CPU-second 1060 vs 1087 (quick, -2.4%), 1091 vs 1112 (long, -1.9%).
- **A gap, shown by a shared genome.** stack2's `recover-accept-skip-wait` and `privileged-skip-earlier-wait`
  (both `privilegedSingleKey`) fail on the same genome (`-genome -149432533341814369`, trial 2, run 81,719) with the
  same linearizability violation; `control` and `medium-path-quorum-fixed` pass it, so each fault causes it. With
  `-conformance true` the oracle catches the first by RD3 and misses the second (replayed at head): a replica's
  BeginRecovery reply that omits an earlier undecided conflicting transaction from W is not checked when a
  privileged coordinator is involved. The paper's optimised W (R l.41) requires it, and the implementation means
  to follow it in exactly that case (`RECOVER_REPLY_WAIT_PRIVILEGED`); Open question 1 explains why the unprivileged
  case is not checked. Next increment's candidate (an RR4 extension); its gain on that TUNED config would be
  in-sample, so its value should be read off the other configs and the controls.
- **Integrity note.** While locating `privilegedSingleKey`'s uses in `FaultBench`, a `sed` range printed one
  UNSEEN config's one-line description (an `add(...)` next to `track-stable-fixed`). I did not use it, and the
  increment proposed above follows from the rule table (row "W (optimised)", written in increment 1).

### Request 10 (`bench/BC-fp5-*`, `BC-measure5-*`, at `b9ca51b2`)

**(a) False positives** (`@control`, 2 x 600s, loop seed 25; runs: schedule 9.3M, `-keys 2` schedule 6.8M,
Scenario 10.9M, `-keys 2` Scenario 9.7M):
- `BC-fp5-keys2-scenario`: clean (16/16).
- **RR8_OPTIMISED_WAIT, 10 detections, 2 genomes** (`BC-fp5-schedule`: `privileged-multi-key-fixed` trials 0, 1;
  `BC-fp5-keys2-schedule`: the four privileged controls, trials 0, 1; the same run index per trial, so the same
  genomes). Example: replica 3 holds `[1,100,146(KW),4]` as AcceptedInvalidate. Its coordinator's NotAccept named
  only key 47225; its PreAccept to 3 was never delivered; its definition came later by a BeginRecovery. The recovered
  `[1,200,162(KW),4]` touches only 57116. The implementation's CommandsForKey for 57116 never registered the earlier
  transaction, so its reply has nothing to wait for. The oracle's Fact is per store (status AcceptedInvalidate, owns
  both keys) and wrongly placed it at 57116. **An oracle bug**; `d1174e86` drops accepted no-ops from RR8 (pre-accepted
  ones are registered at every key of the PreAccept). Both genomes pass at `d1174e86`; the in-sample genome
  (`-149432533341814369`) is still caught. Not covered: an accepted no-op at a key where it *is* registered (the
  implementation waits there when privileged, so nothing is lost relative to the implementation's own claim).
- **RR7_REJECT_NOT_FAST, 8 detections, 2 genomes** (`BC-fp5-scenario`, trials 0 and 1 of five and three configs;
  single key). Example (`bench/BC-fp5-diag/rr7.repro`, `control -genome 2533986115268912572`, reproduces at
  `d1174e86`): `[1,100,0(KR),2]` has t0 votes from 1, 5, 6, 7 (fq = 4 of shard 1, 4, 5, 6, 7), yet 4 rejects its
  fast path in reply to a BeginRecovery at `[1,102,0,1]` because it holds `[1,202,2(KW),4]` committed at
  `[1,204,0,4]` with *empty* deps (so no elision explains it). For a write committed at 204 to lack an earlier read
  that a fast quorum voted for at t0, its commit deps (the union of AcceptOK deps at 204) must come from replicas
  that did not know the read. Each voter knew the read; a voter that had accepted the write first would have voted
  later than 204. So either the write's commit did not come from an Accept round over that shard, or the votes the
  oracle counts were not all cast. **Undiagnosed: an oracle error or a real divergence** (the latter would be a safety
  issue if the coordinator could commit the read on the fast path). Request 7 (seed 16, same Scenario director and
  Fingerprint) had none. Open question 7.
- `control-epochs`/`privileged-epochs-fixed` (Scenario) `invariant`, same run: the known bootstrap exception
  (`Topology 3 is not ready`, Request 7), not the oracle's.

**(b) Value** (matched arms, same seeds; trials end identically apart from the oracle's detections):
- quick (`@tuned,@unseen,@heldout2`, 4 x 120s): TUNED by kind, with/without: agreement 9/9, chosen 6/6, invariant
  3/3, conformance 11/0. Conformance: `recover-accept-skip-wait` RD3 4/4 (mean 0.05s; base 0/4),
  `privileged-skip-earlier-wait` RR8 4/4 (0.01s; base 0/4, in sample), `privileged-multi-key` 3/4: **the RR8 no-op
  false positive** (2 attributed, 1 unattributed), not detections. TUNED mean P@120s 0.28 -> 0.45 as measured,
  **0.28 -> 0.41** without those. UNSEEN 0.00 -> 0.00. **HELDOUT2 group 0.71 -> 0.81** (group only; its conformance
  detections are by RD2, RD3, RR1, RR3, RR4, NP1, none by RR8 and none unattributed: increments 1-4's rules, out of sample).
- long (9 hard configs, 4 x 600s): TUNED P@600s **0.19 -> 0.39**, all from RD3 (`recover-accept-skip-wait` 4/4) and
  RR8 (`privileged-skip-earlier-wait` 4/4, in sample). Note for the coordinator: without the oracle, both are 0/4
  at the new defaults (stack2 at the old ones: 3/8 each).
- overhead (undetected trials): 1,059 vs 1,089 runs/CPU-s quick (-2.8%), 1,087 vs 1,097 long (-0.9%).
- **RR8 out of sample: no gain.** Its only TUNED detections are the in-sample config and the false positive; no
  HELDOUT2 or UNSEEN detection is by RR8. Its value is the general rule (cheap, clean after the fix), not measured
  detections.

### Increment 5 (`0131b32e`): RR8, the optimised W where a privileged coordinator is involved

- **Rule.** R l.41 (`optimized = true`): W holds every conflicting earlier transaction (t0' < t0) in phase init,
  preaccept, precommit or accept whose command is known, whatever its deps or ts'. The implementation's
  BeginRecovery waits for earlier PREACCEPTED/NOTACCEPTED ones only if either transaction has a privileged
  coordinator (its comment: "if either transaction use the optimisation, we must wait for the earlier
  transaction"). RR8 checks the paper's clause exactly there: each such earlier transaction held stably (same fact
  at delivery and reply) on an owned key, witnessing us, with its definition known, pre-accepted or accepted as a
  no-op (`AcceptedInvalidate`), must be in the reply's `simpleWait` or `simpleNoWait`, unless the reply rejects.
  Not checked: earlier *accepted* transactions with ts' < t0 (the implementation never waits for them; they are
  not in Definition 2's unoptimised W either, and the paper's optimised W needs them only for its medium-path
  structure, as Open question 1 argues); PreCommitted earlier transactions (the reply is inconclusive there already).
  Unprivileged pairs remain the C-rr-7 observation.
- **Derivation, not steering**: the row was in the rules table since increment 1 ("W (optimised)", marked finding?);
  `privileged-skip-earlier-wait`'s miss (Request 8) showed that the privileged half could be checked. That config's
  result is therefore in-sample: 2/2 at 6 and 20 runs, 0.3-0.5s (`bench/BC-rr8-psew`, 2 x 60s; Request 8's
  baseline 2/4 in 600s). The shared genome (`-149432533341814369`) is caught at run 1 of the replay:
  `RR8_OPTIMISED_WAIT: 4 holds [1,100,64(KR),4]:PREACCEPT ... earlier than [1,200,66(KW),7] ...`.
- **Controls**: `bench/BC-ctl21` (`@control` 1 x 30s, loop seed 24, schedule with baseline arguments, then
  Scenario): 0 detections; RR8 checked 50,169 (schedule) and 16,001 (Scenario) times, violated 0. Known-detections,
  harness and DirectedBurn tests pass; Fingerprints Scenario `0eb4d766afcbc06c`, schedule `a6980a651f7854fd`.
- **`OBSERVATION_MADE_FATAL`**: `-Daccord.directed.conformanceFatal=<names>` now reports `OBSERVATION_MADE_FATAL:
  <name>: <example>` (a new last `Rule`, never counted as checked).

### Request 14 (`bench/BC-wp3`, at `6896cb54`, 2026-11-29 21:16-22:08): Open question 3's targeted run

- Gates identical (four Fingerprint lines; seven tests pass). `@control` 1 x 300s, `-conformance true`: no
  detections, both directors.
- Observations (schedule / Scenario): `wp-not-reported-after-later-vote` 3,067 / 516;
  `wp-unreported-coordinator-outside-q-t0-proposed` 51 / 16; **`wp-unreported-then-fast-commit-without-dep` 0 / 0**.
- Reading: the paper-relevant situation (a recovery proposes t0 while the only replicas that could have reported a
  later privileged transaction's coordinator deps lacking us omitted it, and its coordinator is outside Q) occurs
  ~67 times in 80 CPU-minutes, a superset of the l.97-100 boundary case. In none did that later transaction then
  commit on the fast path without the recovered one in its deps. So the implementation compensates in every
  instance seen, most likely because the later transaction's fast path then fails (its coordinator's deps lack us,
  and electors that pre-accepted us first report us). Evidence, not proof: 67 instances, and not all at the
  boundary count. Open question 3 stays open at low priority; next step, if wanted, is counting the exact boundary
  (it needs RD2's per-shard electorate counts) to see how many of the 67 the paper would have invalidated.

### Proxy validation: do RarePanel rows and activation rates predict hard-set detections? (2026-12-02, `bench/BC-proxy`)

**Data.** 12 hard-set arms at seed 81 (TUNED only; UNSEEN and HELDOUT2 not used): A34 (g5), P, SP, S3N2, S4b, S4bO,
TJ, TJT, TJC, W12 (K60m crash law, -ops 1-2), W14 (-ops 1-4), W (-ops 1-6 weights 1/1/2/4/2/1); 9 configs x 8 trials
x 600s each. Per arm and config: d detections over R runs of exposure (trials stop at detection). **Model:** per-run
censored exponential (= Poisson in runs, so the benchmarks' machine load, e.g. SP's 621 runs/s, drops out; a
proportional proxy per run is then also proportional per CPU-hour). M0 constant rate; Mb rate = k x^b with the
proxy x per run profiled from its counts (joint likelihood); Sat free rates. Reported per fault: heterogeneity
(M0 vs Sat: do the arms differ at all?), LR(Mb vs M0) with b's 95% profile interval, the deviance of b = 1 (is
proportionality consistent?), Spearman rho. Two arm sets: all 12, and the 10 at -ops 1-2 (where the schedule
parameters are chosen; the workload arms inflate everything per run).

**Pre-specified route rows** (fixed before the panel results, from the fault descriptions and C-coverage's case
definitions; panel rows counted on the matching control: privileged single-key faults on `medium-path-quorum-fixed`
+ `privileged-epochs-fixed`, safe() faults on `control` + `control-epochs`; and on all @control):
- recover-await-committed: RA F5, F6, F7, F8; C-stbl-c-bc (the boundary RA2 guards).
- recover-accept-skip-wait: C-stbl-c (a wait resolved to propose t0); C-rec-9.
- privileged-skip-earlier-wait: C-rec-9; C-stbl-c.
- committed-no-wait: C-stbl-c-b; C-stbl-c.
- privileged-coord-wp: WP not reported after later vote; Q3 situation.
- medium-path-quorum: rec Q NEITHER, minimal overlap with X's decision quorum; rec Q NEITHER; straddles.
- discard-preaccept-deps: rec Q NEITHER, inv Q NEITHER (weak a priori).
- fast-quorum-medium-path, propose-no-mark-unstable: none a priori (activations only).

**Results, steps 1-2** (RarePanel `panel.out`/`panel-agg.json`: @control, 12 arms x 250k matched seeds, 3.0M runs,
all passed, ~1.3 CPU-h; ActivationRates `act.out`: 9 hard configs x 12 arms x 1500 genomes; tables `verdict.out`,
`wratio.out`, `pooled.out`). b is the elasticity of detections in the proxy (1 = proportional); its grid is
[-2, 4], so 4.05 or -2.05 means "at the bound" (the proxy is nearly flat across the arms while detections move).
- **Which faults' detection rates differ across arms at all** (heterogeneity, M0 vs Sat): all 12 arms:
  discard-preaccept-deps p 3e-6, medium-path-quorum 4e-4, recover-accept-skip-wait 0.003, privileged-skip-earlier-wait
  0.07; the 10 -ops 1-2 arms: only discard (0.01), medium-path-quorum (0.04), recover-accept-skip-wait (0.01).
  committed-no-wait (21 detections), privileged-coord-wp (87, near-saturated 5-8/8, het p 0.57), recover-await-committed
  (6), fast-quorum-medium-path (6), propose-no-mark-unstable (1): **no proxy can be validated or refuted on them**
  among the schedule arms (undecidable), whatever the row.
- **Activation rates (trial counts per run, and ActivationRates' activated share)**: flat across the -ops 1-2 arms
  (within +-15% for every fault, e.g. discard 0.124-0.136 activated, while its detections per run vary 4.9-23.7 per
  10^6 runs). They track the workload only. Among schedule arms they predict **only recover-accept-skip-wait** (b at
  the bound, LR p 3e-5, rho 0.42-0.79: right direction, its spread 1.0-1.8x against detections' 1.1-6.4 per 10^6).
- **Panel rows, pre-specified**: `rec Q NEITHER` (and its min-overlap/straddles sub-rows) **predicts
  medium-path-quorum** (all: b 1.14 [0.70, 1.55], 61% of the heterogeneity explained; ops12: b 1.55 [0.40, 3.0], 37%)
  **and discard-preaccept-deps** (all: b 0.99 [0.70, 1.30], 64%; ops12: b 0.76 [0.15, 1.40], 24%; proportional
  consistent in both; discard's row was "weak a priori"). C-stbl-c and C-rec-9 do **not** predict
  recover-accept-skip-wait (ops12: C-rec-9 b < 0, the wrong direction; C-stbl-c flat). C-stbl-c fits
  privileged-skip-earlier-wait over all 12 arms (b 0.71 [0.25, 1.10], 31%) but that rests on the workload arms.
  WP-not-reported and Q3 rise 4-16x per run with the workload while privileged-coord-wp's detections do not
  (b 0.3 [0.05, 0.55]; b = 1 rejected, p 1e-5): **not predicted** across workloads. RA F5-F7 and C-stbl-c-bc for
  recover-await-committed: b ~1 [-0.3, 2.0], consistent but undecidable (6 detections). F8: too sparse (<=4 runs per
  -ops 1-2 arm).
- **Pooled over the 7 faults with detections, the workload arms**: observed/predicted per CPU-hour (W14 and W
  against W12, same queue 54): panel rows **0.52 [0.33, 0.82]** and **0.46 [0.28, 0.74]** (LR 7.6, 9.7: the rows
  over-state the gain of longer runs about 2x); activations 0.70 / 0.71 (n.s.); observed ratio itself 0.89 / 0.85
  (no detectable change). For privileged-coord-wp, -skip-earlier-wait and recover-accept-skip-wait the rows predict
  W 1.4-4.7x W12 per CPU-hour; observed 0.37-0.62 (each n.s., all three below 1).
- **Pooled, the schedule arms against A34 (per run)**: observed P 1.01, SP 1.14, S3N2 2.27, S4b 2.29, S4bO 2.89, TJ
  2.20, TJT 1.70, TJC 1.95, W12 2.27 (95% intervals about x/1.7); observed/predicted by the rows 0.84-1.75 (S4bO's
  1.75 [1.07, 2.92]): the rows predict the direction and about half to two thirds of the gain; by activations
  0.84-2.53, i.e. activations predict none of it.
- **Step 3, route rows** (`RarePanel -route-rows true`, `14848fe3`: C-rec-8a/8b/8-invalidated, C-stbl-c-b, C-rr-7,
  C-rec-4/6a/6b/7, C-np-2/3, C-qi-1/4; `run-panel2.sh`, 4 matched controls x 12 arms x 200k seeds, 2.4M runs, all
  passed, ~1.1 CPU-h; `route.out`). Pre-specified per fault (route.py `PRE2`). None predicts better than `rec Q
  NEITHER` for the decidable faults. recover-accept-skip-wait: C-rec-8a weak (all: b 0.93 [0.35, 1.40], 31%), **C-rec-8b**
  (waited, invalidated by a superseding awaited transaction: the case the fault skips) right direction among the
  -ops 1-2 arms (b at the bound, LR p 2e-4, 43%) but rare (3-8e-5 per run); C-rec-8-invalidated the wrong
  direction. privileged-skip-earlier-wait: C-rec-8a (all: b 0.90, 47%); C-rr-7 not. privileged-coord-wp: C-rec-4
  (privileged coordinator in Q) flat in detections (b ~0) though it varies 4x; C-rec-6a/6b undecidable.
  medium-path-quorum: C-np-2, C-qi-1 not. discard: C-qi-4 (all: b 1.70, 45%), C-np-3 not. Others undecidable.
- **Exploratory: `rec Q NEITHER` against every fault** (one row, 9 tests; per-run, matched controls): -ops 1-2 arms:
  recover-accept-skip-wait b 1.76 [0.95, 2.70] LR p 9e-6, 77%, rho 0.92; privileged-skip-earlier-wait b 1.07 [0.35,
  1.85] p 0.004, 71%, rho 0.94; medium-path-quorum, discard as above; privileged-coord-wp b 0.26 [-0.4, 0.95] n.s.;
  the rest undecidable. Caveat: the row has two clusters (A34/P/SP ~45 per 10^3 runs, the SEQUENCE arms 93-101), so
  this is mostly one contrast (g5-like vs SEQUENCE), seen consistently by 4 faults.
- **Within the SEQUENCE family** (S3N2, S4b, S4bO, TJ, TJT, TJC, W12; `cluster.py`): detections differ only for
  discard (het p 0.023; exploratory best of 22 rows C-rec-8b p 2e-4, RA F7 4e-4, both b ~3, plus activations p 0.013);
  every other fault het p >= 0.26. The hard sets (8 trials) cannot check any proxy there.
- **Reading.** The panel is validated as a proxy for the direction of large structural changes for 4 of the 9 hard
  faults (those with ~300 of the 12 arms' 423 hard detections), through one row, `rec Q NEITHER`; not for workload
  changes (it over-states them ~2x per CPU-hour; privileged-coord-wp not at all); not yet within the SEQUENCE family.
  Why rows over-state the workload: not investigated (hypothesis: more transactions add situations per run faster
  than they add failing runs, e.g. the checkers' detection per situation falls with concurrency).

### Request 15 read: failing-run rates within the SEQUENCE family (queue 57, `bench/F57-failrates`; 2026-12-03)

Data: ActivationRates `failed` on fresh matched genomes (the hard sets' `directed` mode also draws fresh random
genomes, so this is the same per-run quantity), 5 x 1M runs per fault and arm, arms S4bO, TJ, S5, TJC, W12. Per 10^6
runs: discard 14.4 / 14.0 / 14.0 / 8.6 / 9.0; privileged-coord-wp 5.0 / 4.8 / 3.0 / 3.4 / 3.4;
privileged-skip-earlier-wait 4.4 / 4.8 / 3.4 / 2.6 / 2.8; recover-accept-skip-wait 4.8 / 4.8 / 3.8 / 3.0 / 2.6.
Agreement with the hard sets' per-run rates: discard S4bO 17.9 hard vs 14.4, TJC 8.1 vs 8.6, W12 10.6 vs 9.0;
privileged-coord-wp TJC 6.0 vs 3.4, W12 7.0 vs 3.4 (hard 8 detections where 4-4.5 expected, p ~0.05-0.1: noise, or
the hard sets' older commits; TJC here is my DOUBLING approximation). Panel for S5: `run-s5.sh` (RarePanel, seeds
matched to `run-panel.sh`, 250k runs, all passed; `panel-s5-agg.json`); `f57.py`.
- **The panel rows are flat within the family**: rec Q NEITHER 92-103 per 10^3 runs in every arm (spread 1.04-1.09x),
  RA F5-F7, C-stbl-c(-bc), WP, inv Q NEITHER within +-10-25%, while failures move 1.6x (TJ -> TJC/W12, the RUN crash
  laws) and S5 recovers discard fully (14.0) and the others partly. Only C-rec-8c moves notably (priv: S4bO 5.71, TJ
  4.45, S5 4.24, TJC 3.14, W12 3.70), and it does not follow S5's recovery.
- **Verdicts within SEQUENCE** (4 arms with panel data, S4bO/TJ/TJC/W12, plus S5 descriptively): discard's failures
  differ (het p 0.005): **rec Q NEITHER does not predict them** (b = 1 rejected, dev p 0.014; the row is flat);
  exploratory best rows (RA F7 [safe], WP, C-stbl-c-bc, C-rec-9; p ~7e-4 to 9e-4 each, of ~80 rows: not significant
  after correction) all order the arms as S4bO > TJ > W12 > TJC at 1.2-1.7x spreads, i.e. b > 1. The other three faults:
  arms differ at p 0.14-0.43 per fault even at 5M runs per arm (undecidable per fault), but **pooled the pattern is
  clear**: failures per arm summed over the 4 faults S4bO 143, TJ 142, S5 121, TJC 88, W12 89 (per 20M runs;
  TJ/TJC 1.61x, z ~3.5), and no panel row follows it. **Recoveries per run do not explain it either** (hard-set
  branch counters on the fault configs: RECOVERY_STARTED 1.42-1.62 per run, W12 1.59 ~ S4bO 1.62; RECOVER_PROPOSE_TXNID
  0.29-0.37): the crash law changes how crashes combine within a run, not how many recovery situations a run has.
- **So the panel cannot rank the generation-6 crash-law arms**; only failing-run rates can. Candidate route rows for
  this effect (not built; needs director/oracle code): per transaction, recoveries at two or more ballots in a run
  (successive or competing), and a first recovery crashed and followed by another (the RUN laws make recovery crashes
  rare: recCrashMode 0.015; S5's recCrashSuccessorOnly/recCrashLow restore part of that).

**(2) Failing-run rates as the main decision metric: yes, with four conditions.** They measure the hard sets' own
quantity (failures per fresh random genome; `directed` mode draws the same), use the whole budget (trials stop at the
first detection, so for the fast faults ~3x more events per CPU-hour), and have no proxy gap; the panel, validated
only for large structural contrasts (g5 vs SEQUENCE) and flat within the family, stays a diagnostic. Conditions:
(a) **record the failing seeds** (`ActivationRates -failures true`, this checkpoint) and **analyse matched arms as
pairs**: close arms fail on the same genomes (discard, 200k seeds: 3 of S4bO's 4 failures are also TJ's), so the
information is in the discordant seeds, and a paired (conditional binomial on discordant seeds) test resolves close
arms far better than the independent-Poisson figures below; (b) count attributed failures (all were, below);
(c) per CPU-hour from the runs/s measured in the same interleaved process (load-matched); (d) pool over faults with a
common arm factor but test the fault x arm interaction, and remember the coverage: it measures only faults that fail
at >= ~1e-6 per run (4 today); recover-await-committed, fast-quorum-medium-path, propose-no-mark-unstable and
committed-no-wait (~1e-7 to 1e-6) are invisible to it at any affordable size, and tuning the generator on 4 TUNED
faults needs the held-out groups as the guard against fitting them.
**Resolution** (independent Poisson; events per arm for a ratio r at 95% two-sided, 80% power: 15.7 / ln(r)^2 =
r 1.2: 472, 1.3: 228, 1.5: 96, 2: 33; at -ops 1-2, 1M runs ~ 0.32 CPU-h per arm):

| per fault and arm | rate per run | 1.2x | 1.3x | 1.5x | 2x |
|---|---|---|---|---|---|
| discard-preaccept-deps | ~1.2e-5 | 39M runs (12.6 CPU-h) | 19M (6.1) | 8M (2.6) | 2.8M (0.9) |
| privileged-coord-wp, -skip-earlier-wait, recover-accept-skip-wait | ~4e-6 | 118M (38) | 57M (18) | 24M (7.7) | 8.3M (2.6) |
| the 4 pooled (common arm factor), per fault | sum ~2.4e-5 | 20M (x4 faults: 25 CPU-h per arm) | 9.5M (12) | 4M (5.1) | 1.4M (1.8) |

Queue 57's 5M runs per fault and arm resolve ~2.4x per slow fault, ~1.65x for discard and ~1.45x pooled (the
observed TJ/TJC 1.61x pooled is just past it). Paired analysis on recorded seeds should cut these several-fold for
close arms (to be measured on the next such queue: the share of concordant failures sets the gain).
**(3) The failing runs' outcomes** (`run-s5.sh`'s second part: ActivationRates -failures true, 4 faults x 5 arms x 200k
seeds = queue 57 chunk 0's first 200k, deterministic: discard's counts 4/2/2/3/5 are consistent with chunk 0's 20/6/8/21/20):
20 failures (discard 16, privileged-skip-earlier-wait 3, recover-accept-skip-wait 1, privileged-coord-wp 0; 5 seeds
fail in two arms: S4bO and TJ share 3 of discard's, TJC and S5 one, and one of privileged-skip-earlier-wait's);
all failures activated their fault, **all attributed** (the same genome passes without the fault); outcomes
agreement 12, invariant 6, verifier 2 (hard sets: 1 unattributed of 423 detections, F52-TJ's medium-path-quorum:
"not activated, but passes without them (nondeterminism?)"). So no bias from unattributed failures at this size;
the `failed` count does include any non-passed outcome, so a fault-independent failure mode (e.g. the old
`control-epochs` bootstrap exception) would add the same count to every fault of a config: record attribution as
standard (`-failures true` costs one replay per failure).

### RarePanel and Open question 3's funnel (`bench/BC-panel2`, at `673a9570`, 2026-11-30 16:20-19:10)

Run: `bench/BC-panel2/run.sh` (RarePanel, `@control` cycled per seed, Request 14's options, 4 matched arms x
844,150 runs, 0.31-0.33 CPU-hours of run CPU each, ~1.6 CPU-hours with analysis and replays; all runs passed,
no conformance detections). Arms: g5 (defaults), P (`placeCoord=LOW`, A35-P), S3N2 and S4b (A-control.md R36/R38
strings). Per-instance lines in `q3.txt` (one per instance, then three `cf` replays).

**(1) Open question 3: why the situation never becomes harm. Answer: (a), for a structural reason, not because of
the generator.** 102 instances (g5 17, P 18, S3N2 34, S4b 33; only the privileged configurations:
privileged-epochs-fixed 34, track-stable-fixed 31, medium-path-quorum-fixed 28, privileged-multi-key-fixed 9).
Harm 0/102.
- How the situation arises (the delivery fates): T's PreAccept was sent before the instance in 102/102. Its cut
  was mostly short (ONE 46, QUORUM_1 15, QUORUM 27, FAST/RANDOM/ALL 14). Its rest was DELIVER-only in 44, FAIL-only
  in 26, DROP-only in 24, mixed in 6 and empty in 2. Under SEQUENCE the rest fired by early waiter, drain, slot or anchor,
  with superseded drops. T's original coordinator crashed in 72/102 (20 before the instance, 52 after), almost
  always after its PreAccept was sent (slots 0-3). It got no further than PreAccept in 39, Accept (slow) in 39 and
  Commit in 24. Final fates: T invalidated 44, committed at t0 not fast 19, committed later 22, undecided 17,
  **fast-committed 0**; X at t0 89. T was recovered (or invalidated) in 101/102, by X's coordinator in 31.
  So yes: as observed, T rarely continues (crashes, short cuts, lost rests).
- Why that is not what prevents harm. The harm needs q_f fast votes for T whose deps lack X. Each such vote must
  come from a replica that voted on T before it witnessed X. Every member of the recovery quorum Q witnessed X
  before replying. A member that voted fast on T before replying, while T's coordinator's deps lacked X, must report
  T (WP; RR6 checks it, with 0 violations), unless T was already committed there. The situation requires that no
  member reported T. So the X-less fast voters lie outside Q, and there are n - |Q| < q_f of those (fast quorums
  intersect recovery quorums). Measured per instance: X-less fast votes for T inside Q: 0 in 102/102;
  q_f > n - |Q| in 102/102. The upper bound (X-less fast votes already cast + electors that had seen neither T nor
  X at the instance) was below q_f in 102/102 (short by 1: 13, by 2: 77, by 3-4: 12). So no later delivery order
  could complete T's fast path without X.
- Counterfactual replays (the same genome and schedule; T's coordinator never crashes; V2 also delivers T's
  PreAccept rest and hears all its replies; V3 also cuts it ALL): 306 replays. T fast-committed in 21 (V1 0, V2 7,
  V3 14), with the situation recurring in 7 of them (V2 5, V3 2). **Harm 0/306**: whenever T continues to a fast
  commit, X is in its deps (or X is invalidated). So the user's question has a two-part answer. The delivery fates
  explain why T rarely continues. They do not explain why the harm is absent: when T is made to continue, the
  harm still does not occur.
- **Consequence for Open question 3:** the divergence (WP not reported by members whose entry holds no coordinator
  deps) cannot let T fast-commit without X. Its only effect is on X's own decision at the boundary: the recovery
  may propose t0 where the paper would count one more reject. This is safe for the fast path by the argument
  above. The slow and medium paths compute deps at Accept from a quorum that intersects Q (U's reading of
  `NormalAcceptDepsCalculator`; not re-derived here). Proposed status: **a divergence argued safe**, like Open
  question 5. The argument is mine, not the authors'. A question for them could be added to Open question 8's drafts.
- No generator change is proposed for this harm, since it is unreachable. The levers that let T continue are T's
  coordinator surviving its PreAccept and its PreAccept's rest being delivered. The SEQUENCE arms already double the
  situation's rate (S3N2 4.0e-5, S4b 3.9e-5 per run, against g5 2.0e-5 and P 2.1e-5).

**(2) The panel** (per run; runs per CPU-hour of runs in brackets; 95% intervals in `panel.out`):

| situation | g5 | P | S3N2 | S4b |
|---|---|---|---|---|
| Q3 situation | 2.0e-5 (51) | 2.1e-5 (57) | 4.0e-5 (111) | 3.9e-5 (112) |
| Q3 harm | 0 (<11) | 0 | 0 | 0 |
| WP not reported after later vote | 1.32e-3 | 1.27e-3 | 1.09e-3 | 1.09e-3 |
| C-stbl-c | 1.05e-2 | 1.11e-2 | 9.6e-3 | 9.6e-3 |
| C-stbl-c-bc | 2.55e-3 (6,447) | 2.68e-3 (7,206) | 2.85e-3 (7,876) | 2.79e-3 (7,970) |
| rec Q NEITHER (per pair; runs) | 4.10e-2 | 4.91e-2 | 9.45e-2 | 1.02e-1 |
| inv Q NEITHER | 7.9e-3 | 1.22e-2 | 3.05e-2 | 3.13e-2 |
| rec Q NEITHER, straddles X's decision | 7.7e-3 | 8.4e-3 | 1.45e-2 | 1.67e-2 |
| RA F2 (REC(T_L) awaits T_E) | 2.78e-2 | 3.07e-2 | 2.93e-2 | 2.92e-2 |
| RA F5 (+ unstabilised Commit(b0)) | 9.1e-3 | 9.7e-3 | 8.2e-3 | 8.2e-3 |
| RA F6 (+ narrow C0) | 6.1e-3 | 6.6e-3 | 5.6e-3 | 5.5e-3 |
| RA F7 (+ later Accept(b1)) | 1.10e-3 (2,781) | 1.35e-3 (3,644) | 1.63e-3 (4,494) | 1.64e-3 (4,689) |
| RA F8 (+ quorum unwitnessed by T_L) | 1 run (3.0) | 1 (3.2) | 5 (16.4) | 6 (20.3) |
| C-rec-8c | 3.2e-3 | 3.3e-3 | 2.9e-3 | 3.1e-3 |
| C-rec-9 | 2.6e-3 | 2.5e-3 | 2.4e-3 | 2.3e-3 |
| C-rr-4a | 16 runs (48) | 10 (32) | 5 (16) | 4 (14) |

Reading: the SEQUENCE arms (S3N2, S4b) raise the NEITHER-coordinator quorums 2.3-2.5x per run over g5 (P 1.2x),
double Q3, and raise U's F7 by 1.5x. F8 goes from 1 run to 5-6, which is suggestive only (matched sign test 6 vs 1,
p ~0.06). They lower C-rr-4a, 16 -> 4-5 runs, and C-stbl-c and F5/F6 slightly (-10%). placeAway + homeCoord (S4b
vs S3N2) changes none of these beyond noise. Caveats: `-keys 1 -ops 1-2` (Request 14's), and C-rr-4a needs
multi-shard transactions, so `-keys 2` would count it better. F5 is a superset of U's F5, because it lacks the
fault's F3/F4. F8 here is the per-run furthest step, not U's chain through F4.

### Requests 12 and 13 (queue 43, at `9cccc36f`/`5ca9d6c4`; `bench/BC-fp7-*`, `BC-measure6-*`; merged as `def53b55`)

- **Request 12 (false positives): accepted.** 64 trials x 600s, `@control`, zero `conformance` detections:
  schedule `-keys 1` 8.3M runs, `-keys 2` 7.1M; Scenario `-keys 1` 7.7M, `-keys 2` 9.7M (32.8M runs). The 6
  over-budget Scenario trials are all `control-epochs`/`privileged-epochs-fixed`, as in `BC-fp5`/`fp6` (not the oracle).
- **Request 13 (value; `@tuned,@heldout2`, 4 x 120s, loop seed 33, schedule director; four arms).** TUNED per config
  (detected/4, MTTD; only configs where an arm differs; the other ten are identical across arms):

  | config | base | prev (no RA) | new | hard | by |
  |---|---|---|---|---|---|
  | `recover-await-committed` | 0/4 | 0/4 | **4/4, 0.3s** (runs 36, 36, 72, 325) | 0/4 | RA2 (FAULT) |
  | `recover-accept-skip-wait` | 0/4 | 4/4, 0.3s | 4/4, 0.4s | 4/4, 0.3s | RD3 (GENERAL) |
  | `privileged-skip-earlier-wait` | 1/4, 476s | 4/4, 0.0s | 4/4, 0.0s | 1/4, 480s | RR8 (FAULT) |
  | `rejected-no-medium-path` | 4/4, 2.9s | 4/4, 3.1s | 4/4, 4.0s | **0/4** | ReplicaAgreement REJECTED (FAULT) |
  | `privileged-coord-wp` | 1/4, 467s | 1/4, 469s | 0/4 | 1/4, 473s | none: budget artefact |
  | `instability` | 2/4, 166s | 2/4, 167s | 3/4, 105s | 2/4, 169s | none: budget artefact |

  TUNED mean P@120s: base 0.30, prev 0.41, new **0.47**, hard 0.30; trials detected 19, 26, 30, 19 of 64.
  **HELDOUT2 (group only):** base 47/64 trials (P@120s 0.74), prev 54 (0.84), new 53 (0.83), hard 54 (0.84).
- **Reading.**
  - RA2 does what it was built for: `recover-await-committed` from 0/4 (as base: 0 in ~270k runs) to 4/4 within 36-325
    runs. It is in-sample by construction (FAULT-tagged) and adds nothing out of sample: HELDOUT2 new 53 = prev 54
    within the artefact below. RA1 detected nothing.
  - **Hard mode = base on TUNED (19 = 19), but not the same detections**: the general rules add
    `recover-accept-skip-wait` (+4, RD3) and hard loses `rejected-no-medium-path` (-4: no oracle but the one written
    for it sees it), while RR8 and RA2 fall back to the base rate. **On HELDOUT2 hard = prev = 54/64**: the
    out-of-sample gain over base (+7 trials) is entirely from GENERAL rules; the FAULT features (RR8, RA2, the
    REJECTED check, MaxConflictOracle) add nothing there.
  - **The two non-conformance differences are a budget artefact, not detection behaviour.** The arms are matched
    trial by trial and detect at identical run indices (`privileged-coord-wp` trial 3 at run 62,856 in base, prev,
    hard; `instability` at 53,438 and 3,646 in all four). Budgets are CPU-seconds, and CPU per run varied with
    machine load: in the new arm `privileged-coord-wp` trial 3 reached only 56,110 runs in 120s, while `instability`
    trial 0 reached 74,138 (and detected there). So per-arm comparisons of near-budget detections should be by runs,
    not CPU time (a remark for Track F).
  - Overhead: TUNED runs per CPU-second base 544, prev 534, new 534, hard 531 (~2%, within the load noise above).
- **A third sighting (2026-11-29 evening):** printing `BC-measure6-new/summary.txt` showed its HELDOUT2 per-config
  lines (config ids, detections, MTTD, activation rates). Nothing about the faults' definitions; I used only the
  group score above and read nothing further there.

### Increment 6 (`9cccc36f`, 2026-11-29): RA1/RA2 on RecoverAwait replies; provenance tags and `-hard-oracles`

- **Rules**: Decisions 15 (derivation, proof case, scope) and 16 (tags). Code: `RecoveryConformance` (`Rule.provenance`,
  `Provenance`, `onAwaitReply`/`checkAwaitAccept`), `ScenarioOptions.hardOracles`, `ReplicaAgreement.checkRejected`,
  `Scenario` (wiring; MaxConflictOracle not attached in hard mode), `KnownDetections.HARD`, `FeatureCoverage`
  (`S.hardOracles` listed: it only removes detections), glossary ("oracles"; `glossary.js` not regenerated).
- **Value on `recover-await-committed`** (in-sample by construction). Track U's tool (`RecoverAwaitDiagnosis`, run
  with `-conformance true` appended to its options via an uncommitted local edit): (a) its two reconstructed
  genomes (generations 3 and 4) fail RA2 at decision 30-31 and 57 (harm at 102 in the generation-3 one); genome
  controls pass; over its 200-tail-seed replays RA2 fired 1,206 times, every one also violating the paper's own form
  (`ra2-commit-below-a-higher-accept`). (b) **Funnel, 20,000 random generation-5 runs** (`-funnel 20000`, seed as
  Track U's): RA2 239 violations (a run may count more than one before it stops; F3, the fault's activation, 216
  runs), so **~1.1e-2 per run, vs 0/20,000 harm** (Track U: ~1e-7 to 1e-6 per run): ~10^4-10^5 times sooner. Of
  the 239, 12 (6e-4 per run) violate the paper's form too (the commit is below a ballot the transaction is
  accepted at somewhere); the other 227 are commits at the highest ballot, which the paper would count but the
  implementation, preferring phase over ballot, may not (Decision 15). RA1: 56 checks, 0 violations.
- **Hard mode** (`KnownDetections.HARD`, in `KnownDetectionsTest`): `recover-accept-skip-wait`'s genome is still
  `conformance` (RD3, general); `privileged-skip-earlier-wait`'s (RR8 off) becomes `agreement` (the harm, later in
  the same run); `rejected-no-medium-path`'s (REJECTED check off) `passed`.
- **Controls (short)**: `bench/BC-ctl24` (`@control` 1 x 30s, loop seed 31): schedule `-keys 1` 0/8, Scenario
  `-keys 1` 0/8 (RA1 checked 14,265 and 8,077 times, 0 violated), **schedule `-keys 2` 5/8 RA2 detections** (8
  violations in 2 genomes): the partial recovery's `awaitPartialSimple` awaits earlier transactions with
  `HasDecidedExecuteAt` and ignores the answer, so its replicas answer on Committed deps legitimately. Fixed in the
  same commit (only the waits whose answers decide: `HasStableDeps`, `HasCommittedDeps`, `CommittedOrNotFastPathCommit`;
  RA2 not for the last); both genomes pass. `bench/BC-ctl25` (same seed, `-keys 2`): schedule 0/8, Scenario 0/8;
  RA1 checked 9,587 and 5,142 times, 0 violated; RA2 checked 0 (the implementation answers only once Stable on
  controls, so RA2 is reached only by a deviation); `ra-accept-undecided` 4 (an AcceptedInvalidate later
  transaction at its own coordinator: the WP wait's self-coordinator branch, legitimate).
- **Gates**: Fingerprints identical (Scenario `3b97ed3b913d544d`, schedule `083921c2eb400c45`, known-schedule
  `89c18d243ec7d15d`, features `f1b08d76c3d7694d`); KnownDetections (incl. HARD), DirectedHarness, DirectedBurn,
  FeatureCoverage, ExplainerSync, OperatorEffect tests pass; `BurnTest -s 1` 956 / 0 / 41 / 2 / 1.

### `BC-cases`' (request 6, at `1813a65c`) NP3 and RD2 detections: the pre-fix oracle bugs

Six non-RD3 `conformance` detections: NP3_ACCEPT_QUORUM on `privileged-multi-key` (`-keys 2`; directed trials 0
and 1, guided trial 1) and RD2_FAST_PATH on `medium-path-quorum-fixed`, `privileged-epochs-fixed` (controls) and
`privileged-coord-wp` (unattributed), all guided trial 1. Replayed each reproducer at head (the same oracle as
`07c983be`) with the legacy schedule options (`ScenarioOptions.legacyScheduleArgs`' values for the options absent
from the reproducers: `-schedule-crash-ends-coordination false -schedule-maybe-recover 0 -schedule-adhoc 0
-schedule-fetch-gate none -schedule-direct-recover 0 -schedule-direct-invalidate 0`), once as is and once with
`-Daccord.directed.conformanceFatal=np3-recovery-learned-decision,commit-invalidate-learned`
(`bench/BC-cases-replay/run.sh`, `results.txt`). All 6 pass; each fails when the exemptions are fatal, on the
original transaction: the 3 NP3 at the same recovery ballots ("a reply reports Stable": the `1de88bae` case) and
the 3 RD2 by a CommitInvalidate from the original recovery's node after another ballot's chosen invalidation (the
`90167f7c` case). So they are the known oracle bugs, not deviations. (Cosmetic: an observation made fatal is
reported under the rule id `RD3_WAITS`; harmless, but worth a proper id.)

## Requests

**Request 31: (c) accepted, (a) done 2026-12-10, not reproduced** (Status; `bench/BC-r30/NOTES.md`). Was: **(mine if approved; ~0.5 CPU-h; or a decision).** Finish Request 30 (b) by one of: (a) a probe run
making the recovery coordinator B a new owner of W's key still bootstrapping (so its LocalExecute reports it
unavailable and B contacts the old owners with StableFastPath), via the Scenario genome's ownership change or a
forced drop of B's bootstrap fetch; (b) a test-side, replayable explicit-flip form (e.g. `call:DROP`, default
unchanged) so that forced drops become DirectedBurn reproducers; (c) accept the mechanism as shown (reproducer with
`-data-latency` plus the source reading) and report it, which may be enough: the slow-self-read trigger is
realistic (a slow local read stage), so the timed store is not an artefact here.

**Request 30: (b) partial** (Results, "Request 30 (b)"; Request 31).

**Request 30 (reading only, no CPU; or a decision).** The StableThenRead empty-slice bug cannot be confirmed fault-free by
passive counting (Request 29: the precondition is as rare as the harm). Options: (a) for the user, report it as found
under the timed store, with `bench/BC-tdsord` and the mechanism (`ReadData.read`/`unsafeToExecute` prefer a
`HasNewlyOwnedTxnRanges` slice over the command's definition; the slice omits ranges the replica owned at txnId's
epoch), noting that the timed store only shapes the schedule; (b) mine if wanted: read when ExecuteTxn sends
StableFastPath with txnId's epoch older than the current one (the path's reachability in fault-free schedules), and
propose a non-fault-specific schedule lever if one exists (e.g. an epoch change between a fast-path decision and its
execution reads), or an in-JVM dtest that constructs it.

**Request 29: done 2026-12-09** (`97f979c6`; Results, "Request 29"): precondition and harm 0 in 142k runs with and
without `-data-latency`; no reproducer.

**Request 29 (proposal; no CPU to decide, ~0.5 CPU-h if approved).** A passive precondition counter in the
conformance oracle for the StableThenRead empty-slice read: on a StableThenRead (or other ReadData carrying a txn)
to replica n, count when its non-null partialTxn's read keys omit keys of the txn's read that n's stores execute at
executeAt (from the topology), and separately when n then replies ReadOk without those keys. Report-only counters
(not a rule, since the precondition is legitimate message content); run on the Scenario epoch configs with and
without `-data-latency` to see whether the precondition arises without the timed store, at a rate the harm search
cannot reach. Plus, for the user: report the slice substitution with `bench/BC-tdsord` (Request 28 (b) stays Track A's).

**Request 28: (a) and (c) done 2026-12-09** (`2da8878f`; Results, "Request 28"): (a) null, no reproducer without
`-data-latency`; (c) fixed, the reproducer still fails. (b) remains Track A's. Was:
**Request 28 (decisions; small CPU if wanted).** (a) Report the ReadData/StableThenRead slice bug
(`bench/BC-tdsord/DIAGNOSIS.md`) with the reproducer; a confirming check would be a fault-free search for it
without `-data-latency` (Scenario epochs configs, keys 1-2, ~1 CPU-h), mine if approved. (b) Track A: strengthen
R69's deferred check as proposed (Results, "R69 review"). (c) Me: make TimedDataStore's delayed ListRead compute
what it needs from the SafeCommandStore inside the task (Scenario option behaviour unchanged otherwise).

**Request 27 (harness, Track A's -blind-writes; no CPU to decide).** Blind writes in the list store are applied as
"append to the local latest value" (`ListWrite.applySync`), which is wrong at a replica still bootstrapping a range
(`bench/BC-r23diag/DIAGNOSIS.md`). Either store blind-written keys as timestamped elements merged by union, or keep
`-blind-writes` off with epoch changes until then. Until fixed, Scenario epoch configs with blind writes fail by
artefact within ~17 CPU-s.

**Request 26: done 2026-12-08** (`371fd0ce`; Results, "Request 26"). Was: **(optional, ~0.3 CPU-h, mine if approved).** Scope NP6 by fast path (an option value `with-deps`)
and measure its rate on the three privileged controls, to separate the PrivilegedCoordinatorWithDeps deviations
(the finding's combination) from WithoutDeps ones; plus a short search for a WithoutDeps x NoMediumPath harm
(ActivationRates on privileged-multi-key-fixed, keys 2, NP6 off, failures replayed) if the user wants the
combination's full extent before reporting.

**Request 25: done** (`e7ee1b3b`; Results, "Request 25 and NP6").

**Request 24 (the 0x5F4016C6 finding; a decision, no CPU).** A fault-free safety violation in
PrivilegedCoordinatorWithDeps x NoMediumPath (Results, "Gen-6 control failure"; `bench/BC-g6ctl/FINDING.md`).
Until it is fixed, the privileged @control configs (medium-path-quorum-fixed, privileged-multi-key-fixed,
track-stable-fixed?, privileged-epochs-fixed) can fail through it, so queue-75-style control failures on privileged
configs should first be replayed with `bench/BC-g6ctl/MP.java TrackStable ...`. Options: (a) report it to the
Accord authors with the reproducer; (b) a test-side workaround, privileged configs drawing mediumPaths TrackStable
only when PrivilegedCoordinatorWithDeps is possible (changes those configs' runs: legacy option needed); (c) an
oracle rule (NP5 extended to NoMediumPath privileged-with-deps txns: a t0 recovery commit carrying a stable dep
the Accept did not propose) to detect the precondition early; I can measure its rate on the controls (~0.5 CPU-h).
I recommend (a) and (c); (b) only if the controls must stay clean meanwhile.

**Request 25 (attribution counting, Track A or the coordinator; main-code instrumentation only).** (1)
`medium-path-quorum`'s fault set should include `FAST_QUORUM_MEDIUM_PATH` (its switch enables that behaviour), or
attribution should count by enabled switch. (2) `Propose.mergeDeps`' activation test should compare deps, not
`txnIdCount` (multi-key txns). Both change only activation counts (Fingerprints unaffected unless they hash them).

**Request 23 (the timed data store's false-positive run and replica-execution-detects' detection rate; at
`b4545d5d` or a later notes-only commit, from a clean worktree; ~6.2 CPU-hours; queue after queue 63).** Script:
`bench/BC-tds/r23.sh` (set `WT` to the worktree and `CPF` to its classpath file; outputs `bench/BC-r23-*`).
(a) False positives (~5.3 CPU-h, ParallelBench `-jobs 3 -modes directed`): `@control` (8 configs) x 2 trials x 300s,
`-conformance true -data-latency 0.3/1 -data-latency-ms 5/200`, loop seed 91, four lines: schedule keys 1; schedule
keys 2 with `-blind-writes 0/0.2/0.5`; Scenario keys 1; Scenario keys 2 with blind writes. **Acceptance:** zero
failures of any kind and zero `conformance` detections (keep every reproducer). (b) Value (~0.5 CPU-h):
`replica-execution-detects,replica-execution-detects-fixed`, 4 trials x 120s, loop seed 92, same latency law, schedule
and Scenario (expected: the fault detected in every trial within seconds, attributed; the fixed arm clean).
(c) Failing-run rates (~0.2-0.4 CPU-h, ActivationRates `-failures true`, matched seeds): the detects pair at NARROW
(keys 1, ops 1-2) with and without the latency (20k runs per arm; expected ~0.2 per run with it, 0 without), at keys 2
ops 1-4 with blind writes (10k; expected ~7e-2), and the TUNED `replica-execution` with `-fixed` (10k each, NARROW;
expected equal unattributed rates, for the user's question). Read: rates per run and per CPU-second, attribution
counts, fixed arms 0.

**Request 21 (done 2026-12-05 night, option (a): ungrouped, documented; Status).** `replica-execution-fixed` under the timed data store. It fails ~37% of runs with
`-data-latency` on because it runs a configuration the implementation forbids (Results, "The timed data store").
Options: (a) remove it from @control and keep `replica-execution-detects-fixed` as the valid control (my
preference: it is also the old fault's fixed twin only in the code sites, not in the configuration); (b) keep it
and never combine it with `-data-latency`; (c) keep it, documented as expected to fail with the timed store.

**Request 22 (the remaining check, ~1 CPU-hour, one core, from a clean worktree of `5d07fb92` or a later notes-only
commit):** `WT=<clean worktree> CP=<its classpath file contents> bench/BC-tds/run.sh` (edited for the rerun: `CTL` now lacks `replica-execution-fixed`, per Request 21 (a); output to `OUT`, default `bench/BC-tds2`; the first run's files in `bench/BC-tds`): the 8 controls at
keys 1 and 2 (2500 runs each), the Scenario controls (ParallelBench 1 x 40s each), and the four replica-execution
funnels (10k each). Acceptance: 0 failures on the 8 controls; `replica-execution-detects` failing,
`-detects-fixed` not. Then, if clean, the coordinator's full false-positive run with `-data-latency` on (e.g.
@control 2 x 600s, both directors, keys 1 and 2).

**Proposal 20 (not a run; the coordinator's call): a timed data store.** A per-store data executor for
ListRead/ListWrite with simulated latency (option, e.g. `-data-latency`, legacy value 0 = today's FIFO store tasks),
so that a replica's own read can race the coordinator's Apply. It is the only route found for replica-execution's
site 2 (Results, "replica-execution with blind writes"). If wanted, I would build it behind the option first (no
default change), check the controls and the detects pair on it (~1 CPU-hour), and propose the default after the
coordinator's false-positive run. Request 19 (queue 63) needs no change: expect its value arms to show nothing.

**Request 19 (replica execution with future-read detection; implemented at **`197f977e`**, run from a clean worktree
of it or a later notes-only commit; ~4.5 CPU-hours at -jobs 3; the coordinator's call).** The pair is in place
(`replica-execution-detects` with the fault, ungrouped (OTHER), so @tuned is unchanged; `replica-execution-detects-fixed`
in @control): `ReplicaExecution.ALL`, `dataStoreDetectsFutureReads(true)`, `fastWriteExecution(MAY_BYPASS_SAFESTORE)`
(new `ProtocolConfig` overrides, applied after `burn()`'s draws; reads stay random). Blind writes (`-blind-writes`,
Track A R52) are what make replica execution activate, so every line but one carries them. (a) False positives
(acceptance: zero failures of any kind and zero `conformance` detections; keep any reproducer):
```
PB="java -cp $CP accord.test.impl.directed.ParallelBench -jobs 3 -modes directed"
C="-configs replica-execution-detects-fixed -trials 2 -budget-seconds 600 -loop-seed 71 -conformance true"
W="-blind-writes 0/0.2/0.5"
$PB -out $B/BC-red-fp-schedule        $C $W -director schedule          > $B/BC-red-fp-schedule.out 2>&1
$PB -out $B/BC-red-fp-keys2-schedule  $C $W -director schedule -keys 2  > $B/BC-red-fp-keys2-schedule.out 2>&1
$PB -out $B/BC-red-fp-scenario        $C $W                              > $B/BC-red-fp-scenario.out 2>&1
$PB -out $B/BC-red-fp-keys2-scenario  $C $W -keys 2                      > $B/BC-red-fp-keys2-scenario.out 2>&1
$PB -out $B/BC-red-fp-noblind-schedule $C -director schedule            > $B/BC-red-fp-noblind-schedule.out 2>&1
```
(~1.7 CPU-h.) (b) Value, after (a) is clean: the fault config and its matched control (same loop seed, so the arms
match genome by genome; attribution against `-fixed`):
```
V="-trials 4 -budget-seconds 600 -loop-seed 72 $W"
$PB -out $B/BC-red-val-schedule       -configs replica-execution-detects,replica-execution-detects-fixed $V -director schedule -keys 2 > $B/BC-red-val-schedule.out 2>&1
$PB -out $B/BC-red-val-scenario       -configs replica-execution-detects,replica-execution-detects-fixed $V -keys 2                    > $B/BC-red-val-scenario.out 2>&1
$PB -out $B/BC-red-val-keys1-schedule -configs replica-execution-detects $V -director schedule                                         > $B/BC-red-val-keys1-schedule.out 2>&1
```
(~2.8 CPU-h; the -fixed arms double as more false-positive runs.) Smoke at the commit (`bench/BC-red-smoke`, 1 x
60s per config, keys 1, `-blind-writes 0/0.2/0.5 -conformance true`): the new pair and `replica-execution-fixed`
clean under both directors (~45k schedule / ~90k Scenario runs per config); the fault activates (89/s schedule,
278/s Scenario) but is not detected in 60s. A run's modifiers were checked (`ProtocolModifiers:
replicaExecution=ALL ... fastWriteExecution=MAY_BYPASS_SAFESTORE dataStoreDetectsFutureReads=true`).

**Requests 17 and 18 (done, queue 60; read 2026-12-06, Results)** (NP5_DEPS_PLUS; at **`09671317`** or a later notes-only commit, from a clean worktree; ~11 + ~6 CPU-hours).**
As Requests 12 and 13, with new output names and loop seeds. Request 17 (false positives; acceptance: zero `conformance`
detections, any NP5 reproducer kept): the four `BC-fp7` lines as `BC-fp8-*` with `-loop-seed 61` (`@control`, 2 x
600s, schedule and Scenario, each also `-keys 2`, `-conformance true`). Request 18 (value): the three `BC-measure6`
arms as `BC-measure7-base` (no conformance), `-prev` (at `68529fb2`, the oracle without NP5) and `-new` (this
commit), `-loop-seed 62`, `-configs @tuned,@heldout2 -trials 4 -budget-seconds 120 -director schedule`, plus
`-keys 2` copies of `-prev`/`-new` on `-configs propose-no-mark-unstable,not-accept-precommitted,privileged-multi-key`
(expected: propose-no-mark-unstable 4/4 within seconds under `-new`, nothing else changed; HELDOUT2 as group
scores only). The Fingerprints are identical at both commits, so the arms match trial by trial.

**Request 16 (done by me, 2026-12-03, as `KnownDetections.SCHEDULE_PINNED`; KnownDetectionsTest passes; not in the known-schedule Fingerprint, which is unchanged).** Add to
`SCHEDULE_DEFAULTS` (or a TJ-pinned list): `new Detection("propose-no-mark-unstable", NARROW + SCHEDULE + " -schedule-params <TJ>",
"70231900926515766", "agreement")` with TJ's string as in `bench/BC-funnels/arms.txt` (if TJ becomes the default,
without the pin). Replayed at `track-BC` head today: agreement, attributed (`bench/BC-funnels/pnmu-F52.trace`). I did
not edit KnownDetections (the task allowed tools only).

**Request 15 (proxy validation within the SEQUENCE family; optional; at `14848fe3` or later).** The hard sets give at
most 8 events per arm and fault; a 1.3x difference needs ~100. Failing runs per run do not stop at the first, so
`ActivationRates`' `failed` column on fresh genomes gives ~3x more events per CPU than trials for the fast faults. Per
arm (S4bO, TJC, W12: the arms of the 43-vs-35 question), per fault (discard-preaccept-deps, recover-accept-skip-wait,
privileged-skip-earlier-wait, privileged-coord-wp; failure rates 3-20e-6 per run): ~5M runs, i.e. ~1.5 CPU-h per
arm and fault, **~18 CPU-h** in all, e.g. per fault and arm on one core:
`cd accord-core && nice -n 10 java -Dlogback.configurationFile=directed-bench-logback.xml -cp "$(cat /tmp/cp-<wt>.txt)"
accord.test.impl.directed.ActivationRates -configs <fault> -runs 5000000 -seed 0x5EED0000 -keys 1 -ops 1-2 -rf 5,5,5,7
-electorates 0.7 -votes 0.5 -gates 0.3 -arms "<arm>=<params from bench/BC-proxy/arms.txt>"` (split the seed range
across cores with -seed 0x5EED0000 + k*1000000 and -runs 1000000). Then I test the panel rows (`bench/BC-proxy/panel-agg.json`,
already measured for these arms) against those rates with `proxystats.analyse`.


**Request 14 (Open question 3's targeted run; ~1.5 CPU-hours; ready at `6896cb54`).** Gates first (the commit is
conformance-only and I could not run them: no CPU free): Fingerprint (expected identical: the new code runs only with
`-conformance true` and adds no case features) and the six tests. Then one single-threaded process per director, so
that the cumulative `observed` lines print at the end (ParallelBench workers do not print them):

```
cd <worktree>/accord-core; CP="$(cat /tmp/cp-<worktree>.txt)"; B=/home/agent/projects/bench; mkdir -p $B/BC-wp3
A="-configs @control -modes directed -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -conformance true -trials 1 -budget-seconds 300 -loop-seed 35"
nice -n 10 java -Dlogback.configurationFile=directed-bench-logback.xml -cp "$CP" accord.test.impl.directed.FaultBench $A -director schedule > $B/BC-wp3/schedule.out 2>&1
nice -n 10 java -Dlogback.configurationFile=directed-bench-logback.xml -cp "$CP" accord.test.impl.directed.FaultBench $A > $B/BC-wp3/scenario.out 2>&1
```

CPU: 8 configs x 300s x 2 = 80 CPU-minutes. Reading (mine): `grep 'observed wp-' $B/BC-wp3/*.out`. Expected: many
`wp-not-reported-after-later-vote` (~1,000 per 8 x 30s before), fewer `wp-unreported-coordinator-outside-q-t0-proposed`
(the paper would count such a transaction at the l.97-100 boundary; a superset, since the boundary count is not
tested), and **`wp-unreported-then-fast-commit-without-dep` = 0** if the implementation compensates. A nonzero count is
a finding: rerun its trial's reproducer with `-Daccord.directed.conformanceFatal=wp-unreported-then-fast-commit-without-dep`
for a reproducer and keep it. Zero over this length is evidence, not proof (the composition is rare).

**Requests 12 and 13 (2026-11-29, increment 6; done, read under Results).** From a clean worktree of `track-BC` at **`9cccc36f`** (or a
later notes-only commit), built as usual; arm 13b at **`5ca9d6c4`** (this branch before increment 6: the oracle of
Request 11, `732fec3a`). Fingerprints are identical at both commits, so the arms' runs match trial by trial.

```
cd <worktree>/accord-core; CP="$(cat /tmp/cp-<worktree>.txt)"; B=/home/agent/projects/bench
PB="java -cp $CP accord.test.impl.directed.ParallelBench -jobs 4 -modes directed"
# Request 12: false positives (acceptance: zero conformance detections; keep any reproducer, especially RA1/RA2's)
$PB -out $B/BC-fp7-schedule       -configs @control -trials 2 -budget-seconds 600 -loop-seed 32 -director schedule -conformance true         > $B/BC-fp7-schedule.out 2>&1
$PB -out $B/BC-fp7-keys2-schedule -configs @control -trials 2 -budget-seconds 600 -loop-seed 32 -director schedule -keys 2 -conformance true  > $B/BC-fp7-keys2-schedule.out 2>&1
$PB -out $B/BC-fp7-scenario       -configs @control -trials 2 -budget-seconds 600 -loop-seed 32 -conformance true                            > $B/BC-fp7-scenario.out 2>&1
$PB -out $B/BC-fp7-keys2-scenario -configs @control -trials 2 -budget-seconds 600 -loop-seed 32 -keys 2 -conformance true                    > $B/BC-fp7-keys2-scenario.out 2>&1
# Request 13: value, four matched arms (same arguments and loop seed)
Q="-configs @tuned,@heldout2 -trials 4 -budget-seconds 120 -director schedule -loop-seed 33"
$PB -out $B/BC-measure6-base $Q                                         > $B/BC-measure6-base.out 2>&1   # (a) at 9cccc36f: no conformance
$PB -out $B/BC-measure6-prev $Q -conformance true                       > $B/BC-measure6-prev.out 2>&1   # (b) at 5ca9d6c4: the oracle without RA1/RA2
$PB -out $B/BC-measure6-new  $Q -conformance true                       > $B/BC-measure6-new.out 2>&1    # (c) at 9cccc36f: with RA1/RA2
$PB -out $B/BC-measure6-hard $Q -conformance true -hard-oracles true    > $B/BC-measure6-hard.out 2>&1   # (d) at 9cccc36f: hard mode
```

CPU: Request 12 ~10.7 h (2.7 h per line). Request 13: 31 configs (15 TUNED, 16 HELDOUT2) x 4 x 120s = at most
4.1 h per arm, 16.5 h for four (detected trials end early). Order of value: 12's two schedule lines; 13 (c) and (a);
13 (d); 13 (b); 12's Scenario lines. Optional: (e) `$Q -hard-oracles true` without `-conformance` at `9cccc36f`
(isolates the non-conformance features: ReplicaAgreement's REJECTED check, MaxConflictOracle), and `@unseen` added to
(a)/(c) as a group score (but see the sighting under Status: RA1/RA2 were kept to RD3's deps test so as not to be
fitted to `recover-await-unstable-dep`, yet I have seen its description).
Reading: per TUNED config, detections by kind and conformance rule (13c vs 13b: RA1/RA2's contribution, expected
mainly `recover-await-committed`, whose activation is ~1e-2 per run, so detected within ~100 runs if the
schedule director reaches it as the funnel does), MTTD, runs/CPU-s (overhead); 13d vs 13c and 13a: which TUNED
detections remain without the fault-motivated features (expected losses: `privileged-skip-earlier-wait` to its
baseline rate, `rejected-no-medium-path` to none, `recover-await-committed` to its baseline); `@heldout2` as group
scores only; the `TUNED` mean P@120s per arm.

**Status of requests (2026-11-29).** 1-11 done or superseded (below). 12 and 13 ready.
**Status of requests (2026-11-21).** 1, 2, 3, 5, 7, 8, 9 done (8 read under Results, 9 in `C-coverage.md`);
4 cancelled; 6 superseded by 9. **Request 10** done (read under Results). **Request 11** done: clean (Status).

**Status of requests (2026-11-20).** 1, 2, 3, 5, 7 done; 4 cancelled; 6 superseded by 9 for case counts.
Request 8 is next and should run at this branch's merge of `bench-merge1` (or at `07c983be` itself: same code),
so that it measures the oracle with the defaults it was checked against; its baseline arm must then be the same
commit without `-conformance true` (or the coordinator's own `bench-merge1` baseline, if one exists with the same
arguments), not `base2-quick`/`stack1-slowscatter`, whose defaults are older. Request 9 likewise at the merge.

All from a clean worktree of `track-BC` at `2fb8435b` (or later, if I add commits; the oracle is the same), built as
usual. Both requests only add `-conformance true` to the usual arguments.

**Request 1 (false positives, ~5.5 CPU-hours, ~10^6 runs).** All `@control` configs, both directors, 2 trials x
600s each, directed mode. Acceptance: zero `conformance` detections (any is a false positive or a new bug; please
keep the reproducers).

```
cd <worktree>/accord-core; CP="$(cat /tmp/cp-<worktree>.txt)"; B=/home/agent/projects/bench
java -cp "$CP" accord.test.impl.directed.ParallelBench -out $B/BC-fp-schedule -jobs 4 -configs @control -modes directed -trials 2 -budget-seconds 600 -director schedule -conformance true > $B/BC-fp-schedule.out 2>&1
java -cp "$CP" accord.test.impl.directed.ParallelBench -out $B/BC-fp-scenario -jobs 4 -configs @control -modes directed -trials 2 -budget-seconds 600 -conformance true > $B/BC-fp-scenario.out 2>&1
```

**Request 2 (per-rule measurement, ~9 CPU-hours).** Detections per activation and the group score with the oracle,
against the base2 baseline (same defaults; the oracle draws nothing, so arms differ only by detections):
(a) quick: `@tuned,@unseen`, schedule director, 4 x 120s, against `bench/base2-quick`; (b) the hard configs at
600s, 4 trials, against `bench/stack1-slowscatter`. Please report per config: detections by kind (`conformance` with
its rule id, which the summary carries, vs `chosen`/`agreement`/...), MTTD, activations, and runs/CPU-s (overhead),
and the `TUNED` mean P@120s/P@600s. `@unseen` results are for the coordinator to read (I have not looked at their
descriptions or sites).

```
java -cp "$CP" accord.test.impl.directed.ParallelBench -out $B/BC-measure-quick -jobs 4 -configs @tuned,@unseen -modes directed -trials 4 -budget-seconds 120 -director schedule -conformance true > $B/BC-measure-quick.out 2>&1
java -cp "$CP" accord.test.impl.directed.ParallelBench -out $B/BC-measure-long -jobs 4 -configs discard-preaccept-deps,medium-path-quorum,fast-quorum-medium-path,privileged-coord-wp,recover-await-committed,committed-no-wait,propose-no-mark-unstable,privileged-skip-earlier-wait,recover-accept-skip-wait -modes directed -trials 4 -budget-seconds 600 -director schedule -conformance true > $B/BC-measure-long.out 2>&1
```

**Request 3 (false positives for increment 2, ~5.5 CPU-hours).** As Request 1, at commit `1f29195c` (the
oracle's new rules are under the same option): `-out $B/BC-fp2-schedule` and `$B/BC-fp2-scenario`, `-loop-seed 7`
(new runs). Acceptance: zero `conformance` detections.

**Request 4 (measurement of increment 2, ~9 CPU-hours).** As Request 2 at commit `1f29195c` (`-out
$B/BC-measure2-quick`, `$B/BC-measure2-long`); the difference from Request 2's results is the new rules'
contribution. Requests 3 and 4 can wait for Requests 1 and 2 if the queue is full; if Request 1 shows false
positives, please send them back first.

**Request 5 (false positives for increments 2 and 3 together, ~5.5 CPU-hours).** As Request 1 at commit `1813a65c`
(the fix for Request 3's detections; later commits change notes only), `-loop-seed 9`, `-out $B/BC-fp3-schedule` and `$B/BC-fp3-scenario`. Acceptance: zero `conformance`.
Request 3 (increment 2) found 2 oracle false positives, fixed in `1813a65c` (above); Request 4 is cancelled.

**Request 6 (case coverage per mode, ~2 CPU-hours, evaluation only; at `1813a65c`).** `@control` and `@tuned`, modes directed and
guided, schedule director, 2 x 300s, with `-conformance true -case-features true` and the baseline's arguments
(`-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -unrewarded @unseen-sites`; note guided mode
fails without fixed keys: see Open question 4). Report the `CASE:` feature counts per mode (from trials.tsv's
features column), so that Track C can list the cases rarely reached. If guided search with case features is wanted
as a candidate, judge it as usual (it changes guided runs; directed runs are unaffected).

**Request 7 (false positives for increment 4, ~5.5 CPU-hours; supersedes the rest of Request 5).** As Request 1
at commit `9c099c98` (increment 4, the tightened CommitInvalidate exemption, the NP3 fix `1de88bae` and C-qi-6; all
oracle-only), `-loop-seed 16`, `-out $B/BC-fp4-schedule` and `$B/BC-fp4-scenario`. Acceptance: zero
`conformance` detections. Please also report the `observed rr7-elision-*` lines; `rr7-elision-wrong-reject-not-durable`
is expected to be absent (a nonzero count would contradict the safety argument of Open question 5; rerun its example
with `-Daccord.directed.conformanceFatal=rr7-elision-wrong-reject-not-durable` for a reproducer). Request 5's RD2 detections
(3 so far in `BC-fp3-schedule`) are the CommitInvalidate oracle bug fixed here.

**Request 8 (measurement of increments 2-4, ~9 CPU-hours; replaces `BC-measure3-*` if not yet run).** As Request 2 at
commit `9c099c98` (`-out $B/BC-measure4-quick`, `$B/BC-measure4-long`). Of interest: any detection by RR7 or RP1, and the
`UNSEEN` configs (for the coordinator to read).

**Request 11 (false positives after the RR8 and RR7 fixes, ~10.7 CPU-hours; ready).** As Request 10 (a) (the same
four lines: `@control`, 2 x 600s, schedule and Scenario, each also with `-keys 2`) at **`732fec3a`** (or later notes
commits; the oracle is the same), `-loop-seed 28`, `-out $B/BC-fp6-schedule`, `BC-fp6-keys2-schedule`,
`BC-fp6-scenario`, `BC-fp6-keys2-scenario`. Acceptance: zero `conformance` detections. The measurement (b) need not
be repeated: both fixes only remove detections that were false positives (RR8's on `privileged-multi-key`, already
discounted in Request 10's reading).

**Request 10 (revised 2026-11-23: false positives incl. a `-keys 2` arm, and the value of increments 2-5 incl.
RR8 out of sample and `@heldout2`; ~33 CPU-hours, of which ~10.7 false positives).** At **`b9ca51b2`** (track-BC's
merge of `directed-burntest` `3a9a3480`: track-A's new schedule defaults, `@heldout2`; Fingerprints schedule
`d910738ed5a038d7`, Scenario `0eb4d766afcbc06c`), from a clean worktree, built as usual. ParallelBench appends the
given options to its defaults (`-keys 1 -ops 1-2 ...`), so `-keys 2` overrides the key count.

```
cd <worktree>/accord-core; CP="$(cat /tmp/cp-<worktree>.txt)"; B=/home/agent/projects/bench
PB="java -cp $CP accord.test.impl.directed.ParallelBench -jobs 4 -modes directed"
# (a) false positives (acceptance: zero conformance detections; keep any reproducer, especially RR8's)
$PB -out $B/BC-fp5-schedule       -configs @control -trials 2 -budget-seconds 600 -loop-seed 25 -director schedule -conformance true         > $B/BC-fp5-schedule.out 2>&1
$PB -out $B/BC-fp5-scenario       -configs @control -trials 2 -budget-seconds 600 -loop-seed 25 -conformance true                            > $B/BC-fp5-scenario.out 2>&1
$PB -out $B/BC-fp5-keys2-schedule -configs @control -trials 2 -budget-seconds 600 -loop-seed 25 -director schedule -keys 2 -conformance true  > $B/BC-fp5-keys2-schedule.out 2>&1
$PB -out $B/BC-fp5-keys2-scenario -configs @control -trials 2 -budget-seconds 600 -loop-seed 25 -keys 2 -conformance true                    > $B/BC-fp5-keys2-scenario.out 2>&1
# (b) value, each with a matched baseline arm (same commit, arguments and loop seed, without -conformance)
Q="-configs @tuned,@unseen,@heldout2 -trials 4 -budget-seconds 120 -director schedule"
L="-configs discard-preaccept-deps,medium-path-quorum,fast-quorum-medium-path,privileged-coord-wp,recover-await-committed,committed-no-wait,propose-no-mark-unstable,privileged-skip-earlier-wait,recover-accept-skip-wait -trials 4 -budget-seconds 600 -director schedule"
$PB -out $B/BC-measure5-quick      $Q -conformance true  > $B/BC-measure5-quick.out 2>&1
$PB -out $B/BC-measure5-quick-base $Q                   > $B/BC-measure5-quick-base.out 2>&1
$PB -out $B/BC-measure5-long       $L -conformance true  > $B/BC-measure5-long.out 2>&1
$PB -out $B/BC-measure5-long-base  $L                   > $B/BC-measure5-long-base.out 2>&1
```

CPU: (a) 8 configs x 2 x 600s = 2.7 h per line, 10.7 h; the two `-keys 2` lines are new (all earlier false-positive
runs were single-key, as ParallelBench's defaults are). (b) quick: 38 configs (16 TUNED, 6 UNSEEN, 16 HELDOUT2) x 4 x
120s = 5.1 h per arm; long: 9 x 4 x 600s = 6 h per arm; 22.2 h for both arms (detected trials end early, so less).
If the coordinator already has a baseline at `3a9a3480`/`b9ca51b2` with these arguments and loop seed, it can
replace the `-base` arm (it must be the same seed: the arms are compared trial by trial). If the budget is short,
the order of value is (a) schedule lines, (b) quick, (a) Scenario lines, (b) long.
Reading: per config for TUNED (detections by kind and rule, MTTD, overhead), and RR8's detections on configs other
than `privileged-skip-earlier-wait` (its in-sample one); `@unseen` and `@heldout2` as group scores only (I will not
look at their per-config lines or descriptions).

**Request 9 (case counts per mode, ~1.6 CPU-hours, evaluation only; replaces Request 6's case-count question).**
Request 6 as specified cannot give case counts. Its trials.tsv `features` column holds only totals, and ParallelBench
workers do not print `RecoveryConformance.summary()`. (`BC-cases` is still useful as a guided-mode run with
`-case-features true`.) FaultBench prints the cumulative `observed case:` lines at the end of a process, so run one
process per mode, single-threaded, at `9c099c98`:

```
cd <worktree>/accord-core; CP="$(cat /tmp/cp-<worktree>.txt)"; B=/home/agent/projects/bench; mkdir -p $B/BC-cases2
A="-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -director schedule -unrewarded @unseen-sites -conformance true -case-features true -trials 1 -budget-seconds 120 -loop-seed 22"
for m in directed guided; do nice -n 10 java -Dlogback.configurationFile=directed-bench-logback.xml -cp "$CP" accord.test.impl.directed.FaultBench -configs @control,@tuned -modes $m $A > $B/BC-cases2/$m.out 2>&1; done
```

Report, or just leave, the two `.out` files; I will read the `observed case:` lines. Optionally add the Scenario
director (no `-director`) as a third process.

(If ParallelBench's worker mode needs `-liveness-detects` or `-unrewarded` to match the baseline's arguments, please
use the baseline's exact arguments plus `-conformance true`.)

**Summary for the user: Open question 1 (the narrower wait set W), 2026-11-25.**
- *What the paper requires.* When a replica answers a recovery of T, it lists in W every earlier conflicting transaction
  that is not yet decided, in any phase, pre-accepted ones included (optimised W, R l.41). The recovery waits for all
  of them before proposing T at t0. Lean says this "makes the medium path safe"; the TLA+ spec has the same W.
- *What the implementation does.* It lists earlier pre-accepted transactions only if either transaction has a
  privileged coordinator. Otherwise it lists only accepted ones that may execute after T (the older, unoptimised W).
  The privileged case is now checked by RR8. The unprivileged case is common (`optimised-W-not-awaited`: ~22,600
  times in 8 x 30s of controls) and has never led to a failure.
- *Why it may still be safe.* The implementation's recovery never commits on the medium path: it commits like the
  slow path, with deps merged from a quorum. Any earlier transaction known to a quorum member is then in T's deps (RD4
  checks this), so if that transaction later commits on the medium path, T still orders after it; seen 10 times,
  always with the dep present. The open case is an earlier transaction unknown to every member of the recovery
  quorum. W could not list it either, so its safety rests on quorum intersection, as on the slow path. *Why it might
  not be:* the paper's proof uses the optimised W for the medium path in general, and no note I found says the
  narrower W is permitted. A medium-path commit of the earlier transaction, interleaved with T's recovery, might
  rely on it in a way I have not seen.
- *What would settle it, and the cost:*
  - (1) **A question to the authors** ("is the unoptimised W sufficient when recoveries commit only on the slow path,
    and medium-path commits happen only at ballot 0?"): ~1 hour to write; their time; the most decisive.
  - (2) **A TLC check** with `protocol/imdea-accord/tla+/AccordSpec.tla`: drop the pre-accepted clause from W (one
    line, l.337-341) and check the spec's invariants. ~1-2 hours to set up, then hours to a day of CPU at the spec's
    bounds (3 processes, 2 shards, 3 commands): a coordinator request. Caveat: the spec's medium path follows the
    paper (PreCommit/Submit), not the implementation, so a counterexample may not apply to the implementation, and
    none at small bounds is evidence, not proof.
  - (3) **A targeted schedule**: an earlier transaction X pre-accepted at a minority, T's recovery quorum avoiding
    X's voters, then X committing on the medium path. Make `optimised-W-not-awaited-then-medium-commit-without-dep`
    fatal and search with R's anchors and compositions once A has implemented them. ~2-4 hours of work plus a few
    CPU-hours. It tests the implementation itself, but only the interleavings we think of.
  - Suggested order: (1) now, (3) when R's model lands, (2) only if (1) is slow or unclear.

## Open questions

1. **Optimised W vs the implementation (possible medium-path divergence).** *Update (increment 2):* made concrete.
   - The situation is very common: `optimised-W-not-awaited` (an unprivileged recovery proposes t0 while a replica
     of its quorum holds an earlier conflicting transaction pre-accepted, undecided, and not awaited) is observed
     ~22,600 times in 8 x 30s of controls (`BC-ctl5`).
   - The implementation's recovery never commits on the medium path: `Propose` uses `ExecutePath.MEDIUM` (Commit
     kind `StableMediumPath`) only at ballot 0; a recovery commits on the `RECOVER` path with deps merged from its
     AcceptOKs, i.e. the unoptimised (slow) commit of R l.82/N l.121. So the paper's medium-path reason for the
     optimised W cannot apply to the *recovered* transaction's own commit.
   - The remaining case is the *earlier* transaction committing on the medium path afterwards (at its t0' < t0):
     then the recovered transaction must have it in its deps. Whenever a replica of Q knows the earlier transaction
     (the case W could address at all) it reports it in its deps (t0' < t0, R l.28), so the Accept(t0) carries it
     (RD4 checks this). Observed: `optimised-W-not-awaited-then-medium-commit` 10 times in 2 x 30s, **always with the
     earlier transaction in the recovered one's deps**; `...-without-dep` never.
   - Reproducer (observation made fatal with `-Daccord.directed.conformanceFatal=<name>`):
     `DirectedBurn -config control -director schedule -conformance true -schedule-cross-recoveries 1.0
     -schedule-slow 1.0 -schedule-scatter 0.5 -genome -4505134149485592041` with
     `-Daccord.directed.conformanceFatal=optimised-W-not-awaited-then-medium-commit`: the recovery of
     `[1,500,144(KR),2]` at `[1,808,0,4]` proposed t0 without awaiting `[1,300,130(KW),2]`, which then committed on
     the medium path at its t0, with it in deps. (A generated reproducer rather than a hand-written schedule: the
     observation found the interleaving within 284 runs, so I did not write one.)
   - My belief is now firmer: the narrower W is safe for the implementation because its recovery commits like the
     slow path and its deps cover every earlier transaction a quorum member knows; the optimised W's extra waiting
     serves the paper's PreCommit/`Submit` structure. This is reasoning plus 10 benign instances, not a proof; the
     open case is an earlier transaction no member of Q knows, for which W could not help either (its safety rests
     on D⁺ / quorum intersection). Original text:
    The newer pseudocode's optimised `W` (R l.41) and Lean's `recW`
   wait for *every* undecided earlier conflicting transaction (any phase, no timestamp bound); Lean's comment says
   including pre-accepted ones "is what makes the medium path safe". The implementation waits for earlier
   pre-accepted transactions only if one of the two has a privileged coordinator ("no need to wait for potential
   medium path transactions started before us, only after"), yet uses the medium path for `Unoptimised`
   transactions too (`accepted:MEDIUM:Unoptimised` in path counts). The divergence notes discuss `W`'s timestamp
   bound and `Nop` exclusion (`memo-review-divergences.md` §A3, `memo-inv18-and-w.md`) and call the implementation's
   wait behaviour "liveness-critical", but I found no note that the implementation's narrower W is permitted. I
   believe this is more likely "the rule is incomplete" (the paper's optimised W covers the `Submit`/PreCommit
   structure, which the implementation's unprivileged medium path does not have) than an implementation bug, but it
   is unproven either way. Not checked as a rule (it would fire by design); worth a question to the authors or a
   targeted Lean/TLC check.
2. **Why replicas reject without S (increment 3: mostly explained).** Classifying each rejecting reply (control,
   schedule director, 30s; counts of rejecting replies with no per-key S candidate on the transaction's own keys):
   - `reject-route-key` (~270): a candidate superseding at a key of the *route* that the transaction does not access
     (the home key; e.g. keys `[57116]`, route `[6039*, 57116]`, a later write stable at 6039 without the dep). The
     implementation's conflicts are over route participants (a transaction is registered at its home key too), so its
     S is larger. Conservative for Ordering; for Agreement it is safe only if every transaction that took the fast
     path is a dep of later ones at its home key as well (which the implementation's registration suggests). Not
     checked as a rule: RR3 stays on the transaction's own keys (the paper's conflicts).
   - `reject-unstable-dep` (~250): the candidate's deps contain us only as UNSTABLE (found by an Accept round, not by
     PreAccept); the implementation (CFK `hasAsDep = !is(UNSTABLE)`, `RecoverAwait`) treats this as not witnessing.
     This is a strengthening of Prop. `prop:cond-S` by Inv 10 (a fast-path transaction would be found by the later
     transaction's PreAccept quorum), which I believe sound; not in the divergence notes.
   - `reject-earlier-accepted` (~10-30): an earlier transaction accepted to execute after t0 without depending on us
     at some key; l.39-41 would put it in W and wait, the implementation rejects. Its safety needs the same Inv-10
     style argument (proposed deps from the PreAccept round, computed up to the proposal). Not checked.
   - residue `reject-without-superseding` (~40) and `reject-other` (~60): not explained by any of the above; the
     examples involve commands that are `NONE` (not directly witnessed) at the replica, which the CFK may still
     index. Left as observations.
   *Update (increment 4, the brief's step 3).* The implementation's conditions, read from `CommandsForKey.visit`
   (eligible iff status ≥ ACCEPTED with deps, `(depsKnownUntilExecuteAt ? executeAt : txnId) > t0`, and not
   `hasAsDep`, i.e. missing or, when loading pruned state, only UNSTABLE) and `BeginRecovery.Visitor`:
   - (a) *later t0', missing or UNSTABLE-only*: Def. 1 items 1-2 plus the unstable strengthening. **Safe** by the
     proof of Prop. `prop:cond-S` item 2 itself, which uses only PreAccept-round deps (Inv 7 and Inv 10): if id took
     the fast path, a member of the later transaction's PreAccept quorum pre-accepted id first and reported it in its
     PreAccept-round deps, i.e. as a stable (not UNSTABLE) dep. Caveat: transitive elision (Open question 5).
   - (b) *earlier t0', deps known until executeAt > t0*: committed or stable (Def. 1 item 1, which has no t0'
     condition: not an extra), or `ACCEPTED_COORD*` (a privileged coordinator's proposal including its own deps up to
     executeAt). The latter is the only "earlier accepted" reject; an unprivileged earlier transaction that is only
     accepted is `NOT_ELIGIBLE` and awaited (`RECOVER_REPLY_WAIT_ACCEPTED`), never a reject. So the oracle's
     `reject-earlier-accepted` label is a residue classification (another candidate became eligible between
     delivery and reply), not the implementation's cause, and the previous session's TLC variant (`bench/BC-tla`:
     every accepted earlier transaction rejects) modelled a reject the implementation does not make. Its safety for
     `ACCEPTED_COORD*` rests on the coordinator's deps being computed up to executeAt after its own PreAccept: not
     proven here.
   - (c) *route keys* (a key of the route the transaction does not access): every route key's CFK registers the
     transaction, so conflicts there count. Safe if the fast path needs a fast quorum at every route shard; not
     established.
   - Empirically, RR7 proper tests every reject, whatever its cause, against fast commits and fast quorums of t0
     votes cast: no violation on controls once the elision class is set aside (Results, increment 4). This is
     evidence, not proof, and RR7 (b) only sees votes the network carries.
   Earlier text: **`reject-without-superseding`**: about 1% of checked replies reject with no candidate even under the liberal
   reading of S. Example: a reply rejecting `[1,200,130(KW),2]` while holding `[1,300,144(KR),1]` committed with it
   as a dependency (for some key). Most likely the implementation's per-key dependencies (a multi-key transaction
   depending on us for one key and not another) or the earlier-accepted reject (`IS_NOT_PROPOSED_OR_STABLE_DEP` for
   `t0' < t0`, `ts' > t0`, where the paper waits). Rejecting more is conservative for Ordering but not for
   Agreement *if* the fast path was taken; Prop. `prop:cond-S` only covers Definition 1's S. To examine in
   increment 2 with per-key facts. (Done in increment 3: see above.)
3. **WP from replicas that voted later (`wp-not-reported-after-later-vote`).** A replica that pre-accepted a later
   `PrivilegedCoordinatorWithDeps` transaction with a vote later than its t0, and whose coordinator's deps (D0, from
   the PreAccept it received) lack the recovered transaction, does not report it in `supersedingCoordRejects`
   (~1,000 per 8 x 30s of controls). R l.44 defines WP from `dep[id'] = D0` (N l.42) regardless of the replica's
   vote. The only use of a non-coordinator's WP is l.97-100's boundary reject, which concerns whether the *later*
   transaction's coordinator voted for us; the replica's own later vote does not bear on that. So this is either an
   implementation gap (fewer invalidations at the boundary) or the implementation stores no coordinator deps when
   its vote is not t0 (`depends` was unknown in the examples), making the rule unobservable there. I lean to "the
   implementation records less, and its counting compensates elsewhere", but have not established it. RR6 is
   restricted to replicas that voted t0.
   *Update (2026-11-29, reading only).* (i) The mechanism: the implementation's eligibility for this report
   (`CommandsForKey`'s recovery visit) depends on whether the replica's entry for the later transaction has deps at
   all (`hasDeps()`); a pre-accepted entry without deps is `NOT_ELIGIBLE` unless it is the coordinator's own
   (`SELF_COORD`). It does not test the vote. So the examples (the oracle saw no deps at the replica) are entries
   holding no coordinator deps, consistent with "the implementation records less". (ii) My earlier argument was
   imprecise: l.97-100 use *every* member's WP_q (q in Q∩S), with the later transaction's shard coordinator outside Q,
   at the boundary count. A replica's own non-t0' vote for id' does not rule out id''s fast path (other electors), so
   the paper does need q to report id' there. The divergence therefore stands, sharper: at the boundary, a recovery
   whose only evidence of id' would be such a replica may count one reject fewer than the paper. Whether the
   implementation compensates (its `extraRejects` counts an unwitnessed coordinator outside Q as a reject) is the
   open part; settling it needs a targeted run: observations committed in `6896cb54`
   (`wp-unreported-coordinator-outside-q-t0-proposed`, `wp-unreported-then-fast-commit-without-dep`), run as Request 14:
   0 harmful follow-ups over 67 instances (Results, "Request 14").
   *Update (2026-11-30, RarePanel, `bench/BC-panel2`): argued safe.* The harm continuation is excluded by quorum
   intersection, given the reports RR6 already checks. X-less fast votes for T can come only from outside Q, and
   n - |Q| < q_f. Measured: 0 such votes inside Q in 102/102 instances, the upper bound below q_f in all, and harm
   0 in 306 replays that kept T going (T fast-committed in 21 of them, always with X). The divergence can change only
   X's decision at the boundary (t0 where the paper would count one more reject), which is safe. Proposed: closed,
   like 5. (A
   sighting while reading this code: the filtered print still showed effect lines of two fault switches, names unknown
   to me; I stopped reading `CommandsForKey` there.)
4. **Guided mode with random keys fails (pre-existing, not mine).** `FaultBench -configs control -modes guided
   -director schedule` without `-keys` throws `IllegalArgumentException: Cannot cross genomes with different keys`
   (FaultBench.trial, crossover), with or without `-conformance`; the baselines always pass `-keys 1`, so it does not
   affect them.
5. **Transitive dependency elision makes replicas reject fast paths that were taken: a divergence from Prop.
   `prop:cond-S`, safe by the implementation's durability guard (permitted, with the argument below; checked).**
   - *Mechanism.* `CommandsForKey` elides from new deps a committed transaction that a later stable write (which
     depends on it) would witness ("transitive dependency elision", class comment; `mapReduceActive`). A replica R
     that pre-accepted id with t0 but has not learned its commit then receives a later transaction id' (Accept,
     Commit or Stable) whose deps omit id; R's CFK records id as *missing* for id' (only `Committed` or higher is
     elided from `missing`), so R's BeginRecovery reply for id rejects (`RECOVER_REPLY_REJECT_*_NOT_WITNESSING`).
     Prop. `prop:cond-S` (via Inv `inv:cmt-ms-t`) assumes id ∈ dep[id'] for every later committed conflicting id' once
     id took the fast path; with elision this holds only transitively.
   - *Observed on controls* (`Scenario` director): `DirectedBurn -config no-medium-path-fixed -conformance true
     -genome -4546868743404228419` (`[1,400,18(KW),2]` committed on the fast path; replica 1, still pre-accepted,
     rejects because `[1,60108,0(KR),1]` is stable with deps `[490, 500, 600]` at 47225, each depending on 400);
     `control -genome -7561448108824424072` (all 7 replicas voted t0 for `[1,200,130(KW),6]`; the original
     coordinator itself rejects because `[1,120101,130(KW),9]` was accepted without it). Add
     `-Daccord.directed.conformanceFatal=rr7-elision-reject-after-fast-commit,rr7-elision-reject-with-fast-quorum` to
     make them fail. Rate: 13 in `bench/BC-ctl12` (`Scenario`, 8 x 30s); elision-class rejects overall 14,050
     (schedule) and 3,375 (`Scenario`) per 8 x 30s.
   - *Why it is safe (the implementation's argument, completed).* The class comment says "any other replica must
     either [report id committed], or else will correctly record this transaction as present in any relevant deps of
     later transactions"; R does neither (it *received* the elided deps), so that argument alone does not cover R.
     What does: elision is allowed only if id is *durably* committed (`ProtocolModifiers.dependencyElision()` is
     `IF_DURABLY_COMMITTED` by default; `CommandsForKey` l.1575), i.e. a majority of each shard holds the commit.
     Every recovery quorum meets that majority, a committed reply is adopted before any reject is considered (R
     l.61-85 precede l.97; `Recover` likewise), so no recovery invalidates id. Under `DependencyElision.ALWAYS` this
     would not hold: a fast commit delivered to only fq + |Q'| − n replicas (3 of 7 with fq 6 and quorums of 4) could
     be elided, and a recovery quorum of the other 4, one of them R, would invalidate a committed transaction.
   - *Checked:* each elision-class reject records whether, in every shard of the route, more than n − (recovery
     quorum) replicas held id committed at the reply; a reject later shown wrong without that is reported as
     `rr7-elision-wrong-reject-not-durable` (fatal on request). `bench/BC-ctl16`: 10 wrong elision-class rejects,
     none of them without the durable commit; also false for both reproducers above. Worth a sentence in the divergence notes (`conformance-plan.md`) and, since the
     safety rests on a configuration default, a remark to the Accord authors.
6. **RR7 (b) and privileged coordinators (settled).** (b) is not applied to privileged transactions. A fast quorum of
   t0 votes, even with the coordinator's own, is not a fast path until the coordinator commits itself at ballot 0, and
   R l.88-92 invalidates once it has joined a recovery (Results, `BC-fp3-scenario`'s NP3). A correct (b) for them would
   also need "the coordinator had not promised a higher ballot when it would have committed", which the network does
   not show. RR7 (a) still applies.
7. **RR7_REJECT_NOT_FAST under Scenario at seed 25 (Request 10): resolved, an oracle rule too strong (`732fec3a`).**
   Trace of `bench/BC-fp5-diag/rr7.repro` (`control -genome 2533986115268912572`, Scenario):
   - The read R = `[1,100,0(KR),2]` was pre-accepted at 1, 5, 6, 7, all voting t0 (PreAcceptOKs sent), so the four
     votes RR7 counted *were* cast. Only 6's reached the coordinator 2, and late (`awaiting=false`).
   - Coordinator 2 then sent `NotAccept{AcceptedInvalidate, ballot 0}` to all; node 1's recovery at `[1,102,0,1]`
     found AcceptedInvalidate in every reply, re-proposed the no-op and sent CommitInvalidate: **R was invalidated**
     (correct by R l.61-85: an accepted no-op in U is adopted).
   - Only *after* that were the write W = `[1,202,2(KW),4]`'s PreAccepts delivered (to 7, 1, 6, 5). Its replicas
     knew R only as invalidated, so W's PreAccept deps, Accept and commit at `[1,204,0,4]` rightly omit R.
   - Node 4 (which never received R's PreAccept) replied late to the 102 recovery holding W committed after R
     without R: a reject, true of its state, after the decision.
   - RR7 (b) assumed that a fast quorum of t0 votes means the fast path may still be taken. The paper's argument
     (Prop. `prop:cond-S`: any later conflicting transaction meets the fast quorum and so witnesses T) holds only while
     T's command is not a no-op; S and conflicts are defined on commands (R l.34: `cmd[id'] != noop`, `inconflict`).
     Once an invalidation is chosen, no recovery proposes t0 (an accepted no-op meets every recovery quorum) and the
     coordinator, having abandoned it, does not commit at t0. **Fix:** (b) does not apply once an invalidation is
     chosen at any ballot (a slow quorum of NotAccept OKs in every shard, the test already used for CommitInvalidate);
     such cases are observed as `rr7-votes-after-invalidation` (can be made fatal; both Request 10 genomes fire it).
     RR7 (a) (a reject contradicts an actual fast commit) is unchanged, as are RD1/RD2 on the recovery's decision.
   - The coordinator's ballot-0 self-invalidation is not in the pseudocode (where only recoveries propose no-ops), but
     it is safe for the same reason: only the original coordinator commits at ballot 0 on the fast path, and it has
     given up. Not a finding.
8. **Drafts for the user (2026-11-29; Open questions 1 and 5; no benchmark needed).**
   - *Question to the authors (Open question 1):* "In the optimised recovery (alg_recovery.tex l.41), W includes
     earlier conflicting transactions that are only pre-accepted; Lean's `recW` says this is what makes the medium
     path safe. Accord's implementation waits for earlier pre-accepted transactions only when either transaction has
     a privileged coordinator; otherwise it uses the unoptimised W (accepted, t0' < t0 < ts'). Its recoveries never
     commit on the medium path (they commit like the slow path, with deps merged from a quorum, and the medium path is
     used only at ballot 0 by the original coordinator). Is the unoptimised W sufficient under those two
     restrictions? If not, which interleaving breaks Invariant inv:stbl-ms-t or Agreement?"
   - *Remark for the divergence notes and the authors (Open question 5):* "Transitive dependency elision lets a
     replica that pre-accepted id (t0 vote) receive a later transaction's deps without id, so its BeginRecovery reply
     rejects id's fast path although id was fast-committed, contrary to Prop. prop:cond-S. It is safe only because
     elision requires id to be durably committed (`dependencyElision() == IF_DURABLY_COMMITTED`, the default): every
     recovery quorum then meets a replica reporting the commit, which is adopted before rejects are considered. With
     `DependencyElision.ALWAYS` a fast commit reaching fq + |Q| - n replicas could be elided and a recovery quorum of
     the others would invalidate a committed transaction. Suggest documenting that the default is load-bearing, or
     asserting it."
9. **An oracle rule for propose-no-mark-unstable's first deviation? Resolved (2026-12-03 evening): NP5_DEPS_PLUS.**
   The paper states it: on the medium path a transaction committed at t0 carries `dep` (the proposal) and `dep^+`
   (the deps replicas newly computed answering its Accept); execution waits for both, recovery's S, W and WP read
   only `dep` (osdi26 `medium-path.tex`; N l.129-133 `Commit(b, id, t, D, D^+, ...)`; R l.69/75 forwards `dep^+`).
   The implementation's UNSTABLE flag (TrackStable) is `dep^+`. Rule (`PathConformance.checkDepsPlus`): a Commit at
   `executeAt = t0` after an Accept at the same ballot must not carry, as a *stable* dep, a dep < t0 that the Accept
   did not propose. Tagged **FAULT** (`motivatedBy` propose-no-mark-unstable) although paper-derived, by Decision 16's
   definition (written after a fault showed the gap), as RR8 and RA2; so `-hard-oracles true` disables it. The
   coordinator may re-tag it GENERAL. Restricted to t0 commits (the paper's case). The implementation also marks
   such deps unstable when `executeAt > t0`, but the paper does not require it there. Measured (`bench/BC-np5`):
   F52's genome now fails at the first Commit with NP5 (`conformance`, attributed). On propose-no-mark-unstable
   (TJ, keys 1, -ops 1-2, 5k runs) failing runs are **7.2e-3 per run, all attributed** (was ~7e-9 by the other
   oracles: ~10^6x). Short controls clean: the six `@control` configurations x 3k runs, keys 1 and keys 2, -ops 1-4,
   TJ, `-conformance true`: 0 failures in 36k runs (`ctl-k*.txt`; schedule director only). Requests 17 and 18.
