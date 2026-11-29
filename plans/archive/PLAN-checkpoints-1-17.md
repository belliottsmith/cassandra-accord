# Directed Burn Test: Plan

## Goal

Find protocol faults that the clocked burn test does not, by directing the simulation into the protocol states that
stress Accord's correctness arguments (minimal quorums, competing coordinators, recovery from minimal knowledge),
rather than relying on randomised delays and timeouts.

We measure progress by **time to detect (TTD) known faults** (`FaultBench`), primarily CPU-seconds per fault, using a
minimal setup (a handful of transactions, single epoch, no topology changes, no sync points, no restarts). Detection
of known faults is a proxy: we prefer **general strategies** that explore interesting behaviours (and so may find
unrelated faults) over scripts that reproduce specific known bugs.

## Current state (checkpoint 17, handover)

- **Fingerprint baselines and current results are now kept in `REFACTOR_PLAN.md`** (latest: "Oracle fix and
  attribution").
- **Superseded direction (after checkpoint 17's design review): see `REFACTOR_PLAN.md`.** We are replacing the
  plan-centric, hand-steered director (`Scenario`, frozen as a baseline) with a work-conserving scheduler of macro
  events (flows, rounds, parts) with deliberate fates for failures and timeouts. The "Next" item below (measuring and
  sampling orderings) is folded into its stage 0 and stage 1.

- **Branch** `directed-burntest` (on `local/fixes-121126`). Checkpoint 17 ("Checkpoint 17", below "Checkpoint 16
  results") resolves the known CPU-limit stall (a harness starvation, not a protocol liveness issue), triages the
  `EPOCH` faults (branch events at their sites; two regrouped as `UNREACHABLE`), and measures widening the
  single-epoch scope (3 transactions; 2 keys) on the `UNSEEN` group.
  Checkpoint 16 healed harness stalls and added **epoch changes**; checkpoint 15 changed direction to measured,
  general strategies (`ParallelBench`, configuration groups).
- **Detection:** (`privileged-multi-key`'s later schedule-director "detection" was an oracle false positive; see
  REFACTOR_PLAN.md) every `TUNED` FaultBench config except `privileged-multi-key` and `replica-execution` has a current
  reproducer in `KnownDetections` (checked by `KnownDetectionsTest`), as has `recover-coord-vote-wait-rf` (`UNSEEN`).
  No `EPOCH` fault is detected yet.
- **Behaviour check:** `Fingerprint`, current baseline `combined afa43d1db6972e79 actions 4b1fc18958e9b485 over 2987
  lines` (checkpoint 17: one wide run changed, as after repeated stalls it times out awaited replies fairly between
  kinds, then the features of 7 runs, as a recovery's retry now reports `RECOVERY_STOPPED`; checkpoint 16's baseline
  was `4fa37f31e9185a0d` / `6334b2d524db79c7`). Plain `BurnTest -s 1` is
  unchanged. A pure refactor must leave Fingerprint byte-identical; a deliberate behaviour change needs a new
  baseline and a re-run of `KnownDetections`.
- **Where we are (handover after checkpoint 17).** Item 9 (epoch changes with ordered topology steps) is
  implemented and adopted by the epoch configs: orders (`-epoch-orders`), ready / learn / max conflict shapes
  (`-epoch-quorums`, `-epoch-learns`, `-max-conflict-shapes`), a second change as a full change with its own genes
  (`-second-epoch`; `EpochSteps` holds a `TopologySteps` per change, orders may name an earlier change's roles),
  recovery shaping relative to another plan's coordinator (`-recovery-coordinators`), recovery gates on `SETTLED`,
  and `MaxConflictOracle` (checks every max conflict query against replicas' stores, via the `Faults.onMaxConflict`
  hook). Epoch controls are clean with no inconclusive runs; no `EPOCH` fault is detected. The two reachable epoch
  faults are expressible end to end but their compositions are rare: `recover-rejects-for-non-elector` reaches its
  second-to-last link once per ~13k runs; `max-conflict-ignores-newer-epoch`'s timing link (an older-epoch bootstrap
  beginning after an epoch-3 transaction) occurs 2 per ~7.3k runs (item 9, "N changes, and a per-query diagnostic").
  Diagnose with the `EpochDiag` logger (item 9; "Tooling for diagnosis").
- **Next (agreed at handover): why are these orderings rare, and can exploration vary step orderings more?** The
  number of macro events per run is small (per change: applied; per node LEARN / READY / SYNCED; a bootstrap's max
  conflict query begun / decided; per plan: submitted, settled, stopped, recovery begun / decided, complete), so
  each needed relative order should not be rare if orders were sampled evenly. Expected sources of bias, to confirm
  first by measurement:
  1. **Uniform message choice biases against late events.** The director delivers a uniformly chosen deliverable
     message; an event that is one message among m in flight survives k decisions undelivered with probability
     about (1 - 1/m)^k, so "this node learns the epoch only after that plan's whole lifecycle" (hundreds of
     decisions) is exponentially unlikely unless an order holds it. This is the known bias of random walks over
     interleavings (see "Partial Order Sampling", Yuan et al., CAV 2018), and why PCT (below) uses priorities.
  2. **Orders are conjunctive genes.** Each order fixes one relative order of one step at one role against one plan
     event, drawn from many choices (step x role x plan x event x direction ~ 10^2-10^3), so a composition needing
     three specific orders is ~10^-6 to 10^-9 per run, however few macro events there are.
  3. **Structural couplings:** plan-triggered changes (a change can only follow its trigger), submission chains
     (`submitAfter`), stall releases (which undo holds after `STALL_DECISIONS`), and readiness taking ~1000
     decisions, all fix many pairwise orders.
  Proposed work, in order:
  - **Measure first.** Record per run the timeline of macro events (above) and estimate, over many runs, the
    frequency of each pairwise order (A before B) and of selected triples. Pairs near 0% or 100% are the biases;
    compare with the 50% (pairs) and 1/6 (triples) a uniformly random permutation gives.
  - **Sample orderings of macro events directly, instead of (or as well as) conjunctive order genes.** E.g. a
    gene that is a random permutation (or priorities) of the run's macro events, which the director enforces by
    holding each event's messages until the events ranked before it have happened or become impossible (with the
    stall machinery as the escape). Results to apply:
    - **PCT (probabilistic concurrency testing; Burckhardt, Kothari, Musuvathi, Nagarakatte, ASPLOS 2010):**
      random priorities plus d - 1 random priority-change points find any bug of "depth" d (needing d ordering
      constraints) with probability at least 1 / (n k^(d-1)) per run (n threads, k steps), instead of exponentially
      small; our faults have depth ~3. Adapting it to messages and macro events (rather than threads) is the
      question for the next session.
    - **Sequence covering arrays (Kuhn, Higdon, Lawrence, Kacker, Lei, 2012):** small sets of permutations of n
      events such that every ordering of every t events (t-way sequence coverage) occurs in some permutation; for
      t = 3 their size grows only logarithmically in n. A fixed schedule of permutations per batch would guarantee
      triple-order coverage, rather than leave it to chance.
    - **Diversity between permutations: Kendall tau distance** (the number of pairs ordered differently), as the
      user's example (E D C B A differs from A B C D E in all 10 pairs, A B C E D in 1): guided search could
      prefer mutations, or new genomes, whose macro-event order is far in Kendall tau from the corpus (farthest-point
      sampling), and mutate by reversals of segments rather than adjacent swaps.
  - Then re-measure the two compositions above, and the `UNSEEN` group (whose faults also need ~3-event orderings).
- **Also pending:** a step-based trigger for a change (e.g. apply the second change while the first's joining
  replica has not yet learned its epoch); confirm by analysis that `persist-insufficient-epochs-final` needs
  retirement or truncation (then `UNREACHABLE`); count `cpu` limits as liveness detections; a `KnownDetections`
  entry for the verifier-detected `recover-coord-vote-wait-rf` genome (`-ops 1-3`, genome
  `4539615916716527882/m-8627423841383099999/f53:2840191166236768826`).
- **Conventions for these options:** each is drawn last and only when its chance is > 0, so that runs without it
  are byte-identical; check with Fingerprint and with decision hashes of epoch runs (e.g. 30 seeds of `DirectedBurn
  -config control -epoch-changes 1 -s <seed>`, comparing `Decisions: N (hash H)` before and after).

## Direction (checkpoint 15)

An assessment after checkpoint 14, which set the order of the open work:
- **The harness has not yet generalised beyond the faults it was tuned on.** Many detections came from steering
  written for one fault after studying it (`LateFastPath`, `MultiShardWaiting`, `RecoverAwaitFanOut`, the
  `MINIMAL_OVERLAP` changes). The faults added for `local/fixes-121126` arrived after the harness was built, and are
  the closest thing we have to a held-out set: only one of them was detected, and by a new **oracle** (the
  REJECTED-executeAt check), not by steering. Oracles have repaid effort better than steering.
- **Measurement was the bottleneck.** Most results were 3 trials of 60-120s, which cannot distinguish strategies
  (the plan said so itself), so behaviour changes (e.g. the `QuorumOverlap` split) could not be judged.
- So, in order: (1) measurement with confidence intervals, and a held-out group of faults; (2) cheap, general
  signals (branch events at protocol decision points, quorum-intersection features, liveness outcomes); (3) general
  mechanisms for interleaving recoveries (recovery gates); (4) a strategic choice of scope (intra-node
  interleaving, or topology changes and epochs), as most remaining faults, known and unknown, are likely outside
  1-key 2-transaction single-epoch runs.
- **Rule:** build no fault-specific steering for `UNSEEN` faults; a mechanism motivated by one of them must be
  general (as recovery gates are), and is judged by the whole group.

## Evaluation (checkpoint 15)

- **`ParallelBench`** runs FaultBench trials in parallel worker JVMs (`FaultBench -worker`, one trial at a time, as
  `Faults` are global), appending each to `<out>/trials.tsv` (resumable; more trials can be added later with
  `-first-trial`). Each trial has the same outcome as the same trial of FaultBench with the same `-loop-seed`.
  Workers log quietly (`directed-bench-logback.xml`, a test resource; build with `testClasses`, not just
  `compileTestJava`), which matters: verbose logging writes ~4MB/s per worker and costs CPU that counts against
  budgets.
- **Statistics.** Detection is modelled as a Poisson process in CPU time, so trials that do not detect contribute
  their CPU time (censored observations). Per (config, mode): MTTD = total CPU / detections with an exact (Garwood)
  95% interval, and P@horizon = 1 - exp(-rate x horizon). A group is scored by its mean P@horizon (the fraction of
  its faults we expect to detect with that budget per fault). `-summarise a.tsv -compare base.tsv` compares rates
  per config with an exact conditional test. Per trial we also record fault activations, branch counts, and
  inconclusive runs by kind (`incomplete`, `idle`, `advances`, `steps`, `cpu`).
- **Groups** (`FaultBench.Group`, selectable as `-configs @unseen,...`, with `-name` to exclude):
  - `CONTROL`: `control`, `medium-path-quorum-fixed`, `no-medium-path-fixed`, `replica-execution-fixed` (new, for
    attribution);
  - `TUNED`: the faults steering, oracles or analysis were designed around (incl. `rejected-no-medium-path`, as its
    oracle was written for it, and the two intra-node faults);
  - `UNSEEN`: `reaccept-keeps-max-conflicts`, `recover-coord-vote-wait-rf`, `recover-skips-unstable-dep`,
    `recover-await-unstable-dep`, `ready-to-execute-skips-newest`, `propagate-defines-at-zero`;
  - `UNREACHABLE`: argued unable to cause harm in our scope (`privileged-ignore-coord-deps`,
    `latest-deps-tie-keeps-left`, `latest-deps-drops-coord-deps`; since checkpoint 17 also
    `invalidate-requires-promises` and `max-conflict-epoch-major-merge`, see "Checkpoint 17");
  - `EPOCH` (each carrying `-epoch-changes 0.5`): `recover-rejects-for-non-elector`,
    `max-conflict-ignores-newer-epoch`, `persist-insufficient-epochs-final`.
  Configs may carry their own scenario options (`Config.options`, e.g. `-keys 2` for `not-accept-precommitted`),
  which ParallelBench appends.
- **Cost.** This machine has 5 cores; 4 workers. A full default run (23 configs x 2 modes) of 6 trials of 120s
  takes about 1h45m; most of it is spent on configs that are never detected.
- **Usage** (from `accord-core`, with the classpath from `./gradlew -q :accord-core:printTestClasspath`):
  `java -cp $CP accord.test.impl.directed.ParallelBench -out <dir> -trials 6 -budget-seconds 120` (defaults: narrow
  options, `-loop-seed 51`, modes `directed,guided`, configs `@control,@tuned,@unseen` less the intra-node and
  replica-execution configs). Run benchmarks from a `git worktree` of the commit under test, so that the main tree
  can be rebuilt meanwhile.

### Checkpoint 15 results

All with the narrow options (`-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`), 120s per trial,
`-loop-seed 51`, 6 trials per (config, mode), 4 workers. Raw results are outside the repository, in
`/home/agent/projects/bench/{baseline-ckpt14,cand-features,cand-rgates}/trials.tsv` (re-summarise with
`ParallelBench -summarise <dir> -compare <dir>`).

**Baseline** (checkpoint 14's behaviour; `eaddbd56`, before this round's branch events and features):

| group     | directed: detected, mean P@120s | guided: detected, mean P@120s |
|-----------|---------------------------------|-------------------------------|
| `CONTROL` | 0/3 configs (clean)             | 0/3 (clean)                   |
| `TUNED`   | 13/14, 0.78                     | 13/14, 0.73                   |
| `UNSEEN`  | 0/6, 0.00                       | 0/6, 0.00                     |

Per config (MTTD in CPU-s, directed / guided): instability 18 / 8; discard-preaccept-deps 22 / 27; medium-path-quorum
65 / 129; fast-quorum-medium-path 106 / 265; privileged-coord-wp 0/6 / 619; recover-await-committed 24 / 48;
committed-no-wait 24 / 49; propose-no-mark-unstable 114 / 0/6; stable-fast-ignore-promised 0.1 / 0.4;
privileged-commit-fail-stable 0.6 / 1.6; privileged-skip-earlier-wait 272 / 118; recover-accept-skip-wait 272 / 132;
not-accept-precommitted 1.4 / 12; rejected-no-medium-path 0.6 / 2.1. Every `UNSEEN` fault: 0/6 in both modes. So
directed and guided are similar overall, with large per-fault differences (guided never found
propose-no-mark-unstable, directed never found privileged-coord-wp).

**Branch events and quorum-intersection features** (guided only; directed runs are unchanged by them):
- `TUNED` mean P@120s 0.73 -> **0.77**; `UNSEEN` 0.00 -> **0.03**: the first detection of an `UNSEEN` fault,
  `recover-coord-vote-wait-rf` (1/6, 24s; also 1/6 in the recovery gates run below; now in `KnownDetections`).
- Significantly faster: fast-quorum-medium-path x8.3 (2/6 -> 6/6, p = 0.006); also medium-path-quorum x2.9
  (4/6 -> 6/6, p = 0.10), not-accept-precommitted x2.7 (p = 0.10).
- Significantly slower: instability x0.29 (p = 0.025, though still 6/6, MTTD 8s -> 28s). Others within noise
  (privileged-coord-wp 1/6 -> 0/6, p = 0.46).
- Adopted (it is the default now). Guided search rewards whatever is novel, so more features also dilute: a test of
  which feature families pay their way (e.g. disabling conjunctions with the new quorum features) is cheap now.

**Recovery gates** (`-recovery-gates 0.3`; `UNSEEN` and `CONTROL` only, both modes):
- No gain: `UNSEEN` directed 0/6 everywhere, guided only the same `recover-coord-vote-wait-rf` detection as without
  recovery gates (its genome has no gates at all). `reaccept-keeps-max-conflicts` and `recover-skips-unstable-dep`,
  which motivated them, remain 0/6.
- They introduce harness stalls: `idle` liveness failures in control configs (2 in 36 trials, none without them),
  so they must not be combined with `-liveness-detects` until fixed.
- Kept opt-in (default 0, byte-identical behaviour), not adopted. Both motivating faults need a third event in a
  specific order (a later transaction's PreAccept at re-accepted replicas, or a competing recovery avoiding replicas
  that witnessed the other transaction), which a random gate rarely supplies.

**Liveness** (see Open work, item 2): control configs are free of non-CPU liveness failures (0 in ~1.5M runs), but
`replica-execution` and `recover-await-unstable-dep` (TrackStable) stall with or without their faults
(`replica-execution-fixed`, `track-stable-fixed`). Neither is yet a fault detection.

### Checkpoint 16: healing stalls, and epoch changes

**Healing harness stalls** (Open work, item 7). Two last resorts, in `Scenario.unstall` when nothing else can be
done, and also after `HEAL_AFTER_STALLS` (3) stalls of `STALL_DECISIONS`:
- **Heal isolation** (`Scenario.heal`, `ScenarioState.healed`): lift all isolation and exclusion for the rest of the
  run ("nodes rejoin"). The replica-execution stall was this: op0's coordinator and a leaked replica were excluded
  for op0 forever, so they never learnt op0 was invalidated, and op1 waited behind it on the key.
- **Release throttled polls** (`Scenario.releaseThrottled`, at most `MAX_THROTTLE_RELEASES` = 8 per run): a poll
  throttled before the state it awaits changed (e.g. a recovery decided) may now succeed. Two of the TrackStable and
  recovery-gate idle stalls were this (a client's `CheckOnResult` throttled after its transaction was invalidated).
- Both change behaviour only in runs that would otherwise stall (Fingerprint: one corpus run changed, still passes).
- With `-liveness-detects true`, every control config (incl. `replica-execution-fixed`, `track-stable-fixed`, and
  recovery gates) is now free of liveness failures in 2 trials x 120s x 2 modes; only `cpu` limits remain (about one
  per 300 CPU-s). The known CPU-limit stall (`control ... -genome -8287230827264140160`) now completes.
- Still exceeding its CPU budget, with no isolation involved: the stall from "Known findings" (`8447702668579918955/...`):
  op0 (t=100) is Stable at every replica, waiting on the key behind op1 (t=90, a read recovered by competing
  recoveries, client told `Lost`), which reaches `PreCommitted` at a replica but never becomes stable, while 12M polls
  are throttled. Possibly a genuine liveness issue (Open work, item 7).
- `replica-execution` remains undetected: its fault never activates in our runs (intra-node interleaving, item 4).

**Epoch changes** (`-epoch-changes P`, `EpochChanges`; the scope the plan chose next, see item 4). With
probability P, a run changes topology once (epoch 1 to 2), when a given plan reaches a given status (`SUBMITTED`,
`SETTLED`, `STOPPED` or `RECOVERING`). Only the shards replicating the scenario's keys change:
- `ELECTORATE`: the fast path electorate changes (any size from the recovery quorum up, as the clocked burn test's
  `TopologyRandomizer.newFastPath`; unlike `shrinkElectorates`, this includes electorates that permit no rejects);
- `OWNERSHIP`: one replica is replaced by a node that did not replicate the shard (which then bootstraps); such runs
  have at least rf + 1 nodes (rf and node count were already decoupled: nodes are drawn from [rf, rf + 2]).
- Half the time the change concerns a node that coordinates some plan (its elector status flips, or it leaves the
  shard), as privileged fast paths and recovery's inferences about coordinators depend on the coordinator's membership.
- Mechanism: `Cluster.Directed.topologyChanges` hands the `TopologyRandomizer` to the directed simulation, whose new
  `update(Topology)` applies a chosen topology with the same bookkeeping and notification as `updateTopology` (a
  behaviour-preserving refactor: `BurnTest -s 1` unchanged). The new epoch reaches nodes by messages the director
  orders like any other, so nodes learn it at different times.
- Harness changes it needed: `Cluster.Options.durabilityOnRequest` (durability services started with ~infinite cycle
  times, so they serve only explicit requests, e.g. bootstrap's; otherwise bootstrap waited forever); the director
  never fires durability request timeouts (hours or days; the test's ownership listener fails on them); `ChosenValues`
  uses each epoch's topology (fast votes in the TxnId's epoch; Accept quorums in every epoch from TxnId's to
  executeAt's) and analyses only key transactions; `ReplicaAgreement` checks only key transactions' deps, and counts
  range deps (sync points) as transitive routes; `Recoveries` tracks only plans' transactions; features
  `T<n>:epoch:<e>` and `T<n>:executes-in-later-epoch`, and the event `E:epoch-change` for temporal features.
- Without `-epoch-changes`, generation, mutation and behaviour are byte-identical (drawn last; Fingerprint unchanged).
- Coverage, checked by hand: TxnIds in both epochs, epoch-2 recovery ballots over epoch-1 transactions, transactions
  invalidated or recovered across the change, bootstrap sync points.
- Cost: an epoch-change run costs about 4x a single-epoch run (bootstrap sync points and redundancy bookkeeping are
  most of it). Separately, FaultBench trials no longer hash decision descriptions (`Result.hashDecisions`), and
  `ChosenValues` skips sync points: single-epoch runs are ~30% faster.
- New FaultBench configs: group `EPOCH` (`recover-rejects-for-non-elector`, `max-conflict-ignores-newer-epoch`,
  `max-conflict-epoch-major-merge`, `persist-insufficient-epochs-final`, `invalidate-requires-promises`) and controls
  `control-epochs`, `privileged-epochs-fixed`, each carrying `-epoch-changes 0.5`.

**Checkpoint 16 results** (51045a48; narrow options, 120s per trial, `-loop-seed 51`, `-liveness-detects true`; raw
results in `/home/agent/projects/bench/{epochs-ckpt16,unseen-epochs,liveness-heal}/trials.tsv`):
- Controls with epoch changes (`control-epochs`, `privileged-epochs-fixed`): **clean**, 0/4 per mode, and no liveness
  failures (only `cpu` limits, ~1 per 100 CPU-s, a little more often than without epochs).
- `EPOCH` group: **0/4 for every fault in both modes**. Activations: `max-conflict-epoch-major-merge` ~3/s; the other
  four never activate. So the epoch scope is reached, but not the specific states these faults need (see item 9).
- `UNSEEN` group with `-epoch-changes 0.5`: 0/4 everywhere (vs 1/12 guided for `recover-coord-vote-wait-rf` without
  epochs): epoch changes do not help them, and cost throughput (directed ~335 runs/s, guided ~115, vs ~1250 and ~700).
- Conclusion: the epoch machinery is sound and clean, but random single epoch changes do not reach the epoch faults'
  states. The next levers are general (item 9): branch events at epoch decision points so guided search can find
  them, per-epoch quorum shaping and features, and more than one change per run.

### Checkpoint 17: the known stall, epoch triage, and wider single-epoch scope

**The known CPU-limit stall was a harness starvation** (genome `8447702668579918955/...`, Known findings). Diagnosed
with two new diagnostics: `-Daccord.directed.describeAll=true` (the run report describes every plan's transaction at
every replica, with promised/accepted ballots, and counts awaited replies by callback) and
`-Daccord.directed.traceStates=true` (logs a plan's transaction at every replica whenever it changes, with the
decision number). What happens: op1 (t=90, a read) commits at its coordinator 4 at executeAt 92, which then stops;
the other replicas reach `PreCommitted`. The first of two competing recoveries (node 6, `AFTER_FIRST_BEGIN`) promises
its ballot everywhere, and its `RecoverOk` replies are dropped to stop it. The recovery can then only end by its
reply timeouts, but at the end of the run 5035 `AsynchronousAwait` replies are awaited (Waiting progress log polls,
each run adding more) against 2 `Recover` replies, and the benign unstall picks the reply to time out uniformly, so
the recovery's timeouts are starved and nothing else may recover op1 (its ballot is promised). Real time would
fire the older timeouts first.
- Fix: after `HEAL_AFTER_STALLS` stalls, `BenignDirector.unstall` picks the awaited reply to time out fairly between
  callback classes (`Reservoir.sampleStratified`), as it already does between categories of action. Only runs that
  stall repeatedly change (Fingerprint: one wide run, still passing); applying it always changed 649 lines and lost
  a reproducer, so it is not.
- The genome now completes in `control` (a second recovery applies op1). All 6 distinct CPU-limit genomes of
  checkpoint 16's liveness run (`bench/liveness-heal`; control, medium-path-quorum-fixed, no-medium-path-fixed,
  replica-execution-fixed) exceed 2s on checkpoint 16 and complete now. Wider check (`bench/liveness-fair`, 5 control
  configs incl. replica-execution-fixed and track-stable-fixed, 2 modes x 2 trials x 120s, ~3.4M runs): **no
  inconclusive runs at all** (checkpoint 16: 10 `cpu` limits in a similar budget; P(0) at that rate ~5e-5). The epoch
  controls too (`bench/epoch-branches`, 480 CPU-s: 0, vs ~5 expected at checkpoint 16's rate). So `cpu` limits could
  now count as liveness detections (`-liveness-detects`), once confirmed with more transactions (below).

**Epoch triage.** Branch events at the `EPOCH` faults' sites, reporting the situation whether or not a fault
mishandles it: `RECOVER_COORD_REJECT_NOT_ELECTOR` (`Recover.isFastPathElector`: a later privileged coordinator that
did not witness us is not an elector of the shard in our epoch), `INVALIDATE_SHARD_NOT_PROMISED` (`Invalidate`,
relaying what it witnessed while a shard is final without our promise), `PERSIST_INSUFFICIENT_EPOCHS` (an Apply reply
`InsufficientEpochs`), `MAX_CONFLICT_NEWER_EPOCH` (`CoordinateMaxConflict`: a replica reports a newer epoch than those
queried). Fingerprint unchanged. In one 120s trial per mode of each of `control-epochs` and `privileged-epochs-fixed`
(`bench/epoch-branches`, ~100k runs, half with an epoch change): **all four fire 0 times**, against e.g.
`RECOVER_REPLY_COORD_REJECTS` 377-1356 per trial. So the epoch faults are unreached at the level of their
situations, not only of harm. Per fault:
- `invalidate-requires-promises`: **moved to `UNREACHABLE`**. Its branch needs a shard final by decision
  (`InvalidationShardTracker.hasDecision`) without a promise while the highest untruncated knowledge is only
  `PreAccepted`; a decision without that knowledge can only come from a truncated reply, so it needs GC.
- `max-conflict-epoch-major-merge`: **moved to `UNREACHABLE`**. Activated (~3/s), but bootstrap uses the merged max
  conflict only for its sync point's epoch-major `TxnId(minEpoch, minHlc)`, which a dropped earlier-epoch hlc cannot
  misorder; its harm (per `MaxConflictEpochMajorMergeTest`) is in rebootstrap's `uniqueNow(hlc)`, i.e. restarts.
- `max-conflict-ignores-newer-epoch`: `CoordinateMaxConflict` is used only by bootstrap, so it needs a replica to know
  a newer epoch than the bootstrap's: **at least two epoch changes**, the second before the first's bootstrap
  queries max conflicts.
- `persist-insufficient-epochs-final`: `InsufficientEpochs` is replied only by a replica whose ownership of the
  range ended locally (a `RedundantBefore` bound with an `endEpoch`), to a sync point Apply carrying too few
  epochs. So the replica *leaving* a shard (an `OWNERSHIP` change) must learn the new epoch before the Apply of a
  sync point coordinated with older topologies reaches it: an **ordering of topology sub-events** relative to
  protocol messages.
- `recover-rejects-for-non-elector`: the one consensus fault; needs an `ELECTORATE` change adding a later privileged
  coordinator to the electorate, and an earlier-epoch transaction recovering without it while a replica reports
  the later transaction as a superseding coordinator reject.

**Wider single-epoch scope** (option 3 of the checkpoint 16 review: does a third transaction or a second key help the
`UNSEEN` faults, all of which need a third event?): `UNSEEN` + 4 controls, 8 trials x 120s per mode, `-liveness-detects
true`, on checkpoint 16's code (`bench/scope-ops3` with `-ops 1-3`, `bench/scope-keys2{,b}` with `-keys 2`, trials
0-3 and 4-7). Compare with `bench/cand-features` (`-ops 1-2`, 6 trials).
- `-ops 1-3`: **no gain**. `UNSEEN` guided 1/6 configs, mean P@120s 0.02 (vs 0.03); directed 0. The one detection,
  `recover-coord-vote-wait-rf` (1/8 guided, 88s; vs 1/6), has only 2 plans, so is not due to the third transaction.
  It is a client-visible violation (`HistoryViolation: Inconsistent sequences`; `control` and
  `medium-path-quorum-fixed` pass on it): `DirectedBurn -config recover-coord-vote-wait-rf -keys 1 -ops 1-3 -rf
  5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 4539615916716527882/m-8627423841383099999/f53:2840191166236768826`.
  Activations rise for some faults (e.g. `recover-skips-unstable-dep` 216/s directed), but not harm.
- Controls clean of detections, but **92 `cpu` limits in 7680 control CPU-s** (~1 per 80 CPU-s; with 1-2 ops ~1 per
  250). Of their 47 distinct genomes, 46 complete with the fair timeouts above. The last (`track-stable-fixed ...
  -genome 3565553738531907789/...`) was a second harness bug: **a retried recovery stayed "active" forever**.
  `Recover.retry` (on `Redundant`, or an unknown fast path decision after awaiting) starts a new `Recover`, which
  fired `RECOVERY_STARTED` again, but the abandoned attempt never fired `RECOVERY_STOPPED` (the enum documented this
  as "a retry may start again without stopping"). `Recoveries` reference-counts the two (for competing recoveries),
  so under `singleRecovery` no other transaction could begin recovery; the fallback that ignores the limit runs only
  when nothing else may be done, and Waiting polls always may be. Fix (main code, branch events only;
  `coordinatorEvents` unchanged): `retry` reports `RECOVERY_STOPPED` for the attempt it abandons. Fingerprint: only
  guided features of 7 runs change (actions identical); `KnownDetectionsTest` passes. All 53 CPU-limit genomes (47
  here, 6 from checkpoint 16) complete on HEAD. Wider check: `bench/liveness-ops3` (below).
- **Pattern (a refactoring and design hazard):** a fallback that runs only when "nothing else is available" (the
  recovery limit, the timeout pick, healing before checkpoint 16) is starved by Waiting progress-log polls, which
  are available indefinitely. Prefer fallbacks triggered by repeated stalls (`HEAL_AFTER_STALLS`).
- `-keys 2` (`bench/scope-keys2-all`, trials 0-7 merged): **no gain**, 0/8 for every `UNSEEN` fault in both modes (so
  also `recover-coord-vote-wait-rf`, 1/6 guided with 1 key; p = 0.43, i.e. no evidence of a loss either). Controls
  clean of detections, 165 `cpu` limits on checkpoint 16's code; all 64 distinct genomes among them complete on HEAD.
- With both fixes, `-ops 1-3` controls on HEAD (`bench/liveness-ops3`, 4 configs x 2 modes x 2 trials): **no
  inconclusive runs** in 1920 CPU-s (vs ~23 expected at checkpoint 16's rate). So, with 1-3 transactions, 1-2 keys
  and epoch changes, controls now have no inconclusive runs of any kind, and `cpu` could count under
  `-liveness-detects` too (not yet done: it changes the meaning of earlier `-liveness-detects` results).

**Conclusion of checkpoint 17.** Widening the single-epoch scope (a third transaction, a second key) does not help
the `UNSEEN` faults, as random composition still does not supply their 3-event orderings; the decision of item 4
is between (a) intra-node CommandStore interleaving and (b) epoch changes with deliberately ordered topology
sub-events (item 9), which the epoch triage showed is what the remaining `EPOCH` faults need. Both are new
*orderings* the simulation cannot express today (enqueue order across a node's stores; topology steps against
protocol messages), which is the lesson of checkpoints 15-17. The harness is also cleaner: the controls now have no
inconclusive runs, so any liveness symptom in a faulty config is attributable.

## Open work

### 1. Measurement [done: `ParallelBench`; open: proxies]

Done, see "Evaluation". Open: a cheaper proxy than detection for faults that are reached but never detected, e.g.
counting the harmful state per CPU-second (as "harmful discards per cpu-s" was for discard-preaccept-deps). Fault
activations are recorded per trial, but are not a proxy for harm, and must not become a search reward (see item 6, idea 4).

### 2. Cheap, general signals [done and adopted; measured in "Checkpoint 15 results"]

- **Branch events at fault sites.** New `BranchEventListener.Branch` values at the protocol decisions where faults
  live, each reporting the *situation* whether or not a fault then mishandles it (so coverage counts do not depend
  on the configuration): `PREACCEPT_REJECTED_VOTE`, `PRIVILEGED_LOCAL_COMMIT_FAILED`, `REACCEPT_LATER_EXECUTE_AT`,
  `STABLE_FAST_PATH_AFTER_PROMISE`, `RECOVER_REPLY_WAIT_UNSTABLE_DEP` (split from `RECOVER_REPLY_WAIT_ACCEPTED`),
  `RECOVER_REPLY_SELF_COORD_{VOTED,NOT_VOTED,RECOVERY}` (the `privileged-coord-wp` site),
  `RECOVER_AWAIT_REPLY_{WITNESSED,UNSTABLE_DEP,REJECT}`, `RECOVER_RELIES_ON_COORD_VOTE`; and
  `RECOVER_REPLY_WAIT_PRIVILEGED` now fires before the `privileged-skip-earlier-wait` fault check. Not instrumented:
  `LatestDeps` and `CommandsForKey` (pure or hot code, with no agent).
- **Quorum-intersection features** (`RunOutcome.quorumIntersections`): for each pair of transactions on a shared
  key, the size (0, 1, 2+) of the intersection of each recovery quorum of one with the fast votes of the other, and
  whether it contains the other's coordinator.
- **Liveness** (`-liveness-detects true`, opt-in): liveness failures other than exceeding CPU time count as
  detections (kind `liveness`). Findings, 2 trials x 150s per mode:
  - control configs: 0 `incomplete`/`idle`/`advances`/`steps` in ~1.5M runs; only `cpu` (about one per 150 CPU-s),
    which is the known harness stall (thousands of unstall decisions and millions of throttled polls after the
    client has its result; see "Known findings"). So `cpu` must stay inconclusive, and the rest can count.
  - `propagate-defines-at-zero` (activated ~1000 times per trial): no liveness symptom either, so it is probably
    harmless in our scope, not a liveness fault.
  - `replica-execution`: ~20-26 `idle`/`advances` failures per trial, with **0** activations of its fault; and
    `replica-execution-fixed` fails identically on the same genomes. So replica execution mode stalls in directed
    runs regardless of the fault: see item 7. Likewise `recover-await-unstable-dep` (TrackStable medium path):
    its `idle` failures recur identically with `track-stable-fixed`.

### 3. Recovery gates [implemented, opt-in `-recovery-gates P`; no measurable gain, not adopted]

A general mechanism for interleaving the recoveries of two transactions (motivated by `reaccept-keeps-max-conflicts`
and `recover-skips-unstable-dep`, which need it, but not specific to them). New gate events on another plan's
recovery (`RECOVERY_BEGUN`, and `RECOVERY_REDECIDED`: recoveries at two distinct ballots have decided, i.e. a
competing recovery re-proposed it), and new gated "phases": the start of the plan's first recovery (`RECOVERY`) or
of its competing recovery (`COMPETING_RECOVERY`), besides PreAccept/Accept/Commit. With `P > 0`, each plan gets a
recovery gate with probability `P` (drawn after every other gene, so other genes are unchanged), and gate mutations
draw one with probability `P`. With `P = 0` (the default) generation, mutation and behaviour are byte-identical to
before (Fingerprint unchanged).

### 4. Strategic choice of scope [decided at checkpoint 16: epochs first; see item 9]

Items 1-3 are done. The 1-key 2-transaction single-epoch scope now yields 1 of 6 `UNSEEN` faults, and general
mechanisms there (recovery gates) gave nothing measurable; the remaining `UNSEEN` faults each need a precise
3-event interleaving that random search rarely composes. So decide where to widen the simulation. The candidates:
- **Intra-node CommandStore interleaving** (`privileged-multi-key`, `replica-execution`), see below: a class of
  races the simulation cannot express at all. It needs a non-atomic fan-out (the *enqueue* on each store a choice
  for the director), not just yields between tasks.
- **Topology changes, several epochs** (and later pruning, journal compaction, restarts): 9 of the faults of
  `local/fixes-121126` are there (Open work, item 5), as is the case where `privileged-ignore-coord-deps` and its
  relatives can do harm.
- **3+ transactions and multi-key conflicts** in single-epoch runs: cheapest, but least likely to reach new classes.

#### Intra-node CommandStore interleaving (`privileged-multi-key`, `replica-execution`)

Not started; see checkpoint 13 for what the mechanism needs (a non-atomic fan-out, not just yields between tasks).
Before building it, as behaviour-preserving refactors:
- generalise the one-off yield in `DirectedSimulation.drainReady` (`Director.shouldYieldOnTimeout` +
  `LocalTimeout.yielded`) into a general "yield point" hook, with `false` by default;
- make progress-log scanning (`DirectedSimulation.collect`, `RecoverAwaitFanOut.hasQueuedHomeProgressLog`) one
  shared, incremental view.

### 5. The `UNSEEN` faults (of `local/fixes-121126`) [the evaluation set; no fault-specific steering]

The notes below (from checkpoint 14) describe what each fault needs to do harm. Under the rule of "Direction", act on
them only through general mechanisms judged on the whole group (as recovery gates, item 3, are), not steering for
one fault.

At checkpoint 14, none of these was detected in 3 trials of 120s, directed and guided (1 key, `-loop-seed 51`), except
`rejected-no-medium-path` (now `TUNED`). Each is activated, so the shapes they need are reached; what is missing is the
circumstance in which the fault does harm. Most promising first:
- `reaccept-keeps-max-conflicts` (975 directed / 2219 guided activations per 3 x 120s): harm needs a conflicting B
  with `A < B < T` to PreAccept at the re-accepted replicas *after* the second Accept (`A` the first recovery's
  executeAt, `T` the second's, e.g. from `BUMP_FAR` votes), and to reach a fast quorum of replicas whose
  maxConflicts were not raised past B. B then commits at B without being in T0's deps, though `B < T`. Not
  detected either with `-ops 1-3` or `-competing-recoveries 0.75` (3 x 60s). Needs steering: hold the later plan's
  PreAccept until a competing recovery of the earlier plan has re-accepted at a later executeAt, then aim it at
  the re-accepted replicas. A general form: gate a plan's PreAccept on another plan's *recovery* Accept (a new
  `Plan.Gate`).
- `recover-skips-unstable-dep` (37630 / 47313 activations): an earlier tE with t0 in its proposed deps, not yet
  stable, with executeAt after t0, is no longer awaited. Harm needs tE's final deps to lack t0, so needs tE to be
  ACCEPTED with a proposal that is later superseded: e.g. tE's interrupted recovery B1 proposes deps with t0 to one
  replica (the only one t0's recovery quorum consults about tE) and B2 then decides deps without t0. This is the
  competing-recovery shape with the roles of the plans exchanged (t0 recovers between tE's B1 and B2).
- `recover-coord-vote-wait-rf` (30 / 1785): needs a shard with a subset electorate where the recovering
  transaction's fast path is possible only with the later privileged coordinator's vote
  (`RecoveryCoordVoteElectorateTest`). Guided search reaches it 60x as often as directed; worth a longer guided run.
- `recover-await-unstable-dep` (5 / 10, with `TrackStable` pinned): RecoverAwait only consults UNSTABLE flags for
  a later `PrivilegedCoordinatorWithDeps` transaction T1 awaited via `awaitSupersedingCoord`, committed on the slow
  path with `~T0`. Rare because T1 must be privileged with deps, use `TrackStable` and find T0 only in the Accept
  round, while T0's recovery awaits it. Raising this needs steering of T0's recovery to start after T1 commits.
- `propagate-defines-at-zero` (810 / 1848): the home store reports the definition found without installing it.
  Thought likely to be a liveness symptom only (the definition arrives later by Apply); but checkpoint 15 found no
  liveness symptom either (item 2), so it is probably harmless in our scope.
- Probably undetectable in our scope:
  - `latest-deps-tie-keeps-left` and `latest-deps-drops-coord-deps` drop a `DepsFromCoordinator` entry's
    coordinatedDeps, like `privileged-ignore-coord-deps`, which checkpoint 12 proved cannot do harm in single
    epoch runs without restarts.
  - `ready-to-execute-skips-newest` (18881 activations in 3 x 30s): its first form only skips a blocking entry that
    is not a dependency, which (having witnessed us) executes after us anyway; its second form is a liveness delay.
- Out of scope (need topology changes, several epochs, pruning or journal compaction), so no FaultBench config:
  `RECOVER_REJECTS_FOR_NON_ELECTOR` (needs an electorate change between epochs: in one epoch a privileged
  coordinator is an elector), `INVALIDATE_REQUIRES_PROMISES`, `MAX_CONFLICT_EPOCH_MAJOR_MERGE`,
  `MAX_CONFLICT_IGNORES_NEWER_EPOCH`, `PERSIST_INSUFFICIENT_EPOCHS_IS_FINAL`, `RETIRED_DRAIN_IGNORES_EMPTY`,
  `VISIT_SKIPS_TRAILING_LOADING_PRUNED`, `PARTIAL_CLEANUP_TRUNCATES` and `PROPAGATE_THROWS_ON_RETRYABLE_COMMIT`.

### 6. Raise privileged-coord-wp's detection rate [ideas 1 and 2 done at checkpoint 15]

The fault is in one branch of `BeginRecovery`: a replica that is the privileged coordinator of a later
`PrivilegedCoordinatorWithDeps` transaction T0 replies to an earlier transaction T1's BeginRecovery. Where its own vote
was not a fast path vote, it must report T0 as a superseding rejection, and the fault skips this. It needs:
- T1 recovering, with TxnId before T0 (e.g. via `TxnIdOrder.INVERTED`);
- its BeginRecovery reaching T0's coordinator, which must be the sole member of T0's fast quorum in T1's recovery
  quorum (checkpoint 7);
- T0's coordinator's vote and deps in the right state.

Several independent genes must coincide, so this is rare: the narrow Fingerprint corpus activates the fault 0 times
in 200 runs. Measured on HEAD with 5 trials of 300s: **1/5 directed (214s), 1/5 guided (225s)**, i.e. roughly one detection
per 20 to 25 cpu-minutes. The directed reproducer `4677786086210785950` is now a known detection. Ideas, most
general first:
1. **Branch events at the fault's site.** The `SELF_COORD` and `SELF_COORD_RECOVERY` cases of `BeginRecovery`'s
   reply classification emit no branch event, so guided search gets no novelty reward for reaching them. Adding
   events there (as for the neighbouring cases) is protocol-general and cheap. It would also show, via FaultBench's
   "branches never taken", how often the shape occurs. Do the same audit for other faults' sites.
2. **Quorum-intersection features** in `RunOutcome`: for each pair of transactions on a shared key, the size of the
   intersection of one's recovery quorum with the other's fast quorum (0, 1, more), and whether it contains the
   other's coordinator. Singleton intersections are where WP-set and superseding-reject logic is fragile, so
   rewarding them generalises beyond this fault.
3. **Targeted recovery shaping.** When a stopped plan's recovery shares a key with a privileged plan with a later
   TxnId, `RecoveryShaping` could prefer that plan's coordinator, and avoid its other fast-quorum members. This is
   specific to this fault, so prefer 1 and 2 first.
4. Avoid using fault activation counts as a search reward. It would raise this benchmark's detection rates, but
   would no longer measure how well the strategy finds faults we do not know about.

### 7. Stalls in replica execution and TrackStable configs [resolved at checkpoints 16 and 17]

Resolved: both shapes below were harness stalls (isolation that never healed; polls throttled after their state
changed), now healed (see "Checkpoint 16"). The CPU-limit stall of genome `8447702668579918955/...` was a harness
stall too (a recovery's reply timeouts starved by thousands of awaited Waiting polls), resolved at checkpoint 17 by
fair timeouts after repeated stalls (see "Checkpoint 17"). The original analysis follows.


With `ReplicaExecution.ALL` (`replica-execution-fixed`, no fault), about one in 7000 directed runs stalls. Example
(`DirectedBurn -config replica-execution-fixed -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3
-genome 2286186921119139147`): op0 is invalidated, but its `Commit.Invalidate` never reaches replicas 4 and 5 (its
coordinator stopped); op1 is applied at 1-3, while 4 and 5 stay `PreApplied`, waiting on key `0#57116` (a
`CommandsForKey` wait, not a txnId wait); the simulation then has no choices but clock advances, i.e. no progress
log entry is offered that would resolve op0 at 4 and 5. Either a real liveness gap (a key-level wait whose blocker
gets no Waiting progress-log entry) or a dependence on mechanisms our scope omits (sync points, durability
scheduling; the clocked burn test draws `ReplicaExecution.ALL` too, with those running). Until resolved,
`replica-execution` cannot be judged by liveness, and both replica-execution configs are left out of ParallelBench's
default selection.

With TrackStable (`track-stable-fixed`, no fault), a stall of a different shape (`DirectedBurn -config
track-stable-fixed -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome
1533510235011434536/f66:4024233651326331604/f37:5428428376450752159/f131:-1695989601757604826`): op1 is invalidated
at every replica, but its client never hears: the client's node (op1's coordinator, `EXCLUDED_WITH_LEAKED`) stays
isolated, so its `CheckOnResult` cannot complete, and the client retries with growing backoff (idle clock advances).
That is a harness gap: **isolation never heals**. A likely fix for both shapes: once a stopped plan no longer needs
its isolation (e.g. its transaction is decided, or the simulation is otherwise idle), lift it, so that only genuine
liveness failures remain. That would also let liveness count as a detection everywhere (`-liveness-detects`), and
remove the idle stalls recovery gates introduce. It changes behaviour only in runs that would otherwise stall.

### 8. Deferred

#### Split `QuorumOverlap.MINIMAL_OVERLAP` [agreed; a behaviour change: measure with ParallelBench first]

`QuorumOverlap` is a **per-transaction gene** (`PlanGenes.quorumOverlap`). It is drawn uniformly from its 4 values
for each plan after the first, and mutated per plan. It relates a plan (T1) to its *previous conflicting* plan (T0,
the nearest earlier plan sharing a key), and is consulted when deciding:

| when | what | ANY | OVERLAPPING | MINIMAL_OVERLAP | DISJOINT |
|------|------|-----|-------------|-----------------|----------|
| before the run, choosing coordinators (`chooseCoordinator`) | T1's coordinator | any | any | ≠ T0's | ≠ T0's |
| on issuing T0's TxnId (`chooseVotes`) | T0's dissenting votes | any | any | avoid T1's coordinator | avoid T1's coordinator |
| on T0's first controlled message (`Quorums.preferred` for T0, cached per phase) | T0's quorum | any | any | **any** (avoided T1's coordinator until ckpt 9; required it at ckpt 12) | avoid T1's coordinator |
| on T1's first controlled message (`Quorums.preferred` for T1) | T1's quorum vs `replicasOf(T0)` (T0's coordinator, isolated replicas, recipients of its latest phase) | any | prefer inside | prefer outside | prefer outside, also avoiding T0's chosen voters |
| if T0 is issued after T1 (`Quorums.preferred`, `next` branch) | T0's quorum vs `replicasOf(T1)` | as the row above, by T1's value | | | |
| submitting T1 after T0 (`canSubmit`, `PREVIOUS_SUBMITTED`) | wait for a stopping T0's PreAccept quota | no | yes | yes | yes |

The coordinator concerned is **T1's** (the later plan's), in **T0's** (the earlier plan's) quorum. With
`MINIMAL_OVERLAP`, T0's votes are kept off T1's coordinator (row 2), but T0's quorum may now include it (row 3).
T1's coordinator then witnesses T0 by processing T1 locally, which is overlap that `MINIMAL_OVERLAP` is meant to
minimise. And the vote avoidance is then pointless: it keeps votes off a node T0's quorum may well use.

The three behaviours `MINIMAL_OVERLAP` has had each served detections:
- avoiding T1's coordinator: checkpoint 9's detections;
- no preference: checkpoint 10 onwards, including the current skip-wait detections; restoring avoidance on HEAD
  lost them (0/3, against 2/3 with no preference);
- including T1's coordinator: the privileged-ignore-coord-deps steering of checkpoint 12.

Proposal: separate the two concerns. `QuorumOverlap` would describe only T1's replicas relative to T0's, and a new
per-plan gene would set where T1's coordinator stands relative to T0's quorum and votes: `AVOID` / `ANY` / `INCLUDE`.
Search could then explore all three behaviours, and the vote avoidance would follow the new gene. This changes
genome generation (an extra draw, placed last as `competingRecoveries` was, so existing seeds keep their genomes
otherwise). So measure it with FaultBench over all configs against HEAD before adopting it. The lighter alternative
is to document `MINIMAL_OVERLAP` as it now behaves, and make `chooseVotes` stop avoiding T1's coordinator for it.


#### Smaller items [later]

- **Count `cpu` limits as potential liveness detections** (agreed at checkpoint 17; low priority). Since checkpoint
  17 the controls have no inconclusive runs of any kind (1-3 transactions, 1-2 keys, epoch changes), so a run
  exceeding its CPU budget (`ScenarioOptions.maxRunCpuSeconds`, 2s against ~1ms typical) is more likely a liveness
  symptom (churn, a recovery that never ends) than a harness stall. Under `-liveness-detects`, count kind `cpu` in
  `FaultBench.isLivenessFailure` (perhaps as its own detection kind, `liveness-cpu`, so that results stay
  comparable with earlier ones), and re-check the controls with ParallelBench first. A `cpu` detection in a control
  config is then either a harness stall to fix (as at checkpoint 17) or a genuine liveness issue.
- `RunFeatures.current` / `Coverage` are static: replace them with per-run branch listeners via `Cluster.Options`.
  This needs plumbing through `BurnTestBase.burn`, and a decision on whether clocked runs still count towards
  coverage.
- `BurnTestBase.protocolConfig` is static: pass it explicitly. This changes `BurnTestBase`, which the clocked burn
  test also uses.
- [discuss] `BurnTestBase` configures `ProtocolModifiers` in its static initialiser, which fails if another test
  already used them. This forces `DirectedBurnTest` into `accord.burn`. A fix belongs in main code (e.g. a test-only
  reset).
- Decided: a JVM runs one batch of trials at a time (`ProtocolModifiers.Faults` are global); for parallelism, launch
  several JVMs.


#### (Superseded by item 2) Liveness failures are inconclusive in FaultBench

`FaultBench.isBudgetExceeded` treats "Incomplete set of responses" and every `SimulationLimitExceeded` as
inconclusive, so a fault whose symptom is a liveness failure cannot be detected. This is possibly why
`replica-execution` is never detected. Decide whether some liveness failures should count as detections, e.g. if
`control` remains free of them.


### 9. Epoch changes: next steps [current]

- Measured at checkpoint 16 (see "Checkpoint 16 results"): clean, but no `EPOCH` fault detected. Keep
  `control-epochs` and `privileged-epochs-fixed` clean as epoch support grows.
- Triaged at checkpoint 17 (see there): two faults regrouped as `UNREACHABLE`; the situations of the other three
  (branch events `RECOVER_COORD_REJECT_NOT_ELECTOR`, `PERSIST_INSUFFICIENT_EPOCHS`, `MAX_CONFLICT_NEWER_EPOCH`)
  never occur with one random epoch change per run. `max-conflict-ignores-newer-epoch` needs two changes;
  `persist-insufficient-epochs-final` needs the order in which a leaving replica learns the epoch relative to a
  sync point's Apply; `recover-rejects-for-non-elector` needs an electorate change adding a later privileged
  coordinator.
- **Deliberately ordered topology sub-events** (proposed at checkpoint 17). A topology change is several
  events, each already a message the director delivers in random order (`burn.TopologyUpdates`, sent as
  `MessageTask`s): per node, learning the epoch (`TopologyNotify:<e>`, `reportTopology`); per node, bootstrapping
  gained ranges (its exclusive sync point, fetches, ready) and then announcing `onReadyToCoordinate`
  (`SyncComplete:<e>`, to every node); `EpochClosed:<e>` and `EpochRetired:<e>` (`onEpochClosed` / `onEpochRetired`).
  Rather than one trigger for the whole change, make each step a gene-ordered event, like plan gates (`Plan.Gate`)
  in both directions: hold a step (for a chosen node) until a plan event (e.g. a plan's phase sent, recovery begun),
  and gate a plan's phases or recoveries on a step (e.g. "after node X learns epoch 2", "before Y announces ready").
  Generic, and it supplies the orderings the remaining `EPOCH` faults need (a leaving replica learning the epoch
  before an Apply; a second change before a bootstrap's max conflict query; an electorate change between a
  privileged transaction and an earlier one's recovery). Prerequisite: identify the topology messages in the
  director (by `MessageTask` description) and expose events for them (as `E:epoch-change` is, for features).
- **Implemented (increment 1, checkpoint 17): `-epoch-orders P`** (`EpochChanges.Order`, `TopologySteps`). With
  probability P an epoch change carries 1-2 orders. An order relates a step at the nodes of a role to a plan's
  progress, holding whichever comes second:
  - steps: `LEARN` (the node receives `TopologyNotify:<e>` or a `FetchTopologyReply` of epoch e; read back from
    `node.topology().epoch()`) and `READY` (the node's `SyncComplete:<e>` reaching another node);
  - roles: `COORDINATOR` of a plan, and from the change itself (`EpochChanges.Change`) `LEAVING` / `JOINING`
    (ownership changes) or `FLIPPED` (the replicas whose elector status changes);
  - either "step at role after plan k's event" (`SUBMITTED`, `SETTLED`, `STOPPED`, `RECOVERY_BEGUN`,
    `RECOVERY_DECIDED`, `COMPLETE`), or "plan k's `SUBMIT` / first `RECOVERY` after step at role".
  Orders apply once the change is applied; held steps are released on stall like other holds. Step events
  (`N.<role>:learn`, `N.<role>:ready`, roles `T<k>coord`, `leaving`, `joining`, `flipped`) feed temporal features
  (only with orders enabled). Accessors for the topology messages: `MessageTask.description`,
  `BurnTestTopologyService.fetchedEpoch`. Without `-epoch-orders`, epoch-change runs are byte-identical (30 seeds'
  decision hashes); Fingerprint unchanged.
  - Observed: most runs end long before most nodes announce `READY` (often 0-2 of 5-9 nodes), so coordinators
    contact both epochs' quorums for most of a run, and `READY` holds matter mainly in long runs; `LEARN` is
    usually early.
  - Target compositions (from the regression tests): `recover-rejects-for-non-elector`
    (`RecoverExtraRejectElectorateTest`): an `ELECTORATE` change flipping a later plan's coordinator C to elector;
    the later plan's `SUBMIT` after C `LEARN`s (so its TxnId is of epoch 2 and privileged), C's `READY` pending;
    the earlier plan (epoch 1, fast path) recovering without C while one replica saw only the later plan.
    `persist-insufficient-epochs-final`: a sync point coordinated while epoch 2 is not yet synced (so contacting
    epoch 1's replicas) whose Apply reaches the `LEAVING` replica after it `LEARN`s epoch 2.
  - Next increments: steps of the joining node's bootstrap (its `GetMaxConflict`, sync point, fetches) as
    holdable steps; a second epoch change (for `max-conflict-ignores-newer-epoch`); orders between two steps.
- **Increment 2 (checkpoint 17): `SYNCED`, and becoming ready at all.** Tracing why no privileged epoch-2
  transaction ever had a coordinator newly added to the electorate (0 in ~8k runs, via the `EpochDiag` logger:
  `-Dlogback...` with `accord.test.impl.directed.EpochDiag` at INFO logs one line per epoch run: each plan's TxnId
  epoch, privilege, coordinator elector status before/after, orders and steps):
  - A coordinator chooses the privileged fast path only if it is an elector in every epoch it must contact
    (`ActiveEpochs.selectFastPath` walks back through epochs not yet `quorumReady`). So it needs the new epoch to
    be **quorum ready at the coordinator**: a third step, `SYNCED(n)` (n has heard `SyncComplete` from enough
    replicas; read from `ActiveEpoch.quorumReady()`), held by holding `SyncComplete` deliveries to n.
  - Orders holding a plan's submission were mostly vacuous: the plan was submitted before the change (which an
    earlier plan's progress triggers), when orders do not yet apply. Now a submission order also waits for the
    change if an earlier plan triggers it, and orders are normalised to be satisfiable (`Order.normalise`).
  - **Becoming ready never completed when waited for**: readiness needs a visibility sync point per command store
    (`CommandStore.readyToCoordinate` -> `durability().close(VisibilitySyncPoint)`), queued behind a durability
    cycle step whose exclusive sync point first waits for a stale TxnId (`ListAgent.awaitStaleId`), which the test
    agent schedules with `scheduler().selfRecurring`. A directed run advances its clock only for non-recurring work
    (`Choices.canAdvance`), so the wait never ends: in ordinary epoch runs too, the new epoch rarely becomes quorum
    ready (most runs end with 0-2 nodes ready), i.e. coordinators contact both epochs throughout and the new
    electorate never takes effect alone. Fix (only while a plan awaits a step, so other runs are byte-identical):
    the director may advance to recurring work due within a minute (`Decision.ADVANCE_TO_RECURRING`), and waits
    `STEP_STALL_DECISIONS` (2000) rather than 200 before unstalling. Readiness then completes (~1000 decisions).
    Open: whether ordinary epoch runs should also let readiness complete (a behaviour change for all epoch runs;
    it would make epoch 2 synced, and its electorate alone effective, in many more runs).
  - Result: privileged epoch-2 transactions coordinated by a node newly added to the electorate now occur (3 in
    ~5.5k runs of 60s, from 0); the remaining links of `recover-rejects-for-non-elector` (an earlier epoch-1
    transaction recovered without C, while a replica saw only C's) are for search to compose.
  - Advancing to recurring work must be bounded: the first version also advanced before the change was applied
    (where only plans' progress can help), and `advance()` runs consecutive recurring tasks (a once-a-second task
    ran the clock on for hours; every config failed with "Exceeded 200000 clock advances"). Now: only once the
    change is applied, one task per decision, at most `MAX_RECURRING_ADVANCES` (1000) per run.
  - **The poll throttle stalled bootstraps** (found from the one CPU-limit run with orders): `pollKey` is (src,
    dst, type, txnId), and a bootstrap's `GetMaxConflict` per range has no txnId, so all of a joining node's
    queries to one node shared a key and were throttled after 4 (`MAX_POLLS`), with only 8 throttle releases per
    run. Now only requests concerning a transaction are throttled. Fingerprint unchanged; **14 of 30 sampled epoch
    runs change** (all still pass), so checkpoint 16's epoch measurements ran with many bootstraps stalled.
  - Measured with `-epoch-orders 0.5` (`bench/epoch-orders2`, before the throttle fix; 4 trials x 120s x 2 modes):
    controls clean (one `cpu` limit, the throttle stall above); `EPOCH` 0/4 everywhere; the four epoch situations
    still 0. After the throttle fix (`bench/epoch-orders3`, same settings): controls **clean, with no inconclusive
    runs at all**; `EPOCH` 0/4 everywhere; the four epoch situations still 0 (~350k runs).
  - Assessment: the mechanism works (orders apply, readiness completes, the first link of the target composition
    now occurs), and the harness gaps it exposed (recurring waits, the throttle) were worth fixing, but random
    orders compose with the other genes too rarely to reach the situations within 120s trials. Next, in order of
    generality: (1) let readiness complete in ordinary epoch runs too (tried, reverted: see below); (2) longer
    guided trials with orders (the step events and `T<n>:epoch:2` features exist for it to reward); (3) quorum
    shaping of the steps, and the bootstrap steps (both below).
  - **(1) tried and reverted.** Advancing to recurring work in every epoch run while some node is not yet synced:
    readiness then completes in 86% of runs, but at 2.6x the cost per run (runs continue until the change completes,
    mostly after every plan has completed). Restricted to while some plan is incomplete: readiness completes at
    some node in 27% of runs against 24% on HEAD (same metric, `EpochDiag`, 60s each), 10% fewer runs/s, and 24 of 30
    sampled runs change. Readiness that completes by itself mostly does so after the plans; what matters is its
    timing relative to them, which orders (and quorum shaping) control. Not adopted.
- **Planned: quorum shaping of topology steps** (agreed after increment 2). Increments 1-2 decide *when* a step
  happens at the nodes of one role, not *through which quorum*: e.g. which replicas' `SyncComplete` make the new
  epoch quorum ready at a node is whichever arrive first. The protocol's epoch conditions are quorum conditions,
  so control them as plans' phases are controlled (`Quorums`: a quota, preferred/avoided replicas, the remainder
  delivered late), per step and per shard:
  - `READY`/`SYNCED`: for each recipient (or the recipients of a role), deliver announcements from a *minimal*
    quorum of the shard's new-epoch replicas first (just enough for `quorumReady`), chosen to include or exclude
    key nodes (each plan's coordinator, the leaving/joining/flipped replicas); hold the rest, and choose when they
    are delivered (at a plan event, after another step, or never within the run, i.e. until stall release);
  - `LEARN`: which nodes learn the epoch first (e.g. a minority including or excluding a coordinator, or just the
    replicas of one shard), the remainder at a chosen point, so that coordinators and replicas disagree about the
    current epoch for a controlled interval;
  - genes per change: per step, a shape (`MINIMAL`, `ONE_SHY` (one short of the condition, so it holds only once a
    chosen extra node arrives), `ANY`), an inclusion/exclusion per key role, and a release event for the remainder.
  This mirrors `Plan` shaping (shape, quorum overlap, release) and should give most of the control the epoch
  faults need: e.g. `recover-rejects-for-non-elector` wants epoch 2 quorum ready at C through replicas other than
  C (C's own announcement held), and `persist-insufficient-epochs-final` wants it *not* ready at a sync point's
  coordinator while the leaving replica has learned it.
- **Implemented (increment 3a): ready shapes, `-epoch-quorums P`** (`EpochChanges.ReadyShape`,
  `TopologySteps.holdsByShape`/`readyQuorum`). With probability P an epoch change carries one shape: the recipients
  (all nodes, or a role's), a size (`MINIMAL`: each key shard's slow quorum; `ONE_SHY`: one fewer), a role to
  include and one to exclude, and a release (plan k reaches an event). For each shaped recipient, the quorum is
  chosen per key shard: the recipient itself first (its own announcement is delivered directly, so counts once it is
  ready) unless excluded, then the included role's replicas, the others in seeded order, the excluded role's last;
  announcements from the shard's other replicas to it are held until the release (or a stall). E.g. `MINIMAL to
  coordinator(op1) excluding FLIPPED` with op1's coordinator the newly elected replica 2: epoch 2 becomes ready at 2
  through {3, 4, 5}, as `RecoverExtraRejectElectorateTest` requires. Without the option, epoch runs are
  byte-identical (30 seeds); Fingerprint unchanged.
  - Measured with `-epoch-orders 0.5 -epoch-quorums 0.5` (`bench/epoch-quorums`, 4 trials x 120s x 2 modes):
    controls clean, no inconclusive runs; `EPOCH` 0/4 everywhere; the epoch situations still 0.
  - Chain for `recover-rejects-for-non-elector` (`EpochDiag`, 60s, ~6k runs): privileged epoch-2 op1 coordinated by
    a newly elected node, with op0 (epoch 1) stopped and recovered: 2 runs; with op0's recovery receiving op1 as a
    superseding coordinator reject: 0. op0's recovery usually precedes op1's submission, which awaits readiness
    (~1000 decisions). Recovery gates wait only on another plan's recovery events; a general extension is to let
    them (and topology orders) also wait on a plan's original progress (`SETTLED`, `STOPPED`), so that an earlier
    plan's recovery can follow a later plan's partial PreAccept. Remaining replica-level links (which replicas saw
    which transaction, C outside the recovery quorum) are existing quorum shaping, for search to compose.
  - Not yet shaped: `LEARN` (which nodes learn the epoch first, and when the rest do).
  - **Recovery gates on original progress** (done): recovery gates now also draw `SETTLED` of another plan
    (`GateEvent.RECOVERY_GATES`), so an earlier plan's recovery can follow a later plan's partial PreAccept (only
    `-recovery-gates` runs change; Fingerprint and `KnownDetectionsTest` unchanged). With `-epoch-orders 0.5
    -epoch-quorums 0.5 -recovery-gates 0.3` (`EpochDiag`, 90s, ~13k runs): the chain reaches op0's recovery
    receiving the privileged epoch-2 op1 as a superseding coordinator reject once (genome
    `-2140901116499906399`), but `RECOVER_COORD_REJECT_NOT_ELECTOR` does not fire: op1's coordinator (the newly
    elected replica) was in op0's recovery quorum, and recovery infers rejects only from coordinators outside it.
    **Next missing link: a recovery-shaping gene relative to *another* plan's coordinator** (include or avoid the
    coordinator of a conflicting plan in a recovery's BeginRecovery quorum; general: the singleton intersections of
    checkpoint 15's quorum features, and `privileged-coord-wp`'s shape too).
- **Implemented (increment 3b): learn shapes, `-epoch-learns P`** (`EpochChanges.LearnShape`,
  `TopologySteps.holdsByLearnShape`): which nodes learn the new epoch first, a `MINORITY` (the key shard's
  `maxFailures`), a `QUORUM` (its slow quorum) or `ALL` but a role's nodes, including or excluding a role's nodes;
  `TopologyNotify` and topology fetch replies to the others are held until a plan event. The change's originator
  learns directly. Epoch runs without it byte-identical.
- **Implemented (increment 3c): second epoch changes and the bootstrap's max conflict step**, `-second-epoch P`.
  `EpochChanges.Genes#second`: a further change (own kind, trigger, seed; no orders or shapes), applied once the
  first is applied and its own trigger reached (`Scenario.maybeChangeEpoch`, event `E:epoch-change-2`). Step
  `MAX_CONFLICT` (hold only): a bootstrap's `GetMaxConflict` reaching any node, held until a plan event, or with
  `Order.untilLatest` (drawn only with `-second-epoch`) until every change has been attempted and the recipient has
  learned the latest epoch. Epoch runs without it byte-identical; Fingerprint unchanged.
  - **First epoch situation reached:** with `-epoch-orders 1 -second-epoch 1` (control-epochs, 60s, ~4.3k runs)
    `MAX_CONFLICT_NEWER_EPOCH` fires in 670 runs (more than the 477 with an explicit `untilLatest` order: the second
    change alone often suffices). With `-epoch-orders 0.5 -second-epoch 0.5`, `max-conflict-ignores-newer-epoch`
    activates ~4000 (directed) / ~2600 (guided) times per 90s trial (from 0), but is not detected (1 trial each);
    controls clean. Its harm: the bootstrap's max conflict (and so its sync point's bound) misses a conflict agreed
    by a quorum of the newer epoch only; detecting it needs a transaction of epoch 3 on the key, committed through
    replicas the bootstrap did not query, that the bootstrapped replica then misses (a stale read or missing
    dependency at the joining node): plans in the newest epoch, and perhaps an oracle for bootstrap read freshness.
- **All epoch mechanisms together** (`bench/epoch-all`: `-epoch-orders 0.5 -epoch-quorums 0.5 -epoch-learns 0.5
  -second-epoch 0.5 -recovery-gates 0.3`, 4 trials x 120s x 2 modes): controls clean of detections, one `cpu`
  limit in 1920 control CPU-s (to diagnose; `bench/epoch-all.out` has its genome); `EPOCH` 0/4 everywhere;
  `MAX_CONFLICT_NEWER_EPOCH` ~165k times, `max-conflict-ignores-newer-epoch` activated 30-40/s; the other epoch
  situations (`RECOVER_COORD_REJECT_NOT_ELECTOR`, `PERSIST_INSUFFICIENT_EPOCHS`, `INVALIDATE_SHARD_NOT_PROMISED`)
  still 0. Throughput ~200 runs/s directed, ~60 guided (vs ~300 / ~100 with epoch changes alone).
  - Next, most general first: (1) recovery shaping relative to another plan's coordinator (the missing link for
    `recover-rejects-for-non-elector`, above); (2) plans in the newest epoch and an oracle for what a bootstrapped
    replica serves (for `max-conflict-ignores-newer-epoch`'s harm); (3) the remaining bootstrap steps (below), for
    `persist-insufficient-epochs-final`; (4) adopt the epoch options as the epoch configs' defaults once measured.
- **Recovery shaping relative to another plan's coordinator** (done), `-recovery-coordinators P`
  (`Plan.OtherCoordinator`, `RecoveryShaping.shapeRelativeToOtherCoordinator`): a stopping plan's recovery may
  `INCLUDE` the conflicting plan's coordinator in its BeginRecovery quorum (hold the others while it is
  unanswered) or `AVOID` it (deliver to it only once every other replica has answered, so the quorum forms
  without it). Drawn last; byte-identical without it (Fingerprint, 30 epoch seeds). With all epoch options and
  `-recovery-coordinators 0.5` (`EpochDiag`, 120s, ~16k runs): the chain's first link in 9 runs, op0 receiving the
  reject in 1 (whose op0 drew `ANY`), `RECOVER_COORD_REJECT_NOT_ELECTOR` still 0. Each link now has a gene; the
  composition is for longer (guided) search.
- **Plans in the newest epoch** (done): with `-second-epoch`, an order `op k SUBMIT after LEARN of the latest epoch
  <role>` (`Order.untilLatest` with `stepFirst`) holds a plan until the role's nodes have learned the latest epoch,
  every change having been attempted (before the second change, only if an earlier plan triggers it). With
  `-epoch-orders 1 -second-epoch 1` (60s, ~4.3k runs): 103 plans of epoch 3, 19 runs with an epoch-3 plan and
  `MAX_CONFLICT_NEWER_EPOCH`. `max-conflict-ignores-newer-epoch` with `-ops 1-3` (1 trial x 120s per mode): ~5000
  activations, not detected; controls clean.
  - Oracles: what a bootstrapped replica serves is checked by `ReplicaAgreement.checkData` (each replica's list per
    key a prefix of the others': a write missed by the joining replica followed by later ones fails) and by the
    history verifier (a stale read served by it). Not checked: a replica missing only its latest writes (as a
    lagging replica legitimately may); a completeness check at quiescence would need to exempt isolated and
    lagging replicas (false-positive risk).
  - Why no harm yet: with one replica replaced per change, epochs 2 and 3 of the key shard share 4 of 5 replicas, so
    the bootstrap's max conflict quorum (3) and an epoch-3 transaction's quorum (3) avoid each other only if both
    use opposite pairs of the shared replicas. So the fault needs **quorum shaping of the max conflict query** (which
    replicas answer first), not only its timing: the next bootstrap step.
- **Max conflict shapes** (done), `-max-conflict-shapes P` (`EpochChanges.MaxConflictShape`,
  `TopologySteps.holdsByMaxConflictShape`): a bootstrap's `GetMaxConflict` reaches a slow quorum of the key shard's
  replicas first, including or excluding a role's, and optionally avoiding the replicas plan k's transaction reached
  (recomputed each decision); the rest after a plan event. Byte-identical without it. With `-ops 1-3 -epoch-orders 1
  -second-epoch 1 -max-conflict-shapes 1` (1 trial x 150s per mode): `max-conflict-ignores-newer-epoch` activated
  ~7300 / ~5000 times, not detected; controls clean. Not yet verified: whether any run composes the harmful case
  (an epoch-3 transaction on the key, agreed through replicas the query avoided, then missed by the joining
  replica in a way `checkData` or the verifier sees); an `EpochDiag` field for "bootstrap quorum disjoint from an
  epoch-3 plan's" would show it, and if it occurs undetected, an oracle is what is missing.
- **The harmful composition of `max-conflict-ignores-newer-epoch` now occurs, undetected.** `EpochDiag` reports, for
  each plan of epoch 3+, `bootstrapDisjoint` (its replicas disjoint from those that answered a bootstrap's max
  conflict query of the key before the shape's release). At first never (0 of 273): the query ran right after the
  first change, before any epoch-3 transaction existed, so avoiding a plan's replicas avoided nothing. Now a shape
  that avoids a plan holds the whole query until that plan has settled. Then (control-epochs, `-ops 1-3
  -epoch-orders 1 -second-epoch 1 -max-conflict-shapes 1`, 120s, ~6k runs): 9 disjoint, 7 of them also with
  `MAX_CONFLICT_NEWER_EPOCH`; all 7 genomes pass with the fault enabled. The fault's regression test
  (`MaxConflictNewEpochTest`) checks the value `CoordinateMaxConflict` returns, not downstream harm, and bootstrap
  appears to tolerate a too-low bound (the missed epoch-3 transaction falls after the sync point's bound, so the
  joining replica applies it itself). **Next: an oracle on the value**: the max conflict a query returns must be at
  least every conflict agreed (by any quorum of any epoch) before it started; needs a test hook on
  `CoordinateMaxConflict`'s result (as branch events are hooks), and the model's knowledge of agreed transactions.
- **Max conflict oracle** (done, `MaxConflictOracle`, on in every epoch-change run). A test hook
  (`Faults.onMaxConflict`: `onStart` when `CoordinateMaxConflict.maxConflict` begins, `onResult` where it decides,
  with the newest epoch any reply reported; a token links the two across `queryNewEpoch`) lets the oracle snapshot,
  when a query begins, for each scenario key in its scope and each epoch from the queried one on, the largest value
  a quorum of that epoch may have agreed: the slow-quorum-th largest max conflict among the key shard's replicas
  that know the epoch (read from their stores, `CommandStore.maxConflict`). The result must be at least the value
  of every epoch up to the newest reported (which the fixed protocol queries); compared epoch-major. Failure kind
  `max-conflict`.
  - No false positives: control-epochs and privileged-epochs-fixed (adopted options, `-ops 1-3`, 2 trials x 120s x
    2 modes) clean. The fault: 0/2 per mode. `EpochDiag` (`maxConflictChecks`, `queriesWithKey`): ~5.3k runs, the
    oracle checks a result in 1947, 386 of them with `MAX_CONFLICT_NEWER_EPOCH`, no violation.
  - Why the earlier "harmful" runs (`bootstrapDisjoint`) are not: the shape held the query's messages in flight,
    but the query *began* (bootstrap started) before the epoch-3 transaction existed, so the contract (cover what
    was agreed before it began) does not include it; the oracle correctly passes them.
  - The harmful composition: the joining node starts bootstrapping (learns epoch 2) only after an epoch-3
    transaction is agreed by a quorum the bootstrap will not query, but before it learns epoch 3 (else it
    bootstraps epoch 3). New step `LEARN_NEXT` (learning the second change's epoch, holdable and awaitable as
    `LEARN`) makes it expressible: orders `LEARN JOINING after op k SETTLED` and `LEARN_NEXT JOINING after op k
    COMPLETE` (k an epoch-3 plan), plus a max conflict shape avoiding op k's replicas. Not yet observed; the next
    lever is longer guided runs (the step events reward these orders), or measuring how often each order occurs.
- **N changes, and a per-query diagnostic** (done, after review). (a) The max conflict hook has one origin,
  `Bootstrap.withMaxConflict` (every bootstrap reason, and its retries), but many concurrent queries (per command
  store gaining ranges, per node, per change) and `queryNewEpoch` continuations. The oracle matches each result to
  its own start by the token, so is unaffected; but the earlier `bootstrapDisjoint` diagnostic (in `TopologySteps`)
  mixed occurrences (a per-recipient map of request ids overwritten by later queries, replies matched by request id
  across senders, answers unioned across queries), so overstated the composition. Now the hook also reports each
  reply (`onReply`), the oracle records per query its start, epoch and answering replicas
  (`MaxConflictOracle.Query`), and `EpochDiag` reports, per plan of epoch 3+, `olderQueryAfter` (some query of an
  older epoch began after the plan was first sent) and `bootstrapDisjoint` (such a query decided from replicas
  disjoint from the plan's). (b) Changes are first-class: `EpochSteps` holds one `TopologySteps` per change (the
  first, and `Genes#second`, now a full change with its own orders and shapes, drawn only with `-second-epoch`);
  orders of a later change may name an earlier change's roles (`Order.roleChange`); step events of the second
  change are prefixed `N2.`; `LEARN_NEXT` is retired (it is the second change's `LEARN`). Runs without these options
  byte-identical (Fingerprint, 30 epoch seeds).
  - Measured (`-ops 1-3 -epoch-orders 1 -second-epoch 1 -max-conflict-shapes 1`, 180s directed, ~7.3k runs): 672
    plans of epoch 3; `olderQueryAfter` 2; `bootstrapDisjoint` 0; the oracle checks results in ~1/3 of runs, no
    violation. So the bottleneck is the timing link: an epoch-2 bootstrap must begin after an epoch-3 transaction,
    which needs three orders to coincide (change 1 holding the joining replica's `LEARN`; change 2 holding its own
    `LEARN` there, via `roleChange`; change 2 holding an epoch-3 plan's submission until its coordinator learns the
    epoch). Each is expressible; random generation rarely combines them. Next: longer guided runs (with features
    for `olderQueryAfter`-like progress), or a change trigger that is itself a step (e.g. "the second change applies
    once the first's joining replica has learned nothing yet"), which would make the shape one gene, not three.
- **`persist-insufficient-epochs-final`: probably outside our scope.** Sync point Applies reach the leaving replica
  after it has learned the new epoch in ~17% of epoch runs (often 10-18 per run; `EpochDiag`'s "sync applies to
  leaving before/after learning"), yet `PERSIST_INSUFFICIENT_EPOCHS` never fires: each carries sufficient epochs.
  `Commit.insufficientEpoch` needs a `RedundantBefore` bound with an `endEpoch` that is not locally retired or
  unready, and the fault's regression test (`PersistInsufficientEpochsTest`) scripts the replica's
  `InsufficientEpochs` reply rather than producing it. Likely needs epoch retirement or truncation; to confirm by
  analysis before building sync point steps for it (then move it to `UNREACHABLE`).
- **Adopted (checkpoint 17):** the epoch configs (`control-epochs`, `privileged-epochs-fixed` and the `EPOCH` group)
  now carry `-epoch-orders 0.5 -epoch-quorums 0.5 -epoch-learns 0.5 -second-epoch 0.5 -max-conflict-shapes 0.5
  -recovery-coordinators 0.3` besides `-epoch-changes 0.5`: they raise reach (`MAX_CONFLICT_NEWER_EPOCH` from 0 to
  ~165k per run of the group, the harmful max conflict composition from 0) with controls clean, at ~1/3 lower
  throughput. Non-epoch configs and Fingerprint are unaffected. Baseline with them (`bench/epoch-adopted`, 4
  trials x 120s x 2 modes, `-liveness-detects true`): controls clean with no inconclusive runs; `EPOCH` 0/4
  everywhere; `MAX_CONFLICT_NEWER_EPOCH` ~180k, `max-conflict-ignores-newer-epoch` activated 25-45/s; ~200 runs/s
  directed, ~60 guided.
- **Remaining bootstrap steps** (planned), in order: (2) the bootstrap's exclusive sync point (its coordination shaped like a plan's phases, its
  Apply reaching the leaving replica after it learned the epoch, for `persist-insufficient-epochs-final`);
  (3) its data fetch and readiness. Make the joining node's bootstrap holdable and shapeable as steps:
  its max conflict query (`CoordinateMaxConflict` / `GetMaxConflict`: which replicas of which epochs answer, and
  when), its exclusive sync point (`CoordinateSyncPoint` phases, shaped like a plan's), its data fetch, and its
  readiness (`READY` of the joining node). Orders then relate them to plans and to other steps (e.g. a second epoch
  change learned by a replica before the bootstrap's max conflict query reaches it, for
  `max-conflict-ignores-newer-epoch`; the leaving replica learning the epoch before the bootstrap sync point's
  Apply reaches it, for `persist-insufficient-epochs-final`). Needs a second epoch change per run, and orders
  between two steps.
- Reachability of the `EPOCH` faults (activations per 120s, before detection): `max-conflict-epoch-major-merge`
  ~250 (sync point max conflicts merged across epochs); the others 0. `recover-rejects-for-non-elector` needs a
  later privileged-with-deps transaction whose coordinator is an elector in epoch 2 but not epoch 1 (an
  `ELECTORATE` change *adding* that coordinator, which the coordinator bias makes possible but rare), and an earlier
  epoch-1 transaction recovering without that coordinator in its quorum. General ways to raise this: more than one
  epoch change; ordered sub-events (above); and quorum-intersection features per epoch.
- Not yet steered: plans' quorums are shaped in the TxnId's epoch only (`Plan.shards`); replicas of a later epoch
  receive the phase once the quota is met (or not at all, if the coordinator stops). Shaping per epoch is the
  natural extension once measurements show epochs are worth it.
- Later: several epoch changes per run; nodes joining or leaving the cluster (not just a shard); epoch retirement
  (`retired-drain-ignores-empty`); restarts.

## Architecture (implemented)

### Code layout

All directed logic lives in the test package `accord.test.impl.directed` (`accord-core/src/test/java/accord/test/impl/directed`):

| layer                 | classes                                                                                                  |
|-----------------------|----------------------------------------------------------------------------------------------------------|
| simulation            | `DirectedSimulation` (+ `Director`, `Perturber`, `Choices`, `Decision`), `Choice`, `DirectedNetwork`, `DirectedTimeouts`, `DirectedUniqueTimes`, `DirectedCluster` (implements `Cluster.Directed`), `BenignDirector`, `Perturbations`, `Flips`, `Reservoir` |
| epochs                | `EpochChanges` (genes, triggers, and the next topology of an electorate or ownership change) |
| model and oracles     | `ProtocolModel`, `Oracle` (+ `OracleStats`), `ChosenValues`, `ReplicaAgreement`, `LocalCommands` (inspect command stores), `DiscardedDeps`, `SimulationLimitExceeded` |
| scenarios             | `Scenario` (the director: when to submit/hold/drop/fail, which node recovers, unstalling; extends `ScenarioState`, its state and shared queries), steering concerns `RecoveryShaping`, `LateFastPath`, `RecoverAwaitFanOut`, `MultiShardWaiting`, `Plan` (per-txn configuration, enums, progress and its state machine), `Quorums` (which replicas a controlled phase reaches), `Recoveries` (active recoveries, and when recovery is due), `ScenarioOptions` (`-keys -ops -rf -electorates -votes -gates -single-recovery -max-run-seconds`; carried by each `Genome`) |
| run summaries         | `RunReport` (a run's outcome, decision hashes and categories), `RunOutcome` (signature + outcome/temporal features), `RunFeatures` (branches per run), `Coverage` (branch/path totals across runs), `AbstractStates` (per-step state hashes for graph search) |
| search and tools      | `Genome`, `Search` (random/explore strategies), `FeatureCounts`, `GuidedSearch`, `GraphSearch`, `DirectedBurn` (runner + `main`), `FaultBench` (+ `-worker` mode), `ParallelBench` (parallel trials, estimates and comparisons), `Fingerprint` (behaviour-preservation check), `KnownDetections` (current reproducers) |
| tests                 | `DirectedHarnessTest` (no simulations); `ProtocolModelTest` (`PhaseState` queries); `KnownDetectionsTest` (runs `KnownDetections` in a forked JVM); `accord.burn.DirectedBurnTest` (`testOne`, `testReproducible`) |

Outside the package: `Cluster.Options`/`Cluster.Directed` (hooks through which `Cluster` delegates messaging, timeouts,
unique times and its event loop; `Cluster` has no compile-time dependency on the directed package),
`TestProgressLogs(node, frozenTimers)`, `ListAgent.testBranchEvents`/`testCoordinatorEvents` (installed by `Coverage`),
`ListRequest.isCheckOnResult`, `BurnTestBase.ProtocolConfig`/`Workload`, and the JUnit entry point
`accord.burn.DirectedBurnTest` (kept beside `BurnTest` so that `BurnTestBase` configures `ProtocolModifiers` before
other tests in the same JVM use it). Decision descriptions omit lambda/identity hashes, so the `Decisions: N (hash H)`
line logged per run is reproducible across JVMs (useful for checking a refactor preserves behaviour).

### Components

- `DirectedSimulation`: a `Director` chooses each protocol event (message deliver/drop/fail, reply timeout/slow,
  local timeout, progress log entry); local work drains to quiescence between decisions; the clock is frozen except
  to run timed background work. Deterministic per seed.
- `DirectedNetwork`/`DirectedMessageSink`: unordered point-to-point buffers; `DirectedTimeouts`; `DirectedUniqueTimes`
  (policy-controlled TxnId/executeAt/Ballot issuance, validated against `UniqueTimeService` guarantees).
- Progress log stubbed: entries run only when chosen (`DefaultProgressLog.nowMicros()`/`unsafeRunNow`).
- `ProtocolModel`: (TxnId, Ballot, Phase) state from packet inspection only.
- `Scenario`: per-transaction `Plan`s, steering the original coordinator's phases to minimal / one-shy quorums,
  stopping coordinators (optionally leaking part of the next phase), and initiating recovery deliberately.
- `Perturbations` + `DirectedBurn -explore`: replay a seed with decisions overridden by a different category.
- `ReplicaAgreement`: periodic scan for replica agreement (executeAt/invalidation, transitively complete stable deps,
  data prefix consistency).
- `FaultBench`: TTD per (configuration, search mode), all in one JVM; `ProtocolModifiers.Faults` switchable at runtime.
- Narrow mode (`-keys K -ops A-B`): restrict scenario size (random draws unchanged, then overridden).
- Vote control (`-votes P`, `Plan.Vote`): choose replicas' votes in the original PreAccept round (ACCEPT, BUMP just
  above txnId, BUMP_FAR beyond later TxnIds, REJECT as expired) by raising their MaxConflicts
  (`DelayedCommandStore.unsafeInjectMaxConflict`); legitimate since MaxConflicts may exceed a TxnId with no conflict
  (e.g. after pruning). Makes slow paths common without constructing conflicting transactions.
- `ChosenValues` oracle: from the votes replicas *sent* (whether or not delivered), plus each coordinator's local vote
  (read from its command store), detects a decision inconsistent with a value that may already have been chosen: fast
  quorum of fast votes at ballot 0 (coordinator not having proposed otherwise; for privileged coordinators, only if the
  coordinator never promised a recovery ballot), or a slow quorum of Accept/NotAccept oks at any ballot. Catches unsafe
  recoveries even when the stopped coordinator never acted, so harm need not become visible to clients/replicas.
- Gates (`-gates P`, `Plan.Gate`): hold a plan's ACCEPT or COMMIT phase until another plan is SETTLED /
  RECOVERY_DECIDED / COMPLETE, to interleave the phases of conflicting transactions deliberately.
- Small electorates (`-electorates P`): per shard, shrink the fast path electorate to a random subset (>= recovery quorum).
- Outcome signatures (`-Daccord.directed.signatures=<file>`): an abstract per-run description (per txn: votes, ballot-0
  phases sent, fast-chosen, recoveries, decision; per pair: order of txnIds/executeAts, deps) to measure diversity.
- `Genome`: an explicit, mutable description of a run (topology/cluster seed, director seed, per-plan genes incl. votes
  by replica position, gates, coordinator, lagging replicas, flips), with deterministic structural mutations and
  decision flips; reproducible from its lineage (`-genome "<seed>/m<seed>/f<call>:<seed>"`, with the same
  `-keys/-ops/-votes/-gates/-electorates` options). `-s <seed>` now means `Genome.random(seed)`.
- `BranchEventListener` (`Agent.branchEvents()`, NOOP by default): protocol decisions of interest (replica PreAccept
  votes; Accept round outcome; BeginRecovery reply classifications; Recover.recover outcomes). `RunFeatures` attributes
  them to transactions (T0/T1) with the decision at which each first fired; `Coverage` totals them for coverage
  reporting (FaultBench prints branches taken / never taken).
- `GuidedSearch` (`-modes guided`): coverage-guided search over genomes. Features per run: outcome features per txn and
  per pair, branch features, temporal features (`<a < b`: the relative order of the first occurrence of events of
  different transactions, i.e. phases sent by coordinator/recovery and branches), and all pairwise conjunctions of
  non-temporal features. Runs with any unseen feature join the corpus; parents chosen by tournament on rarest feature
  (discounted by times picked); 20% fresh genomes, else 40% decision flips (half placed shortly before the parent's
  rarest feature first fired) / 60% structural mutations. FaultBench reports feature discovery over time for every
  directed mode, for comparison.
- (The `-focus instability` experiment was removed; its hypothesis was refuted, see below.)

## Results so far

60 CPU-second trials (2 per mode unless noted); "directed" = one run per seed, "explore" = baseline + perturbed replays.

| config                 | clocked (150-180s) | directed (ckpt 3) | explore (ckpt 3) | directed (ckpt 4) | explore (ckpt 4) |
|------------------------|--------------------|-------------------|------------------|-------------------|------------------|
| control (no faults)    | 0/1                | 0/4               | 0/2              | 0/6               | 0/2              |
| instability            | 0/1                | 0/4               | 0/4              | 0/4               | 0/4              |
| discard-preaccept-deps | 0/1                | 1/4 (46s)         | 0/4              | 0/6               | 0/2              |
| medium-path-quorum     | 0/1                | 0/4               | 0/4              | 0/4               | 0/2              |
| privileged-multi-key   | 0/1                | 0/4               | 0/4              | 0/2               | 0/2              |
| replica-execution      | 0/1                | 0/2               | 0/2              | 0/2               | 0/2              |

(The clocked burn test does not yet run `ReplicaAgreement`.)

### Narrow (1 key, 1-2 txns) results

CPU-seconds per trial; "chosen" = with the `ChosenValues` oracle; "all" = votes 0.5, gates 0.3, electorates 0.7.

| config                 | votes 0.7 (1200s) | votes+chosen (120s) | focus instability (120s) | all (600s)                       |
|------------------------|-------------------|---------------------|--------------------------|----------------------------------|
| control                | 0/1               | 0/2                 | 0/3                      | 0/2 (2.7M runs)                  |
| instability            | 0/1               | 0/2                 | 0/3                      | 0/1                              |
| discard-preaccept-deps | 0/1               | 0/2                 | -                        | **4/4 (435s, 4.5s, 138s, 128s)** |
| medium-path-quorum     | 0/1               | 0/2                 | 0/3                      | 0/1                              |
| replica-execution      | 0/1               | -                   | -                        | 0/2 (5 runs over budget)         |

- 20 CPU-minutes per config (~2M runs each, ~1.9k runs/s), votes 0.7, original oracles: **0/1 for every fault**
  (TXN_INSTABILITY activated 298k times, PRIVILEGED_FAST_QUORUM_MEDIUM_PATH 970k).
- With `ChosenValues` (and gates): still 0 detections; control and medium-path-quorum-fixed clean across ~10^6 chosen
  values checked. (An initial version falsely flagged privileged txns recovered by their own coordinator; fixed.)
- Diversity: ~25k-75k distinct signatures per 100k-380k runs, but dominated by simple outcomes; the key precondition
  for recovery bugs, *a coordinator stopped right after a fast quorum of votes was cast*, occurs in ~0.1% of runs, and
  combined with a second conflicting transaction executing after it in ~1e-5 (by generator probabilities: stop x
  PRE_ACCEPT x FAST target x MINIMAL x no leak ~ 0.7% per plan, and votes at 0.7 frequently destroy the fast path).
- Hypothesis tested and refuted (`-focus instability`): T0 slow-pathed past t1 and accepted but not committed, T1
  fast-chosen with stopped coordinator, T1 recovered while T0 uncommitted. The state is now reached in ~1% of runs, but
  recovery correctly *waits* for T0 (BeginRecovery `simpleWait`, NOT_ELIGIBLE/ACCEPTED) rather than rejecting, under
  both control and instability. So skipping stabilisation is harmless in this state; the harmful state is elsewhere.
- Analysis (corrected by the detection below): quorum intersection of *votes* does not protect discard-preaccept-deps,
  because a recovery may decide executeAt = txnId (fast path not ruled out) via its own Accept round, which replicas
  never refuse on account of conflicts. So a dependency known only from PreAccept may execute earlier than the
  transaction that discarded it, with just two transactions on one key.
- **Detected** discard-preaccept-deps (1 key, 2 txns; votes 0.5, gates 0.3, electorates 0.7; first trial 435s cpu,
  905k runs; `-s 3848480917177976140`): rf=3 {1,3,4}; T0 (W, non-replica coordinator 2) PreAccepted only at 4, stopped;
  T1 (R) PreAccepted at 4 (deps {T0}, vote BUMP, i.e. *requires vote control*) and 3 (no deps), Accept at {1,3} (no
  deps; medium path denied), so T0 is discarded; T0 recovered by 4 at executeAt t0 (T1's *proposed* deps witness
  T0, so no rejection); T1's Commit held by a random gate until T0's recovery decided (*requires gating*: otherwise
  recovery sees T1 committed without T0 and invalidates T0); T1 executes at 4 without waiting for T0 at 1.

### Guided search (first results)

discard-preaccept-deps, 1 key, 1-2 txns, votes 0.5, gates 0.3, electorates 0.7, 300s per trial, loop seeds 30-34
(after the RNG fix below): directed 2/5 (84s, 207s), guided 2/5 (47s, 53s). Guided discovers ~20% more features
(~2200 base / ~7850 total vs ~1845 / ~6240) and takes rare recovery branches 10-40x more often, but its throughput
varies widely (330-1100 runs/s): rarity-driven selection drifts towards expensive runs (e.g. recovery churn).

With a 2s per-run cap (was 30s; typical runs ~1ms) and cost-aware selection (`-cost-aware true`: score divided by
entry cost relative to the mean), guided throughput is stable (~1.4k runs/s) and coverage highest (~8100 features),
but discard-preaccept-deps was detected 0/5 (directed 2/5, unchanged): its reproductions are themselves expensive
(forced releases, recovery), so penalising cost steers away from them. Cost-awareness is therefore off by default.

Assessment so far: feature novelty raises coverage, but is not yet demonstrably aligned with this fault; and with
detection rates of ~1 per 200-400 cpu-s, 5 trials per mode cannot distinguish strategies. Next:
 - evaluation with enough trials (e.g. 20 x 300s per mode), or a cheaper proxy (e.g. harmful discards per cpu-s);
 - AFL-style hit-count buckets per feature (log2) rather than binary novelty, and conjunctions involving temporal
   features (the discard reproduction depends on T0's recovery deciding before T1's Commit);
 - state-keyed trace branching (abstract model state at each decision), as planned.

### Pitfalls found

- The fast path electorate was always the whole shard (`TopologyUtils.topology`), so small-electorate quorum
  intersections (e.g. those exercised by `BeginRecoveryCoordinatorVoteTest`) were unreachable.
- Gates can deadlock with SubmitAfter (e.g. T1 submits after T0 SETTLED, T0 uncontrolled settles at COMMIT, T0's COMMIT
  gated on T1): only resolved by forced releases on stall. Random gate generation should avoid such cycles.
- Explore mode has no per-run budget: a live-locked replay ran for 2 hours ("No progress in 300000 millis"). Directed
  mode too: a replica-execution run spun for >16 cpu-minutes in `Scenario.decide` (O(in-flight) per decision with a
  growing message set). Added `ScenarioOptions.maxRunCpuSeconds` (now 2s; reported separately, not as a detection).
- Directed replica-execution runs (5 of ~1M) churn in recovery: one txn sees ~170 BeginRecovery/Accept rounds from
  competing recoverers, and replicas accumulate ~10k Await/CheckStatus polls. Possibly a harness artefact (unstall
  repeatedly runs progress logs, with no backoff), possibly a liveness issue; to investigate (`-s -6300408668524916310`).
- The model recorded reply contents only on delivery, so the votes of stopped coordinators were invisible.
- **Correlated RNG seeding**: `java.util.Random`s seeded with consecutive `nextLong()`s of another produce correlated
  initial outputs. After the `Genome` refactor (base and director seeds consecutive, each used from its first output),
  harmful discards for discard-preaccept-deps went from ~1 per 200 cpu-s to 0 in ~2500 cpu-s, despite outcome
  distributions looking unchanged; bisected (main-code hooks, vote encoding, coordinator and lagging selection all
  ruled out; merely shifting the director's stream by a few draws restored it), fixed by mixing derived seeds
  (SplitMix64, `Genome.mix`). `DefaultRandom.fork()` and `WrappedRandomSource.fork()` had the same weakness, and
  now also mix (`RandomSource.mixSeed`), which changes the behaviour of every seed using them.
- High vote-bump probability suppresses fast paths of later transactions (the bumped executeAt enters MaxConflicts).

### Diagnostics

- **Faults activate frequently** (counted in the fault branches): per 20 CPU-seconds, TXN_INSTABILITY ~1300,
  TXN_DISCARD_PREACCEPT_DEPS ~500, PRIVILEGED_FAST_QUORUM_MEDIUM_PATH (medium path executed with fewer accepts than the
  unoptimised fast quorum) ~1400. So the gap is in reaching *harmful* states, not the faulty code.
- **discard-preaccept-deps is harmless in the states we generate**: every discarded dependency that executes earlier
  is still a transitive dependency (via a later conflicting transaction in the Accept round's deps). With the
  `ReplicaAgreement` ground-truth check now conclusive in every case (0 inconclusive), we know this precisely.
  The fault needs *sparse conflicts*: the discarded dependency must be the only route to an earlier conflict.
- The fast quorum medium path pre-empts nearly all slow path Accept rounds unless denied.

## Strategy and next steps

### Intended reproduction of TXN_INSTABILITY (2 txns, 1 key, odd rf >= 5)

With `txnInstability`, a slow-path coordinator skips `StabiliseTxn` (`CommitSlowPath`) and goes straight to
`ExecuteTxn` (`StableSlowPath`), which sends `partialDeps = null` to replicas that already have `DepsProposed` from the
Accept round, upgrading their proposed deps to stable in place. If the coordinator sends only one `StableSlowPath` (or
Read) to a single replica R (e.g. its own local delivery) and both the coordinator and R then become isolated, then:
 - Only R has T0 `Stable`; the remaining replicas of T0's Accept quorum have only `AcceptedSlow` (proposed deps, not
   stable).
 - A second transaction T1 with `t1 < executeAt(T0)` reaches a minority of replicas *disjoint* from T0's remaining
   Accept replicas before its coordinator fails, so that T1's recovery cannot rule out the fast path and proposes `t1`,
   while T0's recovery (or T1's Accept/Commit) witnesses the other: R has T0 `Stable` (perhaps already executed)
   without T1 in its stable deps, whereas the recovered T0 commits with T1 in its stable deps (or T1 executes before
   `executeAt(T0)` while R already executed T0 without T1).
This requires: (a) isolating/crashing any replica that receives a Commit/Stable/Read before a stopped coordinator halts
(currently only the coordinator itself is excluded); (b) choosing the relationship between two transactions'
quorums/minorities jointly (e.g. disjoint); (c) choosing relative `(txnId, executeAt)` orderings explicitly, including
`txnId` inversions (`t1 < t0` with T1 submitted after T0); and (d) odd `rf >= 5`, so that a slow quorum minus one
isolated replica and a disjoint minority both fit with a recovery quorum still available.

### Checkpoint 7 results (1 key, 1-2 txns, odd rf in {5, 7}, single recovery, joint quorums/orderings, node isolation)

90 CPU-second trials (3 per mode, `-loop-seed 51`, `-keys 1 -ops 1-2 -votes 0.5 -gates 0.3 -electorates 0.7`):

| config                   | directed (3 x 90s)            | guided (3 x 90s)             | graph (3 x 90s, coarse state) |
|--------------------------|-------------------------------|------------------------------|-------------------------------|
| control (no faults)      | **0/3** (clean)               | **0/3** (clean)              | **0/3** (clean)               |
| medium-path-quorum-fixed | **0/3** (clean)               | **0/3** (clean)              | **0/3** (clean)               |
| instability              | **3/3** (15.9s, 64.0s, 6.1s)  | **3/3** (13.6s, 3.3s, 11.2s) | **2/3** (49.2s, >90s, 25.3s)  |
| medium-path-quorum       | **1/3** (71.8s)               | **1/3** (7.1s)               | **2/3** (12.0s, >90s, 44.0s)  |
| privileged-coord-wp      | **1/3** (54.6s)               | 0/3                          | 0/3                           |
| discard-preaccept-deps   | **1/3** (61.9s)               | 0/3                          | **1/3** (36.0s; 7.7s fine)    |

Why all four protocol faults (`instability`, `medium-path-quorum`, `privileged-coord-wp`, `discard-preaccept-deps`) are
now detected in 1-2 transaction scenarios on a single key:
1. **Cluster-wide node isolation (`isolatedNodes`, `EXCLUDED_WITH_LEAKED`)**: previously `plan.isExcluded` only dropped
   messages for `plan.txnId` itself, so a coordinator that became isolated after applying `T0` locally via `LocalExecute`
   continued to reply to `BeginRecovery(T1)` with `supersedingRejects = true`! Isolating the coordinator (and any leaked
   replica, bounded so `lagging + isolatedNodes <= maxFailures`, and failing RPCs to isolated nodes immediately) hides
   the isolated node's `Stable`/`Applied` record from `T1`'s recovery.
2. **Stopping after `LocalExecute` (`Scenario.onClientReply`) & shaping `ACCEPT` before `COMMIT`**: when `LocalExecute`
   completes on the coordinator, `PersistTxn` immediately invokes the client callback inside `drainReady()`, before any
   outgoing `Commit`/`Apply` network messages are inspected; `onClientReply` previously marked the plan `COMPLETE`,
   bypassing isolation and recovery. In addition, plans controlling `Phase.COMMIT` now also shape `Phase.ACCEPT` to a
   minimal quorum according to `plan.target`, leaving a disjoint minority of replicas untouched by `Accept`.
3. **Minimal suspect minority (`Shape.SINGLE` in `PRE_ACCEPT`) & `RecoveryShape.MAXIMAL_KNOWLEDGE`**: in `PRE_ACCEPT`,
   `Shape.SINGLE` now targets the exact minimum fast-path votes needed in a recovery quorum to suspect the fast path
   (which for odd `rf` with full electorate equals `maxFailures = rf - slowQuorumSize`, the exact size of a disjoint
   minority), and `RecoveryShape.MAXIMAL_KNOWLEDGE` delivers `BeginRecovery` to those knowledgeable replicas first so
   recovery suspects the fast path (`Unknown`) rather than rejecting it.
4. **Keeping `T0`'s injected `Vote`s inside `T0`'s quorum**: biasing `VoteGenes` to 1-2 replicas (usually including the
   coordinator, which also forces privileged coordinators off the `PreAccept` fast path) and preferring those replicas in
   `T0`'s quorum prevents `T0`'s `BUMP_FAR` from polluting `MaxConflicts` on the disjoint replicas used by `T1`.
5. **Detection of `privileged-coord-wp` (`PRIVILEGED_COORD_RECOVERY_WP`, cf. `5a0daa9b`)**: with
   `TxnIdOrder.INVERTED` and `Phase.PRE_ACCEPT` gates, the fuzzer found `-s 7573132820012072816` in 54s, where an
   earlier unoptimised transaction `T1` (`t = 90`, 2 fast votes on `{3, 5}`) is recovered by `{2, 3, 5}` while `node 2`
   is the privileged coordinator of a later transaction `T0` (`t = 100`, fast quorum `{1, 2, 4}`). Their intersection
   is singleton `{2}`, which under the fault fails to report `T0` in `supersedingCoordRejects`. (`replica-execution`
   remains an intra-node race between async `DataStore` reads and `Apply`, which requires command-store/read task
   interleaving rather than synchronous `drainReady()`.)
6. **Localised graph search (`GraphSearch`, `-modes graph`)**: tracks a coarse, symmetry-reduced abstract protocol state
   hash and interest score at each decision step, maintaining a frontier of rarely-visited high-interest pivot states
   (e.g. 1 replica `Stable`/`Applied` while others are `Accepted`/`PreAccepted`) and performing depth-3 local branches
   around them (e.g. `medium-path-quorum` trial 2 found via depth-3 local path
   `-1091437614826945027/f42.../f11.../f39...` with zero structural mutations).

### Priority order (status in brackets)

1. **Scenario hygiene (narrow defaults)** [done]: odd `rf` in `{5, 5, 5, 7}`, at least one write per shared key, single
   active recovery at a time (`singleRecovery = true`, `RECOVERY_STARTED`/`RECOVERY_STOPPED`).
2. **Isolate replicas reached by a stopping phase, and joint quorum/ordering choices** [done]: `EXCLUDED_WITH_LEAKED`,
   `isolatedNodes`, `QuorumOverlap`, `CoordinatorOverlap`, `TxnIdOrder.INVERTED`, `Shape.SINGLE` suspect minority,
   `RecoveryShape.MAXIMAL_KNOWLEDGE`.
3. **Additional 1-2 txn faults for evaluation** [done for `PRIVILEGED_COORD_RECOVERY_WP`; `replica-execution` needs
   local task choices]: `privileged-coord-wp` config added and detected.
4. **Localised graph search** [done, `-modes graph`]: coarse symmetry-reduced state hashing and bounded local branching
   around high-interest pivots.
5. **Earlier checkpoints** [done]: competing recoveries (now opt-in), fast quorum medium path control, lagging
   replicas, minimal-overlap quums, vote control, gates, small electorates, `ChosenValues`, `Genome` + `GuidedSearch`.
6. **Later**: multi-key / 3+ txn conflict patterns; intra-node command store task interleaving (`privileged-multi-key`);
   running `ReplicaAgreement` in clocked mode; rebasing onto `local/coord-optim-fixes`.

### Checkpoint 8: Rebase onto `local/trunk`, git-history protocol faults, and next steps

1. **Rebased onto `local/trunk` (`fc4a76988`, CASSANDRA-21872)**:
   - Adapted `PRIVILEGED_COORD_RECOVERY_WP` to trunk's `IsDep.SELF_COORD` branch in `BeginRecovery.Visitor.visit`,
     and gated `PRIVILEGED_MULTI_SHARD` and `REPLICA_EXECUTION` behind `ProtocolModifiers.Faults.Fault`.
2. **Added git-history protocol faults (`ProtocolModifiers.Faults` & `FaultBench`)**:
   - `RECOVER_AWAIT_COMMITTED_DEPS` (`recover-await-committed`, cf. `ffb198436`): `Recover.awaitSimple` awaits
     `HasCommittedDeps` instead of `HasStableDeps` (`Recover.java`, `RecoverAwait.java`).
   - `BEGIN_RECOVERY_COMMITTED_NO_WAIT` (`committed-no-wait`, cf. `b86550c154`): `BeginRecovery.Visitor.visit` does not
     add an earlier transaction (`testTxnId < txnId < testExecuteAt`) with `IsDep.IS_PROPOSED_OR_STABLE_DEP` to
     `simpleWait` when `status` is `COMMITTED` or `ACCEPTED` (`BeginRecovery.java`).
   - `FAST_QUORUM_MEDIUM_PATH` (`fast-quorum-medium-path`): `Propose` skips `Stabilise` on `Accept(SLOW)` when an
     unoptimised fast quorum accepts (`Propose.java`).
   - `PROPOSE_NO_MARK_UNSTABLE` (`propose-no-mark-unstable`, cf. `d5ac6b6ab` / `8229cbf26`):
     `Propose.TrackStable.mergeNewDeps` skips `deps.markUnstableBefore(txnId)` (`Propose.java`).
   - `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS` (`privileged-ignore-coord-deps`, cf. `d3c593558`):
     `LatestDeps.Merge.forProposal` and `LatestEntry.reduce` / `MergeEntry.reduce` ignore/drop `coordinatedDeps` for
     `DepsFromCoordinator` (`LatestDeps.java`).
   - `STABLE_FAST_PATH_IGNORE_PROMISED` (`stable-fast-ignore-promised`, cf. `62b6d6883`): `Commands.commit` / `validate`
     do not reject `StableFastPath` when `promised > Ballot.ZERO` or intersect `UNSTABLE` flags from an accepted
     recovery proposal (`Commands.java`).
   - `PRIVILEGED_COMMIT_FAILURE_SENDS_STABLE` (`privileged-commit-fail-stable`, cf. `8229cbf26`): `ExecuteTxn.onDone` /
     `onFailureExclusive` send `Stable` messages when `isPrivilegedVoteCommitting` fails locally (`ExecuteTxn.java`).
   - `PRIVILEGED_SKIP_EARLIER_WAIT` (`privileged-skip-earlier-wait`, cf. `cd7f49564` / `f543f7dae`): `BeginRecovery`
     does not wait for earlier `PreAccepted`/`NotAccepted` transactions when privileged (`BeginRecovery.java`).
   - `RECOVER_ACCEPT_SKIP_WAIT` (`recover-accept-skip-wait`, cf. `344c20b6d`): `Recover` proposes immediately on
     `InferredFastPath.Accept` without awaiting `simpleWait` (`Recover.java`).
   - `NOT_ACCEPT_PRECOMMITTED` (`not-accept-precommitted`, cf. `154c05f50`): `Commands.maybeRejectAccept` allows
     `NotAccept` (`AcceptedInvalidate`) when already `PreCommitted` (`Commands.java`).
3. **Directed harness improvements & reproducers**:
   - Shaped `PRE_ACCEPT` to a minimal slow quorum when controlling `ACCEPT` or `COMMIT`, shaped `COMMIT`/`ACCEPT` when
     `plan.txnId < other.txnId`, and added `shapeRecoveryAccept` so recovery `Accept` holds replicas that witnessed
     `other` until non-witnessing replicas have replied `AcceptOk`.
   - Scoped `CoordinatorRole.EXCLUDED` to `plan.isExcluded` (so `RecoverAwait` from other plans can reach the stopped
     coordinator), added `fanOutRecoverAwait` (including `LocalDelivery` slow/expiry timeouts at `t = 0`), and held
     earlier recovery `AcceptOk` replies while a conflicting later recovery is in `BeginRecovery` / `RecoverAwait`.
   - For `plan.leak > 1`, delivered the first leaked message before recovery starts and held the second leaked message
     until recovery has sent `ACCEPT`/`NOT_ACCEPT`/`COMMIT`, enabling `STABLE_FAST_PATH_IGNORE_PROMISED` detection.
   - Reproducers (all pass on `control` / `medium-path-quorum-fixed` and fail on their fault):
     - `recover-await-committed`: `DirectedBurn -config recover-await-committed -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 3196242025950946533/m-4354923019123442411/m5838900275238173771/m1069012323468210583/m-6356227460483703484/m4340947755737866392/m-5936462124026118331/m7998010484524624835/m3233189769183378877`
     - `stable-fast-ignore-promised`: `DirectedBurn -config stable-fast-ignore-promised -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 6376408099995094516`
     - `fast-quorum-medium-path`: `DirectedBurn -config fast-quorum-medium-path -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome -1397135621774491840`
     - `propose-no-mark-unstable`: `DirectedBurn -config propose-no-mark-unstable -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome -7748706333021994755/f61:1669141220907205499/m-6875488459997849326/f72:2183281486703964737`
4. **Checkpoint 9: Detection of `recover-accept-skip-wait` & `privileged-skip-earlier-wait`, progress-log / electorate fixes, and next steps**:
   - **Exposed both `Home` and `Waiting` progress-log timers in `DirectedSimulation.collect` (`DefaultProgressLog.unsafeRunNow(safeStore, txnId, kind)`)**:
     previously `collect()` only offered whichever of `Home` and `Waiting` had the earlier deadline; whenever a later
     transaction `T1 > T0` became `Stable` with `T0` in its dependencies on a replica where `T0` was `PreAccepted`,
     `Commands.initialiseWaitingOn` scheduled a `Waiting` timer for `T0` with a shorter delay (`slowReplicaDelay < slowCoordinatorDelay`),
     shadowing `T0`'s `Home` timer and preventing `Scenario.recover(T0)` from finding any `Home` choice for `T0`.
   - **Continued multi-pass `MaybeRecover` (`Scenario.continueRecovery`)**: when a recovering replica's first `MaybeRecover`
     pass observes a higher progress token on a peer (e.g. `AcceptedSlow` > `PreAccepted`), `MaybeRecover` saves the
     token and re-queues `Home` without starting `BeginRecovery`; `Scenario.continueRecovery` now runs the second `Home`
     pass immediately instead of stalling 200 steps.
   - **Non-degenerate electorate shrinking (`DirectedBurn.shrinkElectorates`) & `Quorums.singleQuota`**: only shrink
     shard electorates to sizes `E < rf` where `E > fastQuorumSize` (so `maxRejects = E - F >= 1`), and account for
     `shard.notInFastPath.size()` in `Quorums.singleQuota` and `Scenario.shapeRecovery` (since non-electorate replicas do
     not cast `fastPathRejects` in `RecoveryShardTracker`).
   - **Recovery ordering & coordinator isolation after `LocalExecute` (`Recoveries.isDue`, `Scenario.maybeSettle`, `Scenario.isExcluded`)**:
     wait for `quorums.hasAllReplies` on stopping `Shape.MINIMAL` `PRE_ACCEPT`/`ACCEPT` plans so `LocalExecute` runs on
     the coordinator before the plan settles; allow `op1` (`> op0`) to recover first when `op0.recoverAfter > 0` while
     `op0` is stopped in `PreAccept`; isolate any stopped coordinator that has applied locally (`hasAppliedLocally()`) and
     cap per-plan exclusions so `isolatedNodes + excluded <= maxFailures` (reducing over-budget runs from ~35 to 1 per
     200k runs).
   - **Detected `recover-accept-skip-wait` (`344c20b6d`) and `privileged-skip-earlier-wait` (`cd7f49564` / `f543f7dae`)**
     in 2/3 of 20s trials (`4.5s`, `17.3s` cpu; `control` and `medium-path-quorum-fixed` 0/3 clean):
     - `DirectedBurn -config recover-accept-skip-wait -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome -2990223747132203367`
     - `DirectedBurn -config privileged-skip-earlier-wait -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome -2990223747132203367`
     - `DirectedBurn -config recover-accept-skip-wait -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 2396529186138077313`
   - **Why `not-accept-precommitted` (`154c05f50`) is a 2-key (2-shard) fault**: on a single shard (without truncation),
     any replica with `isExecuteAtKnown()` has `DefinitionKnown`, and the only state with `!deps().hasDecidedDeps()` is
     `SaveStatus.Committed` (after `Accept(SLOW, B_commit)` succeeded on a slow quorum `Q_acc`), which propagates
     `promised >= B_commit > B_inv` (since any invalidating quorum `Q_inv` on the same shard intersects `Q_acc` and so
     must have promised `B_inv` before `Accept(SLOW, B_commit)`). On a 2-shard transaction, `Apply` leaves
     `promised == Ballot.ZERO` on the home shard, and `WaitingState(HasDecidedExecuteAt)` on the non-home shard queries
     only `homeKeyOnlyRoute()`, propagating `SaveStatus.PreCommitted` (`DefinitionUnknown`) with `promised == Ballot.ZERO`
     where an in-flight `Accept.NotAccept(B_inv > 0)` on the non-home shard can then be accepted.
   - **Next steps**:
     - **2-key / 2-shard exploration for `not-accept-precommitted` (`154c05f50`) and `privileged-multi-key` (`fc4a76988`)**:
       interleave `Waiting` progress-log propagation (`HasDecidedExecuteAt`) on a non-home shard with `BeginInvalidation` /
       `NotAccept`, and explore `-keys 2` multi-shard privileged fast-path quorums.
     - **Local `CommandStore` task / timeout interleaving for `privileged-commit-fail-stable` (`8229cbf26`) and `replica-execution` (`fc4a76988`)**:
       allow `ExecuteTxn.LocalExecute` to time out (`tryTimeout()`) while `isPrivilegedVoteCommitting == true`, and
       interleave coordinator `ReadData` / async `DataStore` reads with `ReplicaExecution.ALL`.
5. **Checkpoint 10: Detection of `privileged-commit-fail-stable` & `committed-no-wait`, 1-key TTD improvements, and 2-key / `Waiting` progress-log analysis**:
   - **Delayed final `PreAcceptOk` & `ExecuteTxn.LocalExecute` timeout choice (`Plan.holdsFinalPreAcceptReply`, `DirectedSimulation.Director.shouldYieldOnTimeout`, `Scenario.shapeRecoveryWithCoordinator`)**:
     - For stopping `PRE_ACCEPT` plans with `Shape.MINIMAL`, `CoordinatorRole.INCLUDED`, and a privileged coordinator
       (`plan.holdsFinalPreAcceptReply()`), settle the plan once all but the final `PreAcceptOk` reply of the minimal
       fast quorum have arrived at the coordinator, and include the coordinator in recovery (`BeginRecovery` delivered
       to the coordinator + non-knowledgeable replicas up to `recoveryQuorumSize`, leaving a knowledgeable replica with
       `promised == Ballot.ZERO`).
     - This exercises `Branch.RECOVER_REJECT_COORDINATOR_IN_QUORUM` (~4.7k times per batch; previously 0) and causes the
       coordinator to promise the recovery ballot `B > 0` while still in `PreAcceptedPrivCoordRecovery`.
     - Once recovery sends `NotAccept(B)`, the held final `PreAcceptOk` is delivered to the coordinator, starting
       `ExecuteTxn(FAST)` -> `LocalExecute`. When `plan.leak > 0`, `DirectedSimulation.drainReady()` yields on
       `LocalTimeout{LocalExecute}` before draining the `DelayedCommandStore` task, and `Scenario.decide()` fires the
       timeout (`LocalExecute.tryTimeout()` while `isPrivilegedVoteCommitting == true`), leaking the resulting
       `Commit(StableFastPath)` / `Apply` to the untouched knowledgeable replica (`promised == Ballot.ZERO`). When
       `plan.leak == 0`, `LocalExecute.applyInternal` runs directly on the coordinator with `promised == B > 0`,
       exercising `STABLE_FAST_PATH_IGNORE_PROMISED` on the coordinator itself.
   - **Faithful `BEGIN_RECOVERY_COMMITTED_NO_WAIT` (`b86550c154`) & `Phase.COMMIT` shaping fixes (`BeginRecovery.java`, `Quorums.java`, `Recoveries.java`, `Scenario.java`)**:
     - By single-shard quorum intersection (`|Q_rec(T1)| + |Q_acc_rec(T0)| = recoveryQuorumSize + slowQuorumSize = rf + 1 > rf`),
       any recovery quorum `Q_rec(T1)` and recovery `Accept` quorum `Q_acc_rec(T0)` share at least one `AcceptedSlow`
       replica `z` that adds `T0` to `simpleWait` (`NOT_ELIGIBLE / ACCEPTED`). In `b86550c154`, the bug was that
       `case IS_PROPOSED_OR_STABLE_DEP:` added `COMMITTED` commands to `simpleNoWait` (without checking
       `status == STABLE || status == APPLIED`), which cancelled `z`'s `simpleWait` entry via
       `simpleWait.without(simpleNoWait)`. Updated `Fault.BEGIN_RECOVERY_COMMITTED_NO_WAIT` in `BeginRecovery.java` to
       match `b86550c154`.
     - Included `otherReplicas` in `PreAccept` as well as `Accept` and `Commit` when `plan.controlling == Phase.COMMIT`
       (and delivered remaining `PreAccept` requests after the slow quorum replies), so the remote replica receiving
       `CommitSlowPath` already has `DefinitionKnown` and transitions to `SaveStatus.Committed` instead of replying
       `InsufficientAndWaiting`.
     - Cleared `Recoveries.active`'s awaiting flag on `RECOVER_AWAITED_ACCEPT` / `RECOVER_AWAITED_REJECT`, ordered
       earlier `Phase.COMMIT`-stopped plans to recover up to `Accept` before conflicting later `BeginRecovery` /
       `RecoverAwait`, transitioned perturbed client deliveries to `Status.SUBMITTED` in `Scenario.onDeliver`, and
       avoided `PRE_ACCEPT` gate deadlocks in `Scenario.canSubmit`.
   - **15s trial results (`-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -loop-seed 51`)**:
     - `control`: **0/3 directed, 0/3 guided** (clean)
     - `medium-path-quorum-fixed`: **0/3 directed, 0/3 guided** (clean)
     - `privileged-commit-fail-stable`: **3/3 directed (median 0.7s cpu), 3/3 guided (median 3.4s cpu)**
       - Reproducer: `DirectedBurn -config privileged-commit-fail-stable -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 3152074175717155645`
     - `stable-fast-ignore-promised`: **3/3 directed (median 0.0s cpu), 3/3 guided (median 0.3s cpu)**
       - Reproducer: `DirectedBurn -config stable-fast-ignore-promised -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 6050534992791617107`
     - `committed-no-wait`: **1/3 directed (12.7s cpu), 1/3 guided (5.6s cpu)**
       - Reproducer: `DirectedBurn -config committed-no-wait -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 3196242025950946533/m-4354923019123442411/m5838900275238173771/m1069012323468210583/m-6356227460483703484/m4340947755737866392/m-5936462124026118331/m7998010484524624835/m3233189769183378877`
     - `recover-await-committed`: **1/3 directed (12.6s cpu), 1/3 guided (6.8s cpu)**
     - `propose-no-mark-unstable`: **2/3 directed (median 7.6s cpu), 1/3 guided (7.8s cpu)**
   - **Analysis of remaining target faults (still under investigation for next session)**:
     1. **`not-accept-precommitted` (`154c05f50`)**:
        - Any single `NotAccept(B_inv)` arriving at a replica `r` in `SaveStatus.PreCommitted*` where
          `r.promised() <= B_inv` (and if `r.promised() == B_inv`, `r.acceptedOrCommitted() != B_inv`, which is always
          true when `r` was not previously accepted since `Command.precommit` preserves `acceptedOrCommitted = Ballot.ZERO`)
          immediately crashes in `Command.notAccept` / `SaveStatus.get(AcceptedInvalidate, PreCommitted*)` with
          `IllegalStateException` (`NotAcceptedWithoutDefinition` for `PreCommitted`) or `AssertionError`
          (`Unexpected DepsKnown: NoDeps` for `PreCommittedWithDefinition`).
        - Currently `Scenario` never deliberately schedules `TxnStateKind.Waiting` progress-log entries.
        - **How to trigger**: on a 2-key (`-keys 2`) transaction `T0` spanning `[k0 (home S0), k1 (non-home S1)]` that
          stops in `PreAccept` after reaching `r_6` on `S1` (leaving `{7, 8, 9}` on `S1` with `NotDefined` / no route),
          when a conflicting transaction `T1 > T0` on `k1` becomes `Stable` with `T0` in its deps, `{7, 8, 9}` and `r_6`
          get `TxnStateKind.Waiting` entries for `T0`. Driving `7`'s `Waiting` entry runs `FetchRoute(T0, [k1])` on
          `{7, 8, 9}` (`route == null`) -> `Invalidate.invalidate` -> `BeginInvalidation(B_inv)` on `{7, 8, 9}` ->
          sends `NotAccept(B_inv)` to `S1` (held in flight!). Then `T0` recovers and applies on `S0` (where an
          untouched replica `4` on `S0` receives `Apply`, which in `Commands.apply` leaves `4.promised() == Ballot.ZERO`),
          `r_6` (or `8`) on `S1` runs its `Waiting` entry (`Await` + `FetchData(HasDecidedExecuteAt)` on
          `homeKeyOnlyRoute()`, which completes in 1 reply from `4` via `FetchData.isSufficient`) and transitions to
          `SaveStatus.PreCommitted*` (`promised <= B_inv`, `acceptedOrCommitted == Ballot.ZERO`), and the held
          `NotAccept(B_inv)` is delivered to `r_6` / `8`.
     2. **`privileged-multi-key` (`fc4a76988`)**:
        - On a 2-shard privileged transaction `T0` (`[k0 (S0), k1 (S1)]`, coordinated by node `1` which owns `S0` on
          `CommandStore #0` and `S1` on `CommandStore #1`), `ExecuteTxn.LocalExecute` is not atomic across `1`'s two
          command stores: if `CommandStore #1` (`S1`) promises `B > 0` (e.g. from `BeginInvalidation(T0, [k1], B)` on
          shard `S1` only!) while `CommandStore #0` (`S0`) still has `promised == Ballot.ZERO`, delivering the final
          `PreAcceptOk` to `1` causes `LocalExecute` to commit `SaveStatus.Stable` / `Applied` on `CommandStore #0`
          (`S0`) while rejecting `StableFastPath` on `CommandStore #1` (`S1`), after which recovery invalidates `T0` or
          recovers it at `executeAt > t0`.
     3. **`privileged-ignore-coord-deps` (`d3c593558`)**:
        - On a single shard, single recovery (`case DepsFromCoordinator:` in `LatestDeps.forProposal`) is protected by
          double quorum intersection: if `T0` already reached a quorum before `BeginRecovery(T1)`, `Q(T0) ∩ Q_rec(T1)`
          puts `T0` in `localDeps` (`e.merge`); if `T0` recovers after `BeginRecovery(T1)`, `Q_rec(T0) ∩ Q_acc_rec(T1)`
          either rejects `T0` or returns `T0` in `AcceptOk(T1)` (which `Propose.mergeNewDeps` marks `UNSTABLE`).
        - To trigger `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS`, either allow `recoverers = 2` on a fraction of stopping
          plans (so Recovery 1 `B_1` places `AcceptedSlow(B_1, deps = {})` / `DepsProposed` on a replica before `T0`
          commits, and Recovery 2 `B_2 > B_1` reduces `DepsProposed` with `DepsFromCoordinator`, where `forProposal` at
          `case DepsProposed:` ignores `localDeps` completely!), or run in `-keys 2` where `T0` is on shard `S0` and
          `T1` spans `[S0, S1]`.
6. **Checkpoint 11 (in-progress analysis & handover): Deep-dive into 1-key recovery logic and `privileged-ignore-coord-deps`**:
   - **Why `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS` (`d3c593558` in `LatestDeps.Merge.forProposal` at `case DepsFromCoordinator:`) cannot violate safety in single-recovery, single-epoch, no-restart runs**:
     - For `forProposal` at `case DepsFromCoordinator:` to return a different set (`e.merge` vs `e.coordinatedDeps ∪ e.merge`), there must exist a dependency `T0 ∈ e.coordinatedDeps \ e.merge` on shard `S0`.
     - If `T0` reached any quorum `Q(T0)` (`Q_fast(T0)` or `Q_acc(T0)`) on `S0` before `BeginRecovery(T1)` ran on `Q_rec(T1)`, then `|Q(T0)| + |Q_rec(T1)| >= 2 * R(S0) > rf(S0)`, so `Q(T0) ∩ Q_rec(T1) != ∅`. Without node restart/rebootstrap or truncation, every replica `w ∈ Q(T0) ∩ Q_rec(T1)` still has `T0` in its `CommandsForKey` (`>= PreAccepted`) and includes `T0` in `localDeps(w)` (`e.merge`), making `e.coordinatedDeps` redundant in `case DepsFromCoordinator:`.
     - Conversely, if `T0 ∉ e.merge`, then every `w ∈ Q_rec(T1)` processed `BeginRecovery(T1)` before `PreAccept(T0)`, raising `maxConflicts >= t1 > t0` on `Q_rec(T1)`. Thus at most `rf - R = maxFailures` replicas could ever vote `executeAt(T0) = t0` in `PreAccept(T0)` (so `T0` cannot be fast-chosen). If `T0` recovers at `t0` via `Recover(B_0, T0)` while `Recover(B_1, T1)` runs `Accept(SLOW, B_1, T1, deps = {})`, then `Q_rec(B_0, T0) ∩ Q_acc(B_1, T1) != ∅`: at any shared replica `z`, either `Accept(B_1, T1)` runs first (setting `supersedingRejects = true` and invalidating `T0`) or `BeginRecovery(B_0, T0)` runs first (returning `T0` in `AcceptOk(B_1, T1).deps` as `~T0` `UNSTABLE`, which `T1` still awaits for execution, while pairwise intersection of `Q_acc(B_0, T0)`, `Q_rec(B_0', T0)`, and `Q_inv(B_0', T0)` prevents a competing recovery `B_0'` of `T0` from invalidating `T0` once `B_0` is slow-chosen).
     - **How `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS` *is* triggered in 1-key runs (without restart/rebootstrap)**:
       When `T1` has an interrupted recovery `B_1` followed by a second recovery `B_2 > B_1` (`recoverers = 2`):
       1. `T0` (`t0 = 90`, Write, `PrivilegedCoordinatorWithDeps`, `F(T0) = 3` on `rf = 5`, coordinated by `5`) delivers `PreAccept(T0)` to `1` and `5` while `PreAccept(T0)` to `4` is held in flight.
       2. `T1` (`t1 = 100 > t0`, Write, `PrivilegedCoordinatorWithDeps`, coordinated by `1`) witnesses `T0` on `1`, delivers `PreAccept(T1, coordinatedDeps = {T0})` to `2`, and stops.
       3. Recovery 1 (`B_1`) of `T1` runs `BeginRecovery(B_1, T1)` on `{2, 3, 4}` (before `PreAccept(T0)` reaches `4`): under `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS`, `B_1` drops `2`'s `coordinatedDeps = {T0}`, delivers `Accept(SLOW, B_1, T1, executeAt = t1, deps = {})` only to `3` (`DepsProposed`, `coordinatedDeps = {}`), and stops.
       4. `T0` recovers on `{1, 2, 5}` (where `2` still has `T1` in `PreAcceptedWithDeps(deps = {T0})` -> `IS_COORD_DEP`) and commits/applies at `executeAt = t0 = 90` on `{1, 2, 5}` (or `PreAccept(T0)` is delivered to `4` before `B_1` if `B_1` ran on `{2, 3, ...}` on `rf = 7`).
       5. Recovery 2 (`B_2 > B_1`) of `T1` runs `BeginRecovery(B_2, T1)` on `{2, 3, 4}`: replica `3` has `DepsProposed(deps = {})` (`Phase.Accept`) and replica `2` has `DepsFromCoordinator(deps = {T0})` (`Phase.PreAccept`). Under `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS`, `MergeEntry.reduce` drops `2`'s `coordinatedDeps = {T0}` when reducing `DepsProposed` with `DepsFromCoordinator`, and `forProposal` at `case DepsProposed:` ignores `e.merge` (`localDeps = {T0}`) completely!
   - **Implemented in Checkpoint 11 (compiling & passing `DirectedHarnessTest` / `DirectedBurnTest`)**:
     1. **Competing recoveries as a per-run option (`ScenarioOptions.competingRecoveryChance`, `Genome.competingRecoveries`)**:
        - Added `competingRecoveryChance` (default `0.25f`, configurable via `-competing-recoveries <chance>` or `-single-recovery true|false`) in `ScenarioOptions.java`, and `boolean competingRecoveries` on `Genome` (drawn at the end of `Genome.random` so non-competing seeds preserve their earlier RNG stream, and mutable in `Genome.mutateOnce`).
        - When `genome.competingRecoveries == true`, stopped plans get `recoverers = 2` (1 interrupted recovery `B_1` + 1 completing recovery `B_2`).
     2. **Controlled 2-recoverer execution (`Recoveries.java`, `Scenario.java`, `Plan.java`)**:
        - Reference-counted active recoveries per `TxnId` in `Recoveries` (`Map<TxnId, Integer> active`, `Set<TxnId> awaiting`), added `mayStartCompeting(Plan)`, and allowed an earlier stopped plan `T0` (`isDue`) to recover right between `T1`'s interrupted first recovery `B_1(T1)` and second recovery `B_2(T1)`.
        - Added `Scenario.controlFirstRecovery` so the first recovery `B_1` in a 2-recoverer plan stops at its `RaceTrigger` (`AFTER_FIRST_BEGIN` drops `RecoverOk(B_1)` replies after `BeginRecovery(B_1)` promises `B_1`; `AFTER_FIRST_ACCEPT` delivers `Accept(B_1)` / `NotAccept(B_1)` to 1 remote replica outside `PreAccept` / `witnessedOther` and fails the rest so `B_1` terminates cleanly and fires `RECOVERY_STOPPED`).
        - Updated `Scenario.continueRecovery` to track `Plan.continuedRecovery` per recoverer node (so the 2nd recoverer's second `MaybeRecover` / `Home` pass runs without being blocked by the 1st recoverer's `BeginRecovery`).
        - Updated `Scenario.shapeRecovery` (preferring both `Ballot.ZERO` and `B_1` replicas on the 2nd recovery, and avoiding `witnessedOther` when `other.txnId < plan.txnId && plan.txnId.hasPrivilegedCoordinator()`) and `Scenario.shapeRecoveryAccept` (shaping whenever `accept.executeAt > other.txnId`).
        - Fixed liveness/stall issues uncovered by competing recoveries:
          - `Recoveries.hasDecided` / `hasCommittedOrInvalidated` now check `state.hasSentOriginal(Phase.COMMIT_INVALIDATE)` (since `Commit.Invalidate` carries no ballot and is recorded under `Ballot.ZERO` in `ProtocolModel`).
          - `Scenario.onClientReply` and `Scenario.onBranch(RECOVERY_STOPPED)` transition stopped plans to `Status.COMPLETE` when `Invalidated` / `Lost` or when recovery has already committed/invalidated.
          - `Scenario.isLagged` does not lag messages destined for an active recovery coordinator (`plan.recoveringFrom`), and `Scenario.release` skips `isClientPoll` and `isThrottledPoll` messages.
     3. **Trial results with competing recoveries enabled (3 x 10s trials, `-loop-seed 51`, 200.5k runs)**:
        - `control` and `medium-path-quorum-fixed`: **0/3 directed, 0/3 guided** (clean; over-budget runs reduced to 0 on `medium-path-quorum-fixed` and `privileged-ignore-coord-deps`).
        - `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS` activations jumped from **0** to **7,119** (`2,691` directed + `4,428` guided in 3 x 10s).
   - **Next steps to continue from here**:
     1. (Done at checkpoint 12, and reverted at checkpoint 13, since it lost other detections; see there.) **Make `QuorumOverlap.MINIMAL_OVERLAP` include `next.coordinatorNode` in `T0`'s `PreAccept` quorum while keeping `T1`'s remote replicas disjoint from `T0` (`Quorums.java`, `Scenario.canSubmit`)**:
        - We traced why the 7,119 activations of `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS` have not yet produced a failure: for `T1` (`op1`) to record `T0` (`op0`) in `T1`'s `coordinatedDeps` (`DepsFromCoordinator`) on a remote replica `r` that did *not* witness `T0` directly (`T0 ∉ localDeps(r)`):
          (a) `T0`'s `PreAccept` must include `T1.coordinatorNode` before `T1` is submitted (so `T1.coordinatorNode` witnesses `T0` and puts `T0` into `T1`'s `coordinatedDeps`), AND
          (b) `T1`'s remote `PreAccept` recipient `r` must be outside `T0`'s `PreAccept` replicas (`!prevReplicas.contains(r)`), AND
          (c) when `T1` stops in `PreAccept` with `Shape.SINGLE` and `recoverers == 2`, `r` must not overwrite its own `PreAcceptedWithDeps` by being chosen as `B_1`'s coordinator in `AFTER_FIRST_ACCEPT` (either `T1` delivers `PreAccept` to a second replica that voted `BUMP` / `notInFastPath`, or `B_1` uses `AFTER_FIRST_BEGIN` to propagate `FullRoute` to another replica `r_2` before `B_2` runs `Accept` on `r_2`).
     2. **Detect `privileged-ignore-coord-deps` in 1-key runs.**
     3. **Extend exploration to `-keys 2` + directed `TxnStateKind.Waiting` progress-log choices** for `not-accept-precommitted` (`154c05f50`) and `privileged-multi-key` (`fc4a76988`).
7. **Checkpoint 12: Detection of `not-accept-precommitted` (3/3), `MINIMAL_OVERLAP` & 2-recoverer improvements, and proof that `privileged-ignore-coord-deps` requires restart/rebootstrap**:
   - **Completed `QuorumOverlap.MINIMAL_OVERLAP` and 2-recoverer `singleQuota` improvements (`Quorums.java`, `Scenario.java`)**:
     - (Reverted at checkpoint 13: it lost the detections of `privileged-skip-earlier-wait` and `recover-accept-skip-wait`.) `Quorums.preferred` now includes `next.coordinatorNode` in `T0`'s `PreAccept` quorum when `next.quorumOverlap == QuorumOverlap.MINIMAL_OVERLAP`, and `Scenario.canSubmit` waits for `T0`'s `PreAccept` quota before submitting `T1` so `T1.coordinatorNode` witnesses `T0` and carries `T0` in `T1`'s `coordinatedDeps` while `T1`'s remote replicas remain outside `T0`'s quorum.
     - `Quorums.singleQuota` ensures a second remote replica receives `PreAcceptWithDeps` when `plan.recoverers > 1 && plan.raceTrigger == AFTER_FIRST_ACCEPT` so `B_1`'s local `Accept` on its own coordinator does not overwrite the only copy of `PreAcceptedWithDeps`.
   - **Directed `TxnStateKind.Waiting` invalidation + precommit flow for `not-accept-precommitted` (`154c05f50`) (`Scenario.java`, `ProtocolModel.java`, `Quorums.java`, `Plan.java`)**:
     - For multi-shard `PreAccept`-stopped `Shape.SINGLE` plans (`plan.isMultiShardPreAcceptStop()`), `Quorums.preferred` includes a `PreAccepted` replica of `T0` on the non-home shard `S1` in `T1`'s `PreAccept` quorum so `T1` witnesses `T0` on `S1` and registers `TxnStateKind.Waiting` entries for `T0` on the `NotDefined` replicas of `S1`.
     - Before starting `T0`'s `Home` recovery, `Scenario.runWaitingProgressLog` runs a `TxnStateKind.Waiting` entry on a `NotDefined` non-home `CommandStore`, failing `FetchRoute` (`CheckStatus(IncludeInfo.Route)`) and `BeginInvalidation` to `PreAccepted` replicas so `FetchRoute` -> `Invalidate` -> `BeginInvalidation(B_inv)` completes on the `NotDefined` quorum of `S1` and sends `Accept.NotAccept(AcceptedInvalidate, B_inv)` (held in flight).
     - `T0` then recovers at `B_rec > B_inv` (avoiding `plan.waitingInvalidatingFrom` which locally accepted `AcceptedInvalidate`, and shaping `BeginRecovery`/`Accept` to `R` replicas per shard while holding `Commit`/`Read` from an untouched home replica `r_apply` so `r_apply` receives `Apply` with `promised == Ballot.ZERO`).
     - Once `r_apply` has applied with `promised == Ballot.ZERO`, `Scenario.runWaitingProgressLog` runs `TxnStateKind.Waiting` on a non-home replica `r_wait` that promised `B_inv` in `BeginInvalidation` (`FetchRoute -> AwaitHome -> FetchData(HasDecidedExecuteAt)` from `r_apply`), transitioning `r_wait` to `SaveStatus.PreCommitted` (`promised == B_inv, acceptedOrCommitted == Ballot.ZERO`), and delivers the held `Accept.NotAccept(AcceptedInvalidate, B_inv)` to `r_wait`.
     - **5s trial results (`-keys 2 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -loop-seed 51`)**:
       - `control`: **0/3 directed, 0/3 guided** (clean)
       - `not-accept-precommitted`: **3/3 directed (0.3s, 3.2s, 1.1s; median 1.1s cpu), 3/3 guided (3.2s, 0.3s, 1.4s; median 1.4s cpu)**
         - Reproducer (base seed, 0 mutations/flips): `DirectedBurn -config not-accept-precommitted -keys 2 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 1279175708630863078`
   - **Proof that `PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS` (`d3c593558`) cannot cause a safety violation without node restart/rebootstrap or `TXN_DISCARD_PREACCEPT_DEPS` / `NO_CALCULATE_DEPS`**:
     - Even when `forProposal` at `case DepsProposed:` (with `recoverers = 2`) or `case DepsFromCoordinator:` omits `T0 < T1` from `Propose.deps` (`this.deps`), `Propose` runs `Accept(SLOW, B_k, T1, executeAt = t1)` on a slow quorum `Q_acc(S, B_k, T1)` (size `R`) where every replica runs `NormalAcceptDepsCalculator` and returns all commands `< t1` in `AcceptReply.deps` (`newDeps`), which `Propose.onAccepted()` merges via `newDeps.with(this.deps)`.
     - If `T0 ∈ newDeps`, `Propose.mergeNewDeps()` marks `T0` as `~T0` (`UNSTABLE`), which `WaitingOn` and `CommandsForKey.notifyManaged` (`if (missing[j].is(UNSTABLE)) --missingCount`) still wait on for execution; and `T0` could not have been fast-chosen or slow-preaccepted `< t1` before `BeginRecovery(B_1, T1)` without `Q_pre(S, T0) ∩ Q_rec(S, B_1, T1) != ∅` already putting `T0` in `e.merge(B_1)` (and thus in `v1.coordinatedDeps`).
     - If `T0 ∉ newDeps`, then all `R` replicas in `Q_acc(S, B_k, T1)` processed `Accept(B_k, T1, deps = {})` (`maxConflicts >= t1 > t0`, `dep = IS_NOT_PROPOSED_OR_STABLE_DEP`) before seeing `T0`, which by quorum intersection `Q_acc(S, B_k, T1) ∩ Q_rec(S, B_0, T0) != ∅` causes any recovery of `T0` to see `supersedingRejects = true` and invalidate `T0` (unless a replica in `Q(T0)` restarted/rebootstrapped and lost its `PreAccept(T0)` state, which is the context in which `d3c593558` fixed `LatestDeps`).
   - **Next step for `privileged-multi-key` (`Fault.PRIVILEGED_MULTI_SHARD`) and `replica-execution` (`Fault.REPLICA_EXECUTION`)** (not started; checkpoint 13 shows that yielding in `drainReady()` alone is not enough):
     - Both remaining faults (`privileged-multi-key` and `replica-execution`) are intra-node concurrency races that require `DirectedSimulation.drainReady()` to yield between per-`CommandStore` tasks on the same node rather than draining all ready `DelayedCommandStore` tasks synchronously:
       - For `privileged-multi-key`: when `ExecuteTxn.LocalExecute` (`StableFastPath`) and `BeginRecovery(B_1)` (or `CheckStatus(bumpBallot = B_1)`) are both queued on the privileged coordinator `1` across two local `CommandStore`s (`1:k0` and `1:k1`), running `LocalExecute` before `BeginRecovery` on `1:k1` (committing `SaveStatus.Stable` on `1:k1`) and `BeginRecovery` before `LocalExecute` on `1:k0` (rejecting `StableFastPath` on `1:k0`), or delivering `BeginInvalidation(B_1, [k1])` to `1:k1` before `LocalExecute` while `T0` has a fast quorum on `S0` and `S1`, leaves `1:k0` and `1:k1` in inconsistent states.
       - For `replica-execution`: interleaving `ReadData` / async `DataStore` reads with local `Apply` under `ReplicaExecution.ALL`.


8. **Checkpoint 13: cleanup round 2, reproducers recovered, `MINIMAL_OVERLAP` inclusion reverted** (details: `git show d0c134de:CLEANUP_PLAN.md`):
   - **Structure.** `Scenario` went from 2232 to about 1200 lines. It extends `ScenarioState` (shared state and
     queries) and delegates to steering concerns: `RecoveryShaping`, `LateFastPath` (checkpoint 10's held final
     PreAcceptOk), `RecoverAwaitFanOut` and `MultiShardWaiting` (checkpoint 12's Waiting invalidation and precommit).
     Run summaries are in `RunReport`. `decide()` and `control()` document their precedence. Decisions carry an
     explicit `category`.
   - **Behaviour checks.** `Fingerprint` now has 2 key, competing-recovery and selected corpora (genomes picked
     because random corpora rarely reach the Waiting or late-fast-path steering), per-corpus outcome, activation and
     reason totals, and separate `actions=` / `reasons=` decision hashes. `KnownDetections` lists one reproducer per
     fault, run in a forked JVM by `KnownDetectionsTest`.
   - **Test hooks in main code** (for review): `LocalDelivery.LocalTimeout` (named, with `isSlow()` and `callback()`),
     `ReadTracker.isSlow(Id)`, public `ExecuteTxn.LocalExecute`, `ProtocolModifiers.describeExecution()`. These
     replace the harness's reflection.
   - **Correctness fixes** (no observable change): `PhaseState.isResolved` double counted replicas that replied with a
     failure, and `LateFastPath`'s count of replicas a recovery has reached subtracted dropped requests. Counting is
     now per replica (`PhaseState.reached`, `awaitingReplies`, `isAllDropped`), covered by `ProtocolModelTest`.
   - **Lost reproducers.** Six faults had lost their reproducers. Measured on HEAD, 3 trials of 120s:
     - three just needed longer runs: `medium-path-quorum` (3/3 directed, median 24s), `fast-quorum-medium-path`
       (1/3 directed; 2/3 guided) and `propose-no-mark-unstable` (1/3);
     - `privileged-coord-wp` is rare at every commit measured: 1/3 in 120s at checkpoints 7 and 8, and 1/5 per mode
       in 300s on HEAD;
     - `privileged-skip-earlier-wait` and `recover-accept-skip-wait` had regressed in directed mode. In 3 trials of
       60s they were 3/3 at checkpoint 9, 1/3 at 10, 2/3 at 11 and 0/3 at 12.
   - **Diagnosis of the regression.** Diffing decisions showed checkpoint 12 lost the remaining detections by making
     `Quorums.preferred` *require* T1's coordinator in T0's PreAccept quorum when T1 has `MINIMAL_OVERLAP`.
     **Reverting that** (and its `canSubmit` clause) restored 2/3 for both faults, and improved `instability` (3/3)
     and `propose-no-mark-unstable` (2/3). No other detection was lost, and `control` stayed clean. Checkpoint 10's
     loss could not be attributed to one change.
   - **`QuorumOverlap` is inconsistent**, to be split (Open work, item 8, "Deferred"). Since checkpoint 10, T0's quorum no
     longer avoids T1's coordinator for `MINIMAL_OVERLAP`, but `chooseVotes` still keeps T0's votes off it.
   - **Intra-node interleaving** (the in-flight item above) **was not started**. Findings for its design:
     - `DelayedCommandStore` runs its tasks first in, first out, and a multi-store operation (`mapReduceConsume`, e.g.
       `LocalExecute`, `BeginRecovery`) enqueues on every store synchronously, in store order. So two such operations
       on a node run in the same relative order on every store, however `drainReady()` interleaves the stores' heads.
       The cross-store race needs a non-atomic fan-out: the *enqueue* on each store must be a choice for the director.
     - The `BeginInvalidation(B, [k1])`-before-final-PreAcceptOk variant needs only message ordering: steering, not
       a simulation mechanism.
     - In directed runs `ListRead` executes on the command store itself (`new ListRead(Function.identity(), ...)`), so
       yielding before a read does not let a later `Apply` overtake it.
     - `REPLICA_EXECUTION` had 0 activations in a 15s single-key FaultBench run. Locate the race in `fc4a76988`, and
       whether its symptom is a liveness failure (which FaultBench treats as inconclusive), before building a
       mechanism.

9. **Checkpoint 14: rebase onto `local/fixes-121126`, its faults, and detection of `rejected-no-medium-path`**:
   - **Rebase.** `local/fixes-121126` fixes a range of bugs found independently, and adds its own
     `ProtocolModifiers.Faults` (final fields, set by `-Daccord.faults=<field,...>`). Conflicts were resolved as
     follows (the pre-rebase branch is `directed-burntest-prerebase`):
     - `Faults` keeps this branch's design (a `Fault` enum, mutable fields, `unsafeSet`, activation counts), as
       FaultBench switches faults within a JVM. The fixes branch's faults are `Fault` values too, and
       `-Daccord.faults` still enables fields by name (`unsafeSet` overrides it).
     - Where both branches fixed the same bug, the fixes branch's version is kept, with our fault gates and branch
       events layered on: the `LatestDeps` tie-break (it also tie-breaks equal ballots by `KnownDeps`) and
       coordinatedDeps merge (`mergeCoordinatedDeps`, which does not merge into `DepsProposedFixed`); the
       `BeginRecovery` wait on an earlier proposed, not stable, dependency (only for `ACCEPTED`/`COMMITTED`); and
       the multi key check in `TopologyCollector`. `PRIVILEGED_MULTI_SHARD` now also re-enables the new multi key
       check in `BestFastPath.one`, so it still permits privileged multi key transactions on one shard.
   - **Fingerprint after the rebase** changed in 421 of 2985 lines; every known detection still detects. Most
     changes only describe decisions differently: Persist's Maximal Apply resend is now tracked, so its decision
     reads `callback=accord.coordinate.PersistTxn`. One behaviour change matters: in `selected-waiting`, genome
     `-3928132351919778291` no longer detects `not-accept-precommitted`. With the fix to
     `CommandsForKey.hasUniqueHlcAndIsReadyToExecute`, the zero-ballot home replica (`MultiShardWaiting`'s
     `r_apply`) now goes through `PreApplied`, which records the Apply's (recovery) ballot as its promise, so
     `hasHomeAppliedWithZeroBallot` never holds (with `-Daccord.faults=readyToExecuteSkipsNewest` it detects
     again). The steering's assumption that an Apply leaves `promised == Ballot.ZERO` holds only if the replica
     can apply immediately (`Applying`/`Applied` do not raise the promise). The known reproducer still detects.
   - **Faults for the fixes branch** (`Fault` values, activation counts at each site): its 16 faults (15 new
     values, as `privilegedMultiShard` was already `PRIVILEGED_MULTI_SHARD`), and 3 for fixes that had none:
     `REJECTED_IGNORED_WITHOUT_MEDIUM_PATH` (`CoordinateTransaction`),
     `RECOVER_AWAIT_ACCEPTS_UNSTABLE_DEP` (`RecoverAwait`) and `PROPAGATE_DEFINES_AT_ZERO_BALLOT` (`Propagate`).
     Each makes the fixes branch's regression test for it fail (run with
     `JAVA_TOOL_OPTIONS=-Daccord.faults=<field> ./gradlew :accord-core:test --tests <test>`), and passes without.
     `DirectedHarnessTest.everyFaultControlsItsOwnFields` checks every `Fault` sets distinct fields. FaultBench
     has a config for each fault the directed test may reach (see Open work, item 5), and `no-medium-path-fixed`.
   - **New oracle.** `ReplicaAgreement` fails any transaction decided at an executeAt flagged `REJECTED`: only the
     fast and medium paths, which decide txnId, may ignore a REJECTED vote. Before this, nothing noticed
     `rejected-no-medium-path`, since our REJECT votes inject `rejectBefore` without a real sync point to violate.
     It detects 3/3 directed (median 2.1s) and 3/3 guided (3.0s) in 3 x 30s; `control` and
     `no-medium-path-fixed` stay clean, and Fingerprint is otherwise unchanged. Reproducer:
     `DirectedBurn -config rejected-no-medium-path -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -genome 8848926850143256364`.
   - **Other new faults** are activated but not detected; see Open work, item 5, for each and what it needs.

10. **Checkpoint 15: measurement, general signals, recovery gates.** See "Direction", "Evaluation" and "Checkpoint 15
    results" at the top: `ParallelBench` and configuration groups; branch events at fault sites and
    quorum-intersection features (adopted: `TUNED` 0.73 -> 0.77, first `UNSEEN` detection); liveness outcomes by
    kind (`-liveness-detects`); recovery gates (opt-in, no measurable gain); stalls in replica execution and
    TrackStable configs traced to isolation that never heals.
### Tooling for diagnosis

- `FaultBench` reports fault activations, and `ReplicaAgreement` transitive/inconclusive counts, per configuration.
- `-Daccord.directed.debugDiscards=true`: print replica state for the first harmful discarded dependency per run.
- `-Daccord.directed.decisions=<file>`: dump all decisions of a run; `-Daccord.directed.traceAdvance=true`: log
  clock advances. Diffing two dumps (e.g. one genome on two commits) finds the first decision where they diverge.
- `-Daccord.directed.describeAll=true`: the run report describes every plan's transaction at every replica (incl.
  promised/accepted ballots) and counts awaited replies by callback; `-Daccord.directed.traceStates=true`: log a
  plan's transaction at every replica whenever it changes, with the decision number (pair with `decisions=<file>`).
  Both need a logback config leaving `accord.test.impl.directed` at INFO. Also in that report: awaited replies by
  callback, active recoveries, pending local timeouts by class.
- `EpochDiag` logger (`accord.test.impl.directed.EpochDiag` at INFO, e.g. with FaultBench): one line per epoch-change
  run with its genome, the change and its trigger, each plan's TxnId epoch, privilege and coordinator elector status
  before/after, its orders and the topology steps (learned/ready/synced nodes). Use it to find which link of a target
  composition fails (aggregate with grep).
- **Running the tools.** Build with `./gradlew --offline -x rat :accord-core:testClasses` (not just
  `compileTestJava`: test resources include `directed-bench-logback.xml`). Get the test runtime classpath with
  `./gradlew --offline -q :accord-core:printTestClasspath` (run from the repository root). Then run
  `java -cp <classpath> accord.test.impl.directed.{ParallelBench,FaultBench,DirectedBurn,Fingerprint,KnownDetections}`
  from `accord-core`. For quiet logs, `-Dlogback.configurationFile=directed-bench-logback.xml` (FaultBench reports
  only; for DirectedBurn's per-run reports, a config leaving `accord.test.impl.directed` at INFO).
- **Log volume.** Without `-Dlogback.configurationFile`, logback logs every run verbosely: a 20 minute FaultBench run
  writes about 20GB. Pipe through `grep -a --line-buffered 'FaultBench:'`, or point
  `-Dlogback.configurationFile` at a quiet config. Logging also costs main-thread CPU, which counts against
  FaultBench's budgets, so compare times only between runs that log the same way. FaultBench and DirectedBurn
  report through their loggers, so a quiet config must leave `accord.test.impl.directed.FaultBench` (or the whole
  `accord.test.impl.directed` package, for DirectedBurn) at INFO; `Fingerprint` and `KnownDetections` print to
  stdout.
- **Build.** Gradle's `rat` task fails on any untracked file without a licence header in the tree (e.g. a `.patch`);
  add `-x rat`. `accord-maelstrom` does not resolve its dependencies `--offline`; build `:accord-core` only.
- **Waiting for background JVMs.** `pgrep -f 'java.*FaultBench'` matches the shell running it; use a pattern that
  cannot match itself, e.g. `pgrep -f '[F]aultBench -configs'`. Beware that the bracket trick fails if the same
  command line also contains the plain string (e.g. an `rm` of the output directory): `pkill`/`kill $(pgrep ...)`
  then kills the agent's own shell. Prefer killing by explicit pid (ParallelBench workers are its child processes).
- **Profiling.** JFR records no execution samples in this container; async-profiler ships with the JDK:
  `$(dirname $(readlink -f $(which java)))/asprof -d 20 -e cpu -o collapsed -f out.collapsed <pid>` (and filter
  stacks containing `FaultBench.main` to exclude JIT threads).
- **Do not rebuild a worktree while a benchmark runs from it** (classes load lazily, so later trials would mix
  versions); use one worktree per concurrent benchmark.
- **Bisecting across checkpoints.** Use `git worktree add --detach <dir> <commit>`, build in each worktree, and run
  FaultBench there with the same `-loop-seed`. Compare time to detect and activations rather than individual seeds.
  Do not rebuild a tree while a FaultBench JVM is running from it, as classes load lazily.

## Known findings to follow up

- Replica execution and TrackStable stalls: healed at checkpoint 16 (Open work, item 7).
- The CPU-limit stall of `control ... -genome -8287230827264140160` (thousands of unstalls after the client had its
  result) completes since checkpoint 16 (healing after repeated stalls). CPU-limit runs still occur at about one per
  300 CPU-s, and stay inconclusive.

- `WaitingState` fetch callbacks may re-run at network speed (`Run.Advanced`) without learning anything new.
- Genome `8447702668579918955/...` (the CPU-limit stall in every config): a harness starvation, resolved at
  checkpoint 17 (fair timeouts after repeated stalls; see "Checkpoint 17"). Its shape is worth remembering: Waiting
  progress log polls accumulate thousands of awaited `AsynchronousAwait` replies (none time out unless chosen).

## Conventions

- Plain `BurnTest` behaviour must be unchanged except deliberately. Seed 1 (`BurnTest -s 1`): 956 acks, 0 recovered,
  41 nacks, 2 lost, 1 truncated after the rebase onto `local/fixes-121126` (its protocol fixes); 935/0/61/4/0
  measured on `directed-burntest-prerebase`; 929/0/62/7/2 recorded earlier, once `DefaultRandom.fork()` mixed
  seeds; previously 904/0/81/9/6.
- Pre-existing unit test failures (also on the checkpoint 6 commit): `AtomicUniqueAutoStaleTimesTest.bucketEquidistribution`,
  `CoordinateSyncPointTest.rangeRemovedGlobally`, `TopologyTest.basic`; `TopologyChangeTest.disjointElectorate` hangs
  (and with a JUnit timeout, its spinning threads exhaust the heap for subsequent tests); `DurabilityQueueTest` flaky.
  Since the rebase onto `local/fixes-121126`, also failing there: `AsyncChainsTest.exceptionHandling`,
  `GlobalDurabilityTest.failedLaunchRefundsReservedPermits`; and failing only in a full run, as they configure
  `ProtocolModifiers` after another test has used it (pass alone): `PropagateStaleRangeTest`,
  `HomeDurableBeforeNoDriverTest`.
  To run the suite: `JAVA_TOOL_OPTIONS=-Djunit.jupiter.execution.timeout.default=300s ./gradlew -x rat -I <init script
  excluding TopologyChangeTest> :accord-core:test` (~7.5 minutes). In the init script use
  `tasks.withType(Test).configureEach { exclude '**/TopologyChangeTest*' }`; `filter { excludeTestsMatching ... }`
  did not take effect.
- `control` must remain clean: any failure there is a false positive or a new bug.
- **Attribution:** a detection counts only if the same genome passes with the same protocol configuration and no
  faults (FaultBench checks this automatically, see REFACTOR_PLAN.md "Oracle fix and attribution"). "`control`
  passes" is not enough: the topology drawn depends on the protocol configuration.
- Guided results on `UNSEEN` faults: report them with `-unrewarded @unseen-sites` (branch events at those faults'
  sites would otherwise guide search towards them).
- Flip-based reproducers are only stable for a fixed harness version. Pure refactors of the harness should preserve
  every run's decisions: diff the output of `Fingerprint` (`... accord.test.impl.directed.Fingerprint | grep
  ^FINGERPRINT`, ~7s) before and after. If only decision reasons are renamed, the `actions` hash is unchanged.
- After a deliberate behaviour change, re-run `KnownDetections` (and `KnownDetectionsTest`), re-record any drifted
  reproducer (prefer short lineages from directed mode; lineages with flips drift most easily), and record the new
  Fingerprint baseline under "Current state".
- Genomes carry their `ScenarioOptions`; reproducers printed by FaultBench and `DirectedBurn -explore` are complete
  command lines (`DirectedBurn -config <name> <options> -genome <lineage>`).
- Tools: `accord.test.impl.directed.DirectedBurn` (single runs, `-s`, `-genome`, `-explore`) and
  `accord.test.impl.directed.FaultBench`; both accept the `ScenarioOptions` flags.
- **Refactoring hazards** (ways a supposedly pure refactor of the director changes behaviour):
  1. **Decision reasons are hashed.** `Decision.toString()` includes `reason` (often with `plan.toString()`, which
     includes plan status). `Scenario.report` hashes these strings, so renaming a reason, or changing `Plan.toString`,
     changes the decision hash without changing behaviour. `Fingerprint` therefore hashes actions and reasons
     separately.
  2. **The director's `RandomSource` is shared.** `Scenario.random` is used by `Quorums` (e.g. `computeQuotas` draws
     for `Shape.ONE_SHY`) and by `random.pick` / `Reservoir` in `Scenario`. Quotas are computed lazily on first use,
     so anything that changes *when* `quorums.*` is first called for a plan changes every later draw. Reordering the
     `&&`/`||` operands of a condition that calls `quorums.*` is the usual way to do this by accident.
  3. **Predicates with side effects.** `control()` calls `maybeSettle` (which transitions plans) and rewrites
     `plan.controlling` / `plan.quotas`. `decide()` transitions plans and mutates `polls` / `throttled`. The
     `runWaitingProgressLog` / `recover` candidates set plan fields. When extracting, keep each side effect at the
     same point in the evaluation order.
  4. **Ordering of special cases is semantic.** `control()` and `decide()` return the first applicable rule. Moving a
     rule into a helper must preserve its position in the chain.
  5. **Genome RNG streams.** `Genome.random` / `randomPlan` / `mutateOnce` draws must stay in the same order and
     number, including draws whose results are later overridden (e.g. `recoverers` drawn as 1/2/3 and then capped at
     2 by `normalise`).
