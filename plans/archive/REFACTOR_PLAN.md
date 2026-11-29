# Directed Burn Test: Refactor Plan

A plan to replace the plan-centric, hand-steered director (`Scenario`) with a general scheduler of the macro events of
a run, agreed after the design review at the end of checkpoint 17. This document is what we work against; PLAN.md
remains the history of checkpoints 1-17 and the record of results.

## 1. Why

### The review in brief

The harness has five layers:

| layer | what it is | assessment |
|-------|------------|------------|
| simulation | `DirectedSimulation`, `DirectedNetwork`, `DirectedTimeouts`, `DirectedUniqueTimes`: a deterministic cluster in which every nondeterministic event is a *choice* (deliver/drop/fail a message, time out or slow a reply, fire a local timeout, run a progress log entry, advance the clock), decided by a *director* | sound and general; keep |
| director | `Scenario` and its steering concerns (`Quorums`, `RecoveryShaping`, `LateFastPath`, `MultiShardWaiting`, `RecoverAwaitFanOut`, `Recoveries`, `TopologySteps`) | the problem (below) |
| genome | `Genome`: seeds, per-plan genes, lagging replicas, epoch genes, flips | mixes configuration with scripting; fragile to mutate |
| search | directed (random genomes), guided (feature-novelty corpus), explore/graph (perturbed replays) | general, but searches the director's (plan-centric) space |
| oracles and measurement | `ChosenValues`, `ReplicaAgreement`, `MaxConflictOracle`, the verifier; `FaultBench`, `ParallelBench`, `Fingerprint`, `KnownDetections` | strong and general; keep |

Strengths to preserve: full deterministic control of every protocol-relevant event; `ProtocolModel` (state observed
from packets only, independent of the implementation); oracles, which have repaid effort better than steering;
measurement with confidence intervals and a held-out (`UNSEEN`) group; general *configuration* genes (vote injection,
TxnId inversion, shrunken electorates, topology change kinds).

Weaknesses of the director:

- **W1. Ordering has more than ten encodings.** `submitAfter`, gates, recovery gates, `recoverAfter` / `Recoveries.isDue`,
  race triggers, quota holds, recovery shapes, other-coordinator shapes, lagging replicas, epoch orders, and learn /
  ready / max conflict shapes all express "X before Y", each with its own events (`GateEvent`, `PlanEvent`, `Step`),
  normalisation and release rules. Target compositions need several of them to coincide, which random generation
  rarely achieves (~10^-6 to 10^-9 per run for three orders, PLAN.md "Next").
- **W2. Steering specific to known faults, enabled implicitly by combinations of genes** (e.g.
  `Plan.holdsFinalPreAcceptReply()` enables `LateFastPath`). Evidence of over-fitting: `TUNED` 13/14 detected against
  `UNSEEN` 1/6; the `MINIMAL_OVERLAP` history (each of its three behaviours served different detections, and changing
  it either way lost some); `decide()`/`control()` are priority chains whose order is semantic (PLAN.md's five
  "refactoring hazards").
- **W3. Uniform delivery, blind to intent.** Whatever is not held is `random.pick(deliverable)`, so a message survives
  k decisions undelivered with probability ~(1 - 1/m)^k (~e^-15 for m = 20, k = 300). Late deliveries, and late
  events generally, happen only if scripted.
- **W4. Holds are not work-conserving**, so they need escape machinery (`STALL_DECISIONS`, `STEP_STALL_DECISIONS`,
  heal, release, recover early, poll throttling and its releases, fair timeouts, recurring advances), which was itself
  the source of the stalls and starvation of checkpoints 16 and 17, and costs hundreds of decisions per stall.
- **W5. The unit of ordering is too coarse.** Plan statuses give ~20 events per run, but the relations Accord's
  correctness arguments rest on are per replica (which replicas saw T1's PreAccept before T0's BeginRecovery;
  singleton quorum intersections).
- **W6. The genome is fragile.** Flips are positional; mutations change the meaning of other genes (via `normalise`
  and implicit steering); "drawn last, so other seeds are byte-identical" has accumulated RNG-order constraints.

### The direction

Shuffle the macro events a run is to visit, uniformly (subject to causality), and visit them in varied ways: decide
deliberately how the messages enacting each event are blended, and which recipients each reaches before the next
event. Protocol insight belongs in the vocabulary of events and (sparingly) in relational selectors, not in steering
for particular faults.

Basis: random walks over interleavings are exponentially biased against late events; priority-based schedulers fix
this (PCT, Burckhardt et al., ASPLOS 2010: a bug needing d ordering constraints is found with probability at least
1/(n k^(d-1)), with k counted in *scheduling points*, here macro events rather than decisions; Partial Order
Sampling, Yuan et al., CAV 2018). With ~100 macro events per run, a given order of three is ~1/6 where the protocol
permits it.

## 2. Principles

1. **No fault-specific steering** in the new director. A mechanism motivated by a fault must be general and is judged
   on the whole group, especially `UNSEEN` (as PLAN.md's "Direction" rule, now for the whole director).
2. **Everything nondeterministic is a deliberate scheduled event**, including failures and timeouts (section 3.5).
   Nothing fires "because nothing else could".
3. **Work-conserving.** The scheduler always does something enabled; a run can stall only through deliberate
   failures without recovery, i.e. a liveness finding or a vocabulary gap, never a held message.
4. **Genes are keyed, not positional.** Every schedule gene names a stable event key (section 3.1), so mutations stay
   meaningful and reproducers survive unrelated harness changes better than flips.
5. **Layers are pluggable.** Granularity of blending, cut selection and ranking are interfaces, so we can experiment.
6. **Relational selectors are a last resort.** Start with random selection; add a relational selector only when
   measurement (stage 0 or 3) or an expressibility gap (stage 2) shows the need, and keep each protocol-general
   (a quorum relation, not a fault).
7. **Keep `Scenario` frozen** as the baseline and as a second strategy until the new director matches it; do not
   refactor it in place (its Fingerprint constraints would make that very costly). No new steering in it.

## 3. Target design

### 3.1 Vocabulary

- **Flow**: an actor making progress, identified stably within a run:
  - transactions: `T<op>/coord` (original coordinator), `T<op>/rec<k>` (k-th recovery ballot, by first appearance),
    `T<op>/inval<k>`, `T<op>/fetch@<node role>` (Waiting progress log fetches);
  - topology: `E<c>/notify` (TopologyNotify and fetch replies), `E<c>/sync@<node>` (SyncComplete announcements),
    `E<c>/bootstrap@<node>` (max conflict query, sync point, data fetch);
  - `client/<op>` (submission and polls), and `background` (anything unattributed; to be driven to ~0).
- **Round**: one broadcast of a flow: a phase (PreAccept, Accept, NotAccept, Commit/Stable/Read, Apply,
  BeginRecovery, RecoverAwait, CheckStatus, ...) or a topology step; the `n`-th round of the same kind in a flow is
  distinct (retries).
- **Part**: a round's requests or replies, split by a **cut** into an *early* part (the recipients reached before
  the next part in the schedule may proceed) and a *late* part (the rest). Key:
  `(flow, round kind, occurrence, request|reply, early|late)`.
- **Start events**: the beginning of a flow that is not caused by a message: client submission, a progress log Home
  run that begins a recovery, a Waiting run that begins a fetch, an epoch change being applied.
- **Fate** of a part: `DELIVER`, `DROP` (then its awaited replies time out as a scheduled part), `FAIL`, or
  `SLOW` (the reply is reported slow, then delivered later).
- **Crash point** of a flow: after a given part, the flow's further rounds are dropped (today's "stop"); node-level
  faults (isolation of a node from a part until another, or for good) within the failure budget.
- **Schedule**: an order over part keys and start events, with a cut and fate per part and crash points per flow.
- **Configuration**: everything that is not ordering: cluster and topology seeds, keys and transactions, coordinators,
  votes, TxnId order, electorates, topology change kinds, the number of recoveries to attempt per transaction.

### 3.2 Classifier

`Parts.classify(Choice)` (implemented at stage 0, see section 5) gives each choice a key stable across runs of the
same configuration, from `ProtocolModel`-style message inspection (TxnId, ballot, message type), `MessageTask`
descriptions (topology), progress log kinds, and the awaited request (for timeouts). Messages are attributed to
flows by their root cause (`Pending#origin`, with named roots for decisions: `DirectedSimulation.Origin`). A flow
that coordinates at a recovery or invalidation ballot is labelled by it (`T0.REC1@n`, `T0.INV1@n`); a round is one
flow's requests of one kind sent while one decision is applied (`T0.REC1@n:BEGIN_RECOVER`, `T0.COORD@coord:COMMIT#2`).
Roles name nodes relative to transactions (`coord`, `coord:T1`, `n`).

### 3.3 Macro scheduling (which part proceeds)

A schedule is a random order over the keys of the parts and start events the configuration makes possible, drawn
uniformly subject to known causality (within a flow, rounds in order; replies after requests; late after early).
Parts that appear but were not anticipated (e.g. a retry) are inserted at a random later position, so repeats such as
polls cannot livelock the run.

Initial rule (to be validated in stage 1; pluggable):
1. `head` = the earliest part in the schedule not yet done (a part is done once its cut is reached, or for a late part
   once all its messages are delivered or fated).
2. If `head` has an enabled choice, take one (chosen by the blending layer, 3.4).
3. Else, if `head`'s flow has an enabled first-occurrence part, take the earliest: `head`'s prerequisites, or the
   round that replaces it (e.g. the coordinator took the fast path, so there is no Accept round; its Commit takes the
   slot, as `plan.controlling` skipping does today).
4. Else defer `head` (it does not block until it becomes enabled; record the deferral) and repeat with the next part.

So everything waits on `head` while `head`'s flow can progress, which expresses "B after A" where A is not yet enabled
(pure priorities cannot), and the scheduler is work-conserving. Deferral counts per pair measure which orders the
protocol makes infeasible.

**As built (stage 1, `schedule.Schedule`, `schedule.ScheduleDirector`).**
- **Priorities.** A schedule gives each part a priority in [0, 1]:
  - Each flow's chain (its start, then the early part of each slot: `FIRST`, `ACCEPT`, `COMMIT`, `APPLY`) takes
    sorted uniform draws, so independent chains interleave uniformly.
  - A late part is uniform after its early part.
  - A recovery's chain follows its coordinator's `FIRST` early part: before that round, only the coordinator knows
    the transaction, so a recovery would find nothing and its progress log would retry only later.
- **Rounds to slots.** A round occupies a slot if it is the first of its kind that the flow sends for its own
  transaction (for a recovery, at its first ballot). A recovery's NotAccept occupies `ACCEPT`; the Stable, Read and
  CommitInvalidate rounds occupy `COMMIT`. Every other round is *auxiliary*: retries, fetches, a second Commit, Await.
- **Auxiliary rounds** proceed just before the flow's next pending part, as its prerequisites. A kind that a flow
  repeats more than 8 times without otherwise progressing is throttled (e.g. a Waiting fetch re-run at network
  speed without learning anything). Repeats can't be placed at later positions instead: a recovery's first pass
  fetches one replica at a time, so later positions stall it.
- **Recovery starts.** A recovery's start is done once it coordinates at a ballot. Until then, it continues at its
  first node whenever that node's Home entry is queued (the first pass may only fetch). After 4 attempts it gives up.
- **Messages of unscheduled flows** are delivered only when no scheduled part can proceed: client polls, a
  recovery the schedule did not plan, and sync points.
- **When nothing can proceed:** finish if every client has its outcome; else time out a crashed flow's awaited
  replies, so that its client asks elsewhere; else pick fairly between the benign liveness actions (progress logs,
  reply timeouts) and releasing a throttled poll; and finally fire local timeouts.

### 3.4 Blending (how a part's messages are delivered)

An interface (`Blender`) choosing the next message among the enabled ones of the active part(s), and the recipients of
the early part. Default: round level, sequential, recipients in a random permutation per part. To experiment with:
blending two adjacent parts (interleaving their messages at random, with a per-run probability); per-replica
orderings as a finer layer. The cut size is a gene per part relative to the round's requirement for its shard
(`MINIMAL`, `ONE_SHY`, `SINGLE`, `ALL`, or any `k`), from a single table of quorum sizes per round kind (fast, slow,
recovery, electorate; and for topology steps, the slow quorum of the key shard's replicas of the epoch).

Selectors (who forms the early part) start as random permutations. Candidates for relational selectors, only if
needed (principle 6): prefer replicas that know / do not know flow X; include / exclude the coordinator of T<k>, a
recoverer, or the joining / leaving / flipped replicas of a change. These subsume `QuorumOverlap`,
`CoordinatorOverlap`, `RecoveryShape` and `OtherCoordinator`.

**As built (stage 1).**
- **Cuts.** Per shard, the early part holds the first k recipients in a seeded order. k is set by the slot's shape
  relative to the round's quorum (the coordinator counts if it is a replica):
  - `PreAccept`: the fast or the slow quorum (a gene);
  - `BeginRecovery`: the recovery quorum;
  - other rounds: the slow quorum.
- **Probes** (`-schedule-probes P`, default 0.3 per slot; `Schedule.ProbeGenes`): a round reaching a *single*
  replica, as a step of its own.
  - The replica's kind is relative to the round's transaction: its original coordinator (for recoveries' rounds),
    another transaction's coordinator, or a node that coordinates none of the run's transactions.
  - Its priority is uniform after the flow's previous step.
  - The probe's replica is one of the cut (moved to the front of the seeded order), taken out of the early part. So
    either the round first reaches that single replica alone, before the rest of its quorum, or the probe is the
    last of the cut, and the round is one short of it until the probe.
  - Like an early part, a probe that is due but not yet possible blocks later parts. So orders such as "T0's Commit
    reaches one non-coordinator replica, then T1 PreAccepts, then the rest of T0's Commit" are expressible.
  - A probe with no recipient of its kind is void (counted). One-transaction runs have no other coordinator.
- **Blending** (`-schedule-blend P`, default off): with probability P, a run draws a blend in [0, 0.5]. That is the
  chance that a decision takes from the next enabled part instead of the head. It is drawn last, so schedules
  without it are unchanged.

### 3.5 Timeouts and failures

All deliberate, as fates:
- **Reply timeouts and slow replies** (`AwaitingReply`: `TIMEOUT`, `SLOW`) never fire by themselves. A `DROP` or
  `SLOW` fate of a part creates a timeout (or slow) part for the awaited replies, scheduled like any other part, so
  *when* the coordinator notices is also sampled.
- **Local timeouts are disabled by default.** What they are today:
  - self-delivery timeouts (`LocalDelivery` slow/expiry; `AbstractCoordination.AbstractLocalExecute` expiry, e.g.
    `ExecuteTxn.LocalExecute`): the coordinator's message to itself, which bypasses the network. They are the
    self-recipient's fate in its round (e.g. `FAIL` of the coordinator's LocalExecute while its privileged vote
    commits, as `privileged-commit-fail-stable` needs). Firing one before the local work completes needs a yield
    point in `drainReady`, which only `LateFastPath` has today; generalise that hook (PLAN.md item 4) when we need it;
  - replica-side request expiry (`ReadData`, `Await`, `NoWaitRequest`): disabled;
  - coordinator slow timers (`ExecuteTxn`/`ExecuteEphemeralRead` read speculation): disabled; a `SLOW` fate later if
    wanted;
  - topology fetch deadlines (`PendingEpoch`) and durability requests: disabled (the latter already are), unless a
    topology part is dropped, when the deadline is that part's timeout.
- **Progress log runs** are start events of flows (Home: a recovery; Waiting: a fetch), scheduled like others; never
  offered as unstall actions.
- **Failure budget**: crash points, node faults and drops are checked centrally against each shard's `maxFailures`
  (isolated + excluded replicas, as `Scenario.isExcluded` caps today).

Consequence: with no held messages and every failure carrying its own timeout, `unstall`, `release`, `heal`,
`recoverEarly`, poll throttling and its releases, fair timeouts and recurring advances are unnecessary. A run that
still stalls is a liveness finding (or a gap in the vocabulary), which makes `-liveness-detects` meaningful.

**As built (stage 1).**
- **Fates.** Late parts take `DELIVER` (70%), `DROP` (15%) or `FAIL` (15%). A dropped request's awaited reply times
  out in a timeout part, uniform after the late part.
- **Crashes.** Coordinators crash with probability 0.5, at a uniform position in their chain. A first recovery that
  a second follows crashes with probability 0.75. Recoveries per transaction: with a crashed coordinator, 1 (70%) or
  2; otherwise 0 (70%) or 1 competing recovery. A Waiting fetch is planned with probability 0.3.
- **What a crash means.** The flow's later requests, and all replies to it, are dropped. Its requests already in
  flight remain, delivered at their parts' positions (stale messages). The node stays a replica.
- **Local timeouts** fire only as the last resort of the liveness fallback.
- **Node faults** (added after stage 1; `-schedule-faults P`, default 0.5; `Schedule.FaultGenes`):
  - **Count.** With probability P, a run draws 1-3 faults.
  - **Timing.** Each fault isolates a node at a uniform priority. With probability 0.5 it heals at a uniform later
    one; otherwise it lasts for the rest of the run.
  - **Targets**, relative to the run's flows so that genes mean the same across runs (relational selectors for
    nodes; principle 6):
    - any node, by index;
    - a transaction's coordinator;
    - a recipient of a part of a coordinator's round in some slot (e.g. a replica that received a leaked Commit:
      checkpoint 7's `EXCLUDED_WITH_LEAKED`);
    - the node at which a recovery began.

    A target that can't be resolved yet (the round has reached no one; the recovery has not begun) defers the fault
    like any other part.
  - **Budget.** A fault that would isolate more than a key shard's `maxFailures` replicas at once is rejected (and
    counted).
  - **While isolated:**
    - the node's requests sent after its fault fail at once (the connection is refused), and its replies are
      dropped;
    - messages to it fail at their part's position, so when the sender notices is still sampled; those with no
      callback are dropped;
    - it runs no progress log (a client outside the cluster can still reach it);
    - its requests are lost (its callbacks wait for as long as it is isolated);
    - its messages sent before the fault remain in flight (stale).
  - **Lost replies.** A reply lost to isolation, in either direction, times out in the liveness fallback once its
    node is not isolated, including a client's poll (otherwise it would wait forever).
  - **Clients**, rather than the fault model, are weakened. Clients hear from their coordinator, and recovery
    coordinators reply to them directly, but only when they apply the transaction; clients poll only through their
    coordinator. So once no message can proceed, and before the clock advances:
    - a client whose transaction's outcome a reachable replica knows is told it by that replica (invalidated, or
      applied with the replica's result, as `CheckOnResult` reports it);
    - a client whose transaction no reachable node has any record of (e.g. known only to its isolated coordinator)
      is told it is lost, as a client timing out would conclude.

    So a minority may stay isolated for the rest of the run. A transaction some reachable replica knows but that
    never completes is a stall, i.e. a potential liveness finding.
- Throttling had to come back in a reduced form (more than 8 repeats). The rest of the escape machinery is gone.

### 3.6 How today's concepts map

| today | new design |
|-------|------------|
| controlled phase, target, shape, quota | cut of a round |
| leak | crash point after part of the next round |
| stop, coordinator role, isolation, `EXCLUDED_WITH_LEAKED` | crash points and node faults |
| `QuorumOverlap`, `CoordinatorOverlap`, `RecoveryShape`, `OtherCoordinator` | selectors (if needed at all) |
| lagging replicas | late parts / per-replica ordering |
| `submitAfter`, gates, recovery gates, `recoverAfter`, `isDue`, race triggers | the order of parts and start events |
| epoch orders; learn / ready / max conflict shapes; change triggers | order, cuts and fates of topology parts; the change's start event |
| `LateFastPath` | a late reply part after the recovery's BeginRecovery part; self-delivery fate with a yield point |
| `MultiShardWaiting` | Waiting fetch flows, with `FAIL` fates |
| `RecoverAwaitFanOut` | `SLOW` fates and timeout parts |
| votes, TxnId order, electorates, keys, coordinators, change kinds | configuration (unchanged) |
| flips | keyed schedule mutations (perturbations remain for explore) |

### 3.7 Search

- Directed: a fresh random configuration and schedule per run.
- Guided: mutations of the schedule (move a part, swap adjacent parts, reverse a segment; change a cut, fate or crash
  point) and of the configuration. Features: branch events, outcomes, and per-replica cross-flow arrival orders
  (which flow's round reached each replica first), replacing plan-level temporal features.
- Kendall tau (pairs ordered differently) as the mutation distance (adjacent swap = 1, reversal = large); as a
  diversity target only if weighted by relevance (pairs of parts sharing a replica or key), since runs are cheap
  (~1-4ms) and diversity is not the bottleneck.

### 3.8 Code layout

A subpackage `accord.test.impl.directed.schedule`: `Parts` (classifier, keys), `Schedule` (genes, generation,
mutation, lineage), `ScheduleDirector` (macro rule, budget), `Blender` implementations, `Cuts` (quorum size table).
`Genome` is split so that configuration genes are shared by both directors; `Scenario`'s genome keeps its existing
encoding and lineages (so `Fingerprint` and `KnownDetections` remain valid for it). Tools take `-director
scenario|schedule` (default `scenario` until stage 5).

## 4. Stages

Each stage ends with its results recorded in this file (section 5) and a commit.

### Stage 0: classifier and timelines (no behaviour change) [done; results in section 5]

- `Parts` classifier; per-run timeline recorder (`-Daccord.directed.timeline=<file>`): for each decision its part,
  verb and decision category; held separately from `events` so that guided features are unchanged.
- Analysis tool (`Timelines`): occurrence of each part key; P(A before B) for pairs not fixed by causality; per-replica
  cross-flow arrival orders; how long late parts wait (in decisions and in intervening parts); which decision
  categories enact each part (e.g. are recoveries begun by `isDue`, by unstall, or randomly).
- Run on `Scenario` for `control` (narrow options), `-ops 1-3`, and `control-epochs` with the adopted epoch options.
- Done when: Fingerprint byte-identical; fraction of unclassified (`background`) decisions reported and small; a
  written summary of the biases of today's director (which confirms or refutes W3 and W5 with data).

### Stage 1: schedule director, single epoch [done; results in section 5]

- `Schedule` generation (uniform order subject to causality; cuts; fates; crash points; budget), `ScheduleDirector`
  with the macro rule of 3.3, the default `Blender`, timeouts as fates (3.5), local timeouts disabled.
- FaultBench / ParallelBench / DirectedBurn support (`-director schedule`), lineages, and a fingerprint corpus of its
  own.
- Done when: controls (`@control`) are clean, with no inconclusive runs, over at least 2 x 120s x 2 modes; throughput
  within 2x of `Scenario`'s; deferral and budget rejection rates reported.

### Stage 2: expressibility

- A textual form for schedules, and hand-written schedules reproducing several `TUNED` faults by construction (e.g.
  `instability`, `discard-preaccept-deps`, `stable-fast-ignore-promised`, `privileged-commit-fail-stable`,
  `not-accept-precommitted` with `-keys 2`).
- Done when: each either reproduces, or its gap is described and closed generically (a vocabulary item, a fate, a
  yield point, or, last, a relational selector).
- **Approach (agreed after stage 1's node faults and probes, which left the preview at `TUNED` 4/14):** rather than
  only hand-writing schedules, *extract* them from `Scenario`'s reproducers (`KnownDetections`, one per `TUNED`
  fault), whose configuration (topology, coordinators, votes, TxnId order) is shared with the schedule director for
  the same genome. Extraction is used only to diagnose the vocabulary, never to steer generation.
  1. Extract at the finest level (every request, reply and timeout a part of its own, with its own fate), to check
     the director's mechanics; a failure there is a mechanics gap, not a vocabulary one.
  2. Coarsen step by step towards the generator's vocabulary (replies with their requests; one early and one late
     part per slot; one fate per part; isolation as node faults; cuts by shape), running each level with several
     director seeds. Where detection is lost names what the vocabulary lacks.
  3. Ablate the coarsest reproducing schedule's genes, to measure each fault's depth and its probability under the
     generator: evidence for stage 3's tuning, judged on the whole group.
- Priorities (agreed): discover all of `TUNED` first (all are targets; `UNSEEN` keeps us honest, and may need
  vocabulary we find missing). Budgets per detection may eventually be long (days of compute), but development
  iterates on short trials.

### Stage 3: random schedules measured

- ParallelBench, both directors, `@control,@tuned,@unseen` (6 trials x 120s per mode), compared per config.
- Success: `UNSEEN` mean P@120s significantly above `Scenario`'s (0.03 guided, 0.00 directed at checkpoint 15); controls
  clean. `TUNED` is tracked (13/14, mean P@120s 0.78 directed for `Scenario`) but does not gate.
- Then tune generation (cut and fate distributions, blending), judged on the whole group, never on one fault.

### Stage 4: guided search over schedules

- Keyed mutations and per-replica order features (3.7); compare guided with directed for the new director.

### Stage 5: epochs

- Topology flows and parts (notify, sync, bootstrap) in the schedule; the change's start event replaces triggers;
  retire epoch orders and shapes for the new director. Measure `EPOCH` and the epoch controls.

### Stage 6: retire steering

- When the schedule director matches or beats `Scenario` on `UNSEEN` and `EPOCH`, and covers most of `TUNED`: make it
  the default, keep `Scenario` only for its `KnownDetections`, and stop maintaining its steering. Decide then whether
  to delete it.

## 5. Results

### Stage 0 (done): classifier and timelines

**Tooling.**
- `schedule.Parts` classifies every decision and message by `Flow` and `Round`; `schedule.TimelineStats`
  aggregates runs; `Timelines` is the command line tool (`-config`, `-runs`, `-loop-seed`, `-min-fraction`, `-top`,
  `-pairs <regex>`, plus scenario options). `-Daccord.directed.timeline=<file>` appends each run's classified
  decisions and rounds to a file (for single runs). `DirectedBurnTest.testTimelinesClassified` checks that every
  decision is classified, in narrow and epoch runs.
- Attribution is by root cause: each task carries the root event that began it (`Pending#origin`). Decisions other
  than deliveries, and the director's own work (`Scenario.applyEpochChange`), now have a named root
  (`DirectedSimulation.Origin`, a `Pending.Root`) instead of the anonymous `NONE`, and `TestProgressLogs.accept`
  keeps such a root rather than resetting it. Origins matter to the simulation only if recurring, so this is
  behaviour-preserving.
- Checked unchanged: Fingerprint byte-identical with and without recording
  (`-Daccord.directed.recordParts=true`); decision hashes of 40 epoch-change seeds identical, with and without
  recording, against the previous commit; `BurnTest -s 1` 956/0/41/2/1; `KnownDetectionsTest`, `DirectedHarnessTest`
  and `DirectedBurnTest` pass.
- Coverage: 100% of decisions classified in all three measurements below.

**Measurements.** `Scenario` with the narrow options (`-keys 1 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`),
`-loop-seed 51`. Three sets of runs: 20k with `-ops 1-2`; 20k with `-ops 1-3`; and 5k of `control-epochs` with its
adopted epoch options. Each run averages ~80 decisions (1-2 ops). Pair statistics compare the first deliveries of
the first instance of each round key per run. P(A before B) is over runs where both occur. "Disagree" means that,
of two rounds' common recipients (at least 2), some received A first and others B first.

1. **Every start event is set by a rule; only message order is random.** By decision category:
   - Progress log Home runs (recoveries):
     - 1-2 ops: planned `recover` 43%, `continue recover` (MaybeRecover's second pass) 23%, unstall 15%,
       competing 10%, by coordinator 9%;
     - 1-3 ops: unstall 24%;
     - epochs: unstall 46%.
   - Waiting runs: unstall 100%.
   - Reply timeouts: "timeout stopped coordinator" 81%, unstall 19% (epochs: 51% / 49%).
   - Local timeouts: unstall, except `LateFastPath`'s.

   So when any recovery, fetch or timeout happens is never sampled. (Also, `Scenario` labels every `FAIL` as "deny
   fast quorum", including failures of recovery rounds.)
2. **Orders between transactions are skewed wherever a rule decides them.** Of 231 cross-transaction pairs of
   round keys (each pair occurring in at least 2% of runs), the less frequent order has probability:
   - below 1% for 37 pairs;
   - below 10% for 92;
   - 40-50% for 32.

   Examples:
   - The earlier transaction's recovery almost always follows the later one's coordination: T0's BeginRecovery
     precedes T1's PreAccept in 8.8% of runs, T1's Accept in 12.4%, and T1's Commit in 15.1%. T0's recovery Apply
     precedes T1's PreAccept in 3.6% (`Recoveries.isDue`).
   - T1's recovery follows T0's Accept in 90% of runs, and T0's Commit in 86%.
   - The original coordinations are more balanced: T0's Accept vs T1's PreAccept 49.9%; T0's Commit 40%; T0's Apply
     25%. T0's PreAccept precedes T1's in 86.6% (`submitAfter`).
   - Two transactions' recoveries: the order of their BeginRecovery rounds is ~50/50 (45%), but recipients disagree
     in only 11% of runs (a single active recovery at a time).
3. **Rounds rarely blend at replicas, least where the recovery faults live.**
   - Within a transaction, the original coordinator's rounds vs its recovery's: recipients disagree in 1.6-2% of
     runs, and the recovery's BeginRecovery precedes the original's Accept at every common replica in 4%. So a
     stopped coordinator's stale messages reaching replicas after recovery began (what
     `stable-fast-ignore-promised` and `privileged-commit-fail-stable` need) happen essentially only through the
     leak and `LateFastPath` steering.
   - Competing recoveries are sequential: REC2's BeginRecovery follows REC1's at every common recipient in 95.6% of
     runs (disagree 4.4%).
   - Across transactions: 50 of 86 pairs disagree in under 10% of runs; the most is ~45% (T0's Apply vs T1's
     PreAccept).
4. **Late delivery is common but short.**
   - 43-86% of rounds (by key) still have deliveries after their flow's next round was sent.
   - But a round's deliveries spread over a median of 7-16 decisions (p90 30-40). 1.9% of rounds spread over at
     least 64 decisions, and 0.25% over at least 128.
   - So "late" means tens of decisions: a message held across another flow's whole lifecycle happens only when a
     rule scripts it.
5. **Epochs.**
   - TopologyNotify reaches nodes over a broad window (spread: median 45, p90 151 decisions).
   - Its first delivery follows T0's PreAccept in 99% of runs (changes are triggered by plan events).
   - T0's recovery precedes the first TopologyNotify in 4.7% of runs, and the first SyncComplete in 19%.
   - Epoch runs lean on stall escapes (half their recoveries and timeouts).

**Implications for stage 1.**
- Start events (beginning a recovery or fetch, firing a timeout) are the most biased, so they must be scheduled
  parts, not rules or stall escapes.
- Blending of different flows' rounds at replicas must be generated deliberately (cuts with late parts, the
  blending layer), especially for two cases:
  - a transaction's original coordination against its recovery;
  - competing recoveries.
- Holding a part across another flow's lifecycle must be an ordinary outcome of the schedule, not the tail of a
  random walk.
- Stage 1 is measured with the same tool. The target: pairs not constrained by causality near 50%, and substantial
  disagreement between recipients.
- Caveats of these measurements:
  - pair statistics use first deliveries only;
  - incremental fetches (CheckStatus sent one replica at a time) appear as successive occurrences;
  - the `#3+` keys aggregate repeats.

### Stage 1 (done): schedule director, single epoch

**What was built** (design as built: sections 3.3-3.5, "As built"):
- `schedule.Schedule`: the genes, drawn from the genome's director seed.
- `schedule.ScheduleDirector`: the macro rule, cuts, fates, crashes, throttling, the liveness fallback, and optional
  blending.
- `schedule.ScheduleContext`: the run's configuration, implemented by `ScenarioState.scheduleContext()`.
- `-director schedule` and `-schedule-blend P` are scenario options, so genomes, FaultBench, ParallelBench and
  reproducers carry them.
- The new director reuses `Scenario` only for configuration: requests, coordinators, TxnId issuance, vote
  injection, oracles and the report. `Scenario`'s listeners still run but do not affect it.
- Epoch changes are ignored (stage 5).
- `Fingerprint` has a separate corpus for it (narrow and 2-key, 1,700 runs). Baseline: `FINGERPRINT schedule combined
  bad353bf4ad04b05 actions 25fe0aca16fadf0b`. `Scenario`'s baseline is unchanged (`afa43d1db6972e79`), as is
  `BurnTest -s 1`.
- `DirectedBurnTest.testTimelinesClassified` also runs scheduled genomes.

**Problems found while building it, and their resolutions:**
- A crashed coordinator's client never learned the outcome: it hears through its coordinator. Fixed by timing out a
  crashed flow's awaited replies first in the liveness fallback.
- A Waiting fetch re-ran at network speed without learning anything (the "known finding" of PLAN.md), and starved
  everything once it ranked first. Fixed by throttling a kind repeated more than 8 times without progress; throttled
  rounds are released fairly by the fallback. The fallback-starvation pattern of checkpoint 17 reappeared exactly.
- Recoveries were delayed relative to their genes. Two causes:
  - they started before any replica knew the transaction; recovery chains now follow the coordinator's first round;
  - a recovery's first pass fetches one replica at a time, and treating those fetches as repeats stalled it.

  Afterwards, T0's recovery precedes T1's PreAccept in 15-18% of runs (the genes give ~27%; the rest is the
  progress log's two passes), T1's Accept in 35%, and T1's Commit in 57-60%. In stage 0 the figures were 8.8%, 12%
  and 15%.

**Measurements against stage 0.** Timelines, 20k control runs, 1-2 ops:
- **Start events are scheduled:**
  - 92% of recovery starts (0% under `Scenario`);
  - 74% of Waiting runs (0%);
  - 41% of reply timeouts, the rest being crashed coordinators timed out for their clients.
- **Cross-transaction orders are symmetric where nothing constrains them:** T0 vs T1 PreAccept 49.5% (was 86.6%),
  Accept vs Accept 48.9%, Commit vs Commit 49.9%.
- **Rounds blend more at replicas:**
  - a transaction's original coordination vs its own recovery: of 78 pairs, 44 have recipients disagreeing in 10-40%
    of runs (under `Scenario`, 2 of 37 did);
  - competing recoveries still barely interleave (3-9%) without blending, but 30-40% with `-schedule-blend 1`.
- **Throughput:** 1,300-1,400 runs/s directed and ~950 guided (`Scenario`: ~1,250 and ~700).

**Acceptance.** All five controls (`control`, `medium-path-quorum-fixed`, `no-medium-path-fixed`,
`replica-execution-fixed`, `track-stable-fixed`), directed and guided, 2 trials of 120s, `-liveness-detects true`:
- **clean, with no inconclusive runs at all**: 2.79M runs in 2,400 CPU-s (`bench/sched-s1-accept`);
- likewise with `-schedule-blend 0.5`: 2.76M runs (`bench/sched-s1-accept-blend`).

**Preview of stage 3** (directed, 2 trials of 120s, no tuning; `bench/sched-s1-faults{,-blend}`):
- **`TUNED` 4/14, mean P@120s 0.25; `UNSEEN` 0/6.** `Scenario` at checkpoint 15 (6 trials): 13/14 at 0.78, and
  0/6 directed.
- Detected, with no fault-specific steering:

  | fault | schedule director | `Scenario` |
  |---|---|---|
  | `stable-fast-ignore-promised` | MTTD 0.2s | 0.1s |
  | `rejected-no-medium-path` | 0.7s | 0.6s |
  | `discard-preaccept-deps` | 62s | 22s |
  | `instability` | 1/2 trials | MTTD 18s |
- Blending made no difference to detection (4/14, similar times).
- Activated at high rates without harm: `fast-quorum-medium-path` ~840/s, `privileged-skip-earlier-wait` ~400/s,
  `committed-no-wait` ~70/s, `recover-skips-unstable-dep` ~75/s. So the states are reached, but not the
  compositions that do harm: stage 2 should explain which.
- Barely reached: `privileged-commit-fail-stable` (0) and `not-accept-precommitted` (0.1/s).

**Known gaps (for stage 2):**
- (Done, see "Node faults" below.) No node faults or isolation. `EXCLUDED_WITH_LEAKED` (a replica that applied a
  stopped transaction, isolated from its recovery) was what made checkpoint 7's detections possible.
- **No self-delivery fates.** The coordinator's LocalExecute timing out needs a yield point, which
  `privileged-commit-fail-stable` needs.
- **No relational selectors.**
- **Guided search** can only redraw a whole schedule (by mutating the director seed) until stage 4's keyed
  mutations.

### Node faults (after stage 1)

Design: section 3.5, "Node faults". `-schedule-faults P`, default 0.5, is drawn last, so schedules without faults are
unchanged.

**Problems found while building it:**
- **A client poll waited forever.** Its coordinator was isolated while the poll was in flight, its replies were
  dropped, and the fallback never times out client polls. Generalised: a request from an isolated node fails at
  once, and any reply lost to isolation times out in the fallback, whoever awaits it.
- **A permanently isolated coordinator was never healed.** Its client's retries kept the clock advanceable, so the
  fallback was never reached. Isolation with no heal of its own now ends once no message can proceed, before the
  clock advances.

**Measurements:**
- **Timelines, 20k control runs:**
  - all pass, at the same CPU cost as without faults;
  - about 14k isolations: 5.7k of any node, 5.2k of coordinators, 2.4k of recipients of a part, 0.8k of recoverers;
  - 1.4k faults rejected by the budget, and 4.8k never resolved (mostly recipients of rounds that never happened);
  - 7k heals in the schedule and 7k in the fallback.
- **Fingerprint:** `schedule combined 7ab2986f93f330a8 actions ce9ca6bd345300e6` (`Scenario`'s baseline unchanged).
- **Acceptance** (`bench/sched-nf-accept`): all five controls, both modes, 2 trials of 120s, `-liveness-detects
  true`: clean, with no inconclusive runs (2.57M runs). Throughput is ~7% lower (1,220-1,300 runs/s directed, ~880
  guided).
- **Preview** (`bench/sched-nf-faults`, directed, 2 trials of 120s): unchanged at `TUNED` 4/14 (the same four faults,
  at similar times) and `UNSEEN` 0/6.

  The compositions in which isolation matters need several genes to coincide. For `instability` (checkpoint 7):
  the coordinator's Commit reaching a single replica, the coordinator crashing right after it, both of them isolated
  before recovery, and a second transaction interleaved with the recovery. That's ~10^-5 per run before ordering. So
  the vocabulary may express it, but random generation rarely composes it. Stage 2 (writing such schedules by hand)
  checks the first; stages 3 and 4 (tuning the distributions, guided mutation of keyed genes) address the second.

### Clients that need no coordinator, permanent faults, and probes

**Clients.** Healing faults to let clients finish corrupted the fault model, so the client model is weakened instead
(section 3.5, "Clients"): once no message can proceed, a client is told its outcome by any reachable replica that
knows it, or told its transaction is lost if no reachable node knows its definition or outcome. Faults without a
heal now last the whole run.

**Problems found:**
- **A client could not reach a coordinator isolated before its submission,** so the run stalled. Clients are
  outside the cluster, so they now reach it. A transaction known only to that coordinator is lost to its client.
- **An isolated node's client polls failed fast and retried for ever** against the fault (and would eventually report
  a failure). An isolated node's requests are now lost instead, and its callbacks wait.
- **A transaction known only to its isolated coordinator,** which had begun to invalidate it, left the other
  replicas with only `NotDefined` records and an invalidation promise. No reachable node can complete it, so it is
  lost to its client: hence "definition or outcome" in the rule above, rather than "any record".

**Probes** (section 3.4, "Probes"; `-schedule-probes P`, default 0.3 per slot). In 20k control runs: ~28k probes at
their own positions and ~11k pulled forward as prerequisites. ~7.5k "other coordinator" probes were void,
mostly in one-transaction runs; ~1.6k "coordinator" probes were void, mostly when the recovery ran at the coordinator
itself.

**Measurements** (20k control runs, all pass, ~21s CPU as before; ~6k clients told by replicas, ~700 told their
transaction was lost):
- **Fingerprint:** `schedule combined 39281e24188f687c actions d6608fc308465959` (the last fix to the client model
  changes no corpus run); `Scenario`'s baseline is unchanged.
- **Preview** (directed, 2 trials of 120s, `bench/sched-pr-faults`): `TUNED` 4/14, mean P@120s 0.26 (the same four:
  `stable-fast-ignore-promised` 0.4s, `rejected-no-medium-path` 2.0s, `discard-preaccept-deps` 27s from 62-70s,
  `instability` 1/2); `UNSEEN` 0/6.
- **Acceptance:** the first run found a liveness failure in `medium-path-quorum-fixed` (guided): the last problem
  above. After the fix (`bench/sched-pr-accept2`; all five controls, both modes, 3 trials of 120s, `-liveness-detects
  true`): **clean, with no inconclusive runs** (4.04M runs in 3,600 CPU-s; ~1,300 runs/s directed, ~900 guided).

### Stage 2 (in progress): extraction, minimisation and relaxation of `Scenario`'s reproducers

**Tooling** (all in `accord.test.impl.directed`; ~2 minutes for all 15 reproducers):
- **Text form** (`Schedule.toText` / `Schedule.parse`; `DirectedBurn -director schedule -schedule-file f`): one line
  per flow, slot, wave, aux wave, local timeout, fault. Positions are printed exactly, so a schedule round trips.
- **Explicit genes**, which are never drawn, for extracted and hand-written schedules:
  - *waves*: a slot's explicit parts, each the requests to, replies from, timeouts and slow-marks of listed nodes at
    a position, with a fate;
  - *aux waves*: positions for auxiliary rounds' messages, keyed by (`Round.kindKey`, recipient, n-th such request
    in the flow);
  - start nodes of recoveries and fetches;
  - `NodeTarget.NODE` (isolate a node by id);
  - *local timeouts*: fire a flow's local timeout of a class (e.g. `ExecuteTxn.LocalExecute`) as soon as it is
    registered, via `shouldYieldOnTimeout`; this is the self-delivery fate of 3.5;
  - several Waiting fetches per transaction.

  Random schedules are unchanged (both Fingerprints identical).
- **`schedule.Extraction`**: a run's timeline (`Parts`) to a schedule.
  - At the finest level, every request, reply, timeout and slow-mark of a slot's round is a wave of its own, at its
    decision's position, with its fate. Auxiliary rounds likewise.
  - Messages still in flight at the end go to the end of the schedule.
  - A node is isolated just after its last delivery, if messages to it fail afterwards.
  - Positions are `call / scale`, all below 0.1.
- **`ScheduleExtract`** runs every `KnownDetections` reproducer under `Scenario`, extracts its schedule, and runs
  that schedule with the schedule director over 10 director seeds, checking that `control` passes. Options:
  - `-minimise true`: **`schedule.Minimisation`** greedily removes each feature the generator cannot draw, keeping
    a feature only if detection drops below half of the exact level's. The features are: aux positions, reply
    positions apart from their requests', explicit timeouts, non-delivery fates, extra parts of a slot (merged with
    a neighbour), start nodes, node faults, local timeouts; a flow's dropped replies may also become a crash. It
    reports the *residue*: what remains that the generator cannot draw.
  - `-relax N`: **`schedule.Relaxation`** redraws one aspect of the minimal schedule as the generator would, N
    times, to estimate P(aspect suitable | the rest). The aspects are: order (positions as the generator draws
    them), recipients (an independent permutation per slot), start nodes (the director's choice), fault nodes, and
    all of these together.
  - `-sensitivity N`: **`schedule.OrderSensitivity`** perturbs the order locally and finds the pairs whose
    reversal never detects. It is only a local view, since distant pairs are rarely reversed, so it under-counts
    constraints; trust `-relax`'s order figure.

**Mechanics: every reproducer reproduces from its exact extraction (15/15, 10/10 director seeds, `control`
clean).** Mechanics gaps found on the way, and fixed generically:
- **Crash semantics.** `Scenario`'s "stop" is not a crash: the stopped coordinator still hears replies (e.g.
  `LateFastPath`'s held PreAcceptOk) and still sends rounds other than its phases'. Exact extraction therefore uses
  fates, not crashes. Minimisation may then turn dropped replies into a crash.
- **Auxiliary rounds' timing mattered.** In `propose-no-mark-unstable`, a recovery's Commit retry and Read must
  interleave with another recovery's first pass. Hence aux waves.
- **A recovery start in progress pulled its flow forward.** A recovery's start is not done until it coordinates at
  a ballot, so it stays the head while its first pass runs. The pull-forward rule then ran the whole first pass
  contiguously. It no longer does so for flows with explicit aux positions; behaviour without them is unchanged.
- **Slow replies** (`RecoverAwaitFanOut`'s SLOW), **local timeouts** (`LateFastPath`'s LocalExecute), **several
  Waiting fetches** and **messages left in flight** (the `not-accept-precommitted` NotAccept held to the end) each
  needed an explicit gene.
- **Isolation must start early.** Placed just before the first failure, it fell inside a recovery's first pass.

**Residue after minimisation** (`ScheduleExtract -minimise true`):

| fault | residue the generator cannot draw |
|---|---|
| instability | (a node fault by id) |
| discard-preaccept-deps | 1 reply apart, 2 extra slot positions, 3 start nodes |
| committed-no-wait | 2 start nodes |
| recover-await-committed | 2 aux positions, 2 start nodes |
| stable-fast-ignore-promised | 1 reply apart (the coordinator hears a fast vote only after the recovery's NotAccept) |
| privileged-commit-fail-stable | 1 local timeout, 1 reply apart |
| not-accept-precommitted | 16 aux positions (Waiting fetches/invalidation), 2 start nodes |
| medium-path-quorum | 1 start node |
| fast-quorum-medium-path | 1 start node |
| propose-no-mark-unstable | 1 node fault, 1 start node |
| privileged-skip-earlier-wait | 1 node fault, 2 start nodes |
| recover-accept-skip-wait | 2 start nodes |
| privileged-coord-wp | 3 replies apart, 1 extra slot position, 1 start node |
| rejected-no-medium-path | 2 replies apart, 1 extra slot position |
| recover-coord-vote-wait-rf | 3 replies apart, 1 extra slot position, 1 start node |

So the vocabulary gaps are:
- **reply positions independent of their requests'** (5 faults; the coordinator learns of a vote late);
- **which node begins a recovery** (12 faults). Usually exactly one node works, partly because explicit waves name
  recipients relative to that recoverer;
- extra parts per slot (4, beyond early/late);
- aux positions (2);
- the local-timeout fate (1).

Everything else (crashes, late parts, fates, isolation) is in the vocabulary.

**Probability under the generator, given the rest of the minimal schedule** (`-relax 400`; detection fraction
over 400 redraws, each with its own director seed; "baseline" is the minimal schedule over director seeds alone):

| fault | baseline | order | recipients | start nodes | fault nodes | all |
|---|---|---|---|---|---|---|
| instability | .62 | .025 | .20 | .62 | .36 | 0 |
| discard-preaccept-deps | .35 | 0 | .008 | .19 | .35 | 0 |
| committed-no-wait | .51 | 0 | 0 | .09 | .51 | 0 |
| recover-await-committed | .51 | 0 (aux) | .003 | .09 | .51 | 0 |
| stable-fast-ignore-promised | .69 | .055 | .69 | .69 | .69 | .033 |
| privileged-commit-fail-stable | .60 | .093 | .30 | .60 | .60 | .040 |
| not-accept-precommitted | .31 | 0 (aux) | 0 | .04 | .31 | 0 |
| medium-path-quorum | 1 | .12 | .035 | .23 | 1 | 0 |
| fast-quorum-medium-path | .47 | 0 | 0 | .065 | .47 | 0 |
| propose-no-mark-unstable | .33 | 0 | .003 | .20 | .19 | 0 |
| privileged-skip-earlier-wait | .65 | 0 | .078 | .07 | .15 | 0 |
| recover-accept-skip-wait | .43 | .01 | 0 | .06 | .43 | 0 |
| privileged-coord-wp | .62 | .015 | .065 | .15 | .62 | .003 |
| rejected-no-medium-path | 1 | .43 | .27 | 1 | 1 | .24 |
| recover-coord-vote-wait-rf | .24 | 0 | .005 | 0 | .24 | 0 |

All of this is *conditional* on the structural genes of the minimal schedule (which flows exist, crash slots,
fates, cut sizes), which have their own probabilities.
- **Order is the largest factor.** Redrawing positions alone leaves a detection in fewer than 1 in 400 runs
  (relative to baseline) for 9 of 15 faults. Local sensitivity finds 4-36 essential pairwise orders per fault.
- **Recipient identity is the second.** It is 0 to .008 for 8 faults. The recipients matter relative to the
  *configuration* (which replicas carry injected votes, are electors, or coordinate the other transaction), not
  only relative to each other. Correlated orders shared between slots (`recipients-shared-1/2`: each slot takes
  one of 1-2 per-run orders, forwards or reversed) did not help at all.
- **Start nodes** are a factor of ~.05-.3. For `recover-coord-vote-wait-rf` (T0's coordinator must recover T1)
  the director never chooses the right node.
- So even with the vocabulary, a random generator is far too diffuse for 12 of 15 faults. Detection within 120s
  at ~1300 runs/s needs roughly 1e-5 per run. Here the joint factor ("all") is below 1/400 for 12 faults, before
  counting the structural genes' own probabilities (not yet measured).

### Stage 2, continued: selectors, start roles, late replies, local timeouts (agreed order: vocabulary and selectors first, then order)

**Built** (all opt-in, drawn last, so random schedules are unchanged without them; Fingerprints identical):
- **Selectors** (`Schedule.SelectorGenes`; `-schedule-selectors P` per slot): order a round's recipients so that
  those with a relation to the run come first (`prefer`) or last (`avoid`). The relations are `COORDINATOR`,
  `RECOVERER`, `VOTED` (an injected vote), `SAW` (received a given flow's slot round) and `KNOWS` (a transaction's
  footprint: its coordinator and every node that has received one of its slot rounds).
- **Stances** (`FlowGenes.stance`; `-schedule-stances P`): one `KNOWS` selector for all of a flow's slots. This is
  the general form of `Scenario`'s quorum overlap and maximal-knowledge recovery.
- **Start roles** (`FlowGenes.startRole`; `-schedule-start-roles P`): a recovery begins at its own coordinator,
  another transaction's coordinator, a replica that received the original PreAccept, or one that did not.
- **Late replies** (`Schedule.LateReplyGenes`; `-schedule-late-replies P` per slot): one early recipient's reply
  at a position of its own. This is the general form of `LateFastPath`'s held final PreAcceptOk.
- **Local timeouts** (`-schedule-local-timeouts P` per coordinator): the coordinator's LocalExecute times out as
  soon as it is registered (the self-delivery fate of 3.5).
- **Bench tooling** (`ScheduleExtract`):
  - relative waves with explicit orders (`Relaxation.toRelative`). Minimal schedules name *positions* in a round's
    order, not ids, which removed an accident of the id form: unlisted recipients were silently delayed when a
    recovery started elsewhere;
  - `-roles` annotates critical slots' recipients with their roles;
  - `-score-options N` scores every discrete option per slot and per recovery, so that any distribution's score is
    a mixture. The analysis script is `bench/analyse-options.py` (run on `bench/score-options.out`), outside the
    repository like the other bench results;
  - `-Daccord.directed.relax=<regex>` restricts the relaxations run.

**Bench findings:**
- Per slot, the best option often raises a critical slot from ~0.1-0.3 to ~0.9. The best options are few and
  recurring:
  - a coordinator's rounds avoid or prefer *the other transaction's footprint* (`KNOWS`);
  - a recovery's first round prefers its own transaction's footprint (maximal knowledge), or a coordinator.

  But each critical slot needs its own option, so drawn distributions dilute this. The geometric mean gain over
  faults in P(every slot's recipients suitable) is about 2x. Gains of 10-100x are confined to faults whose joint
  probability stays near 0: `not-accept-precommitted`, `fast-quorum-medium-path`, `propose-no-mark-unstable`,
  `recover-await-committed`.
- Start roles: `OTHER_COORDINATOR` is essential for `recover-coord-vote-wait-rf`, where the director's own choice
  never finds it. `SAW_FIRST` helps several faults; a mixture gains about 1.4x on average.
- Jointly (`all-generator` vs `all`, 1000 samples) nothing changed measurably. The joint probability given the
  minimal structure stays below 1e-3 for 9 faults.
- **Order:** a PCT-like model (flows run in contiguous bursts in a random priority order, with 0-3 change points)
  scores *worse* than independent uniform positions on every fault. The needed orders interleave finely: late
  parts and late replies land between specific rounds of other flows. So naive PCT is ruled out.

**FaultBench previews** (directed, 2 trials x 120s, `@tuned,@unseen`, narrow options; compare
`bench/sched-pr-faults`: `TUNED` 4/14 configs, mean P@120s 0.26):
- stances 0.7, selectors 0.25, start roles 0.6 (`bench/sched-sel-faults`): **3/16, 0.16: no gain**.
  instability 1/2 to 0/2; discard-preaccept-deps MTTD 27s to 130s. **Not adopted**; the genes stay available.
- late replies 0.3, local timeouts 0.3 (`bench/sched-lr-faults`): **6/16, 0.29**; **5/16 genuine**, as the
  `privileged-multi-key` detection below was an oracle false positive (see "Oracle fix and attribution").
  - `privileged-commit-fail-stable` 2/2, MTTD 3.4s (the schedule director never reached it before);
  - ~~`privileged-multi-key` 1/2, 113s~~: **a `ChosenValues` false positive** (the fault was not even
    activated), since fixed; see "Oracle fix and attribution" below. `control` passed on the genome only because
    its protocol configuration draws different electorates;
  - the other four as before; `UNSEEN` 0/6.

  **Adopted** as the schedule director's defaults (`-schedule-late-replies 0.3 -schedule-local-timeouts 0.3`). The
  controls were clean (`bench/sched-lr-accept`: all seven controls incl. the epoch ones, both modes, 2 x 120s,
  `-liveness-detects true`: no detections, no inconclusive runs, 3.68M runs). New Fingerprint baselines:
  - `schedule combined 744133796dfce187 actions b5181e5cbd7b602b`;
  - `Scenario` `combined a7ecb7514305b2aa actions e9c1c3cca92dc06e`. Only its `known` corpus changed: the two
    reproducers above are now in `KnownDetections`.
  (Both superseded by the oracle fix below.)

  `KnownDetectionsTest`, `DirectedHarnessTest` and `DirectedBurnTest` pass.

**Lessons.**
- The bench measures how likely the generator is to reproduce *`Scenario`'s* paths. It was right that selectors
  would not show at 120s, and it can't see new paths. Use it to rank vocabulary and
  distributions; FaultBench decides adoption.
- Vocabulary gaps (local timeouts, late replies) paid immediately. Re-weighting choices the generator could
  already make (selectors, roles) did not.

**Implications (to discuss):**
1. The extracted minimal schedules are a fast *workbench for generator distributions* (~2 minutes for all 15). A
   proposed change to how an aspect is drawn can be scored by its relaxation's detection fraction, before any
   FaultBench run. The caveat is over-fitting to `TUNED`: only aspects that are generic qualify, and the outcome
   is still judged on FaultBench including `UNSEEN`.
2. Close the vocabulary gaps generically:
   - reply parts at their own positions;
   - a recovery-start selector (relative roles: own coordinator, another's coordinator, a replica that saw the
     transaction or not);
   - the local-timeout fate.
3. Recipients: relational selectors relative to the *configuration's* roles (vote-injected replicas, electors, the
   other transaction's coordinator and recipients), to be evaluated on the workbench (principle 6 now has its
   measurement).
4. Order: no independent draw of ~20 positions will hit a specific set of tens of pairwise constraints. Either
   orders concentrated by structure (e.g. PCT-like: a few flows advance in priority order with d change points) or
   search that composes (stage 4: keyed mutations of positions, rewarded by intermediate features). Both can be
   scored on the workbench first (relaxation P(order) under each).

### Oracle fix and attribution (after stage 2)

**The `privileged-multi-key` detection was a `ChosenValues` false positive** (analysis by a subagent:
`bench/pmk-analysis.md`; minimal schedule `bench/pmk-minimal.schedule`).
- The transaction was not privileged: its coordinator does not replicate the second shard, so the fault was never
  activated.
- `ChosenValues.shards` took the route of the *first* replica found with one, which was a partial route covering
  only one shard. In that shard the votes formed a fast quorum. In the other, the fast path was impossible: an
  elector had promised the recovery ballot before the original PreAccept reached it. So the invalidation was correct.
- `control` passed on the genome only because its protocol configuration (fast paths) changes the electorates drawn.
  So "control passes" is not valid attribution for configurations whose protocol differs from `safe()`.
- The analysis also confirms the earlier belief: this fault does harm only through a per-store split at the
  privileged coordinator (intra-node interleaving). Note that `ChosenValues`' privileged rules (any store
  promised; a fast vote on every store) are per node, so they would hide such a split; `ReplicaAgreement` or the
  verifier would have to detect it.

**Fixes** (test code only):
- `ChosenValues.shards` uses the transaction's full route as its coordinator sent it (`ProtocolModel.TxnState.route`,
  from PreAccept or BeginRecovery), or else the union of every replica's route.
- Two imprecisions found on the way, both of which could only *hide* detections:
  - a non-privileged coordinator's own fast vote was never counted (its local state is plain `PreAccepted`, which
    `LocalVote` treated as "no vote"). It now counts, unless it had promised a recovery ballot;
  - an invalidation (NotAccept) is proposed for a single key, so it is chosen by a quorum of that key's shard. It
    was checked against every shard of the transaction (`PhaseState.scope` now records the NotAccept's scope), and
    the recoverer's own vote was not counted on stores not owning the key.
- **Automatic attribution** (`FaultBench.unattributed`): every FaultBench detection is re-run with the same protocol
  configuration but no faults, and the activations of its faults in the detecting run are counted. A detection that
  also fails without its faults, or that activated none, keeps its outcome, but its summary is prefixed
  `[unattributed: ...]`, FaultBench logs a warning, and `ParallelBench -summarise` lists it. `KnownDetections` runs
  each entry without its faults too, and `KnownDetectionsTest` requires `passed`. Every entry is attributable.
- `KnownDetections` keeps the old genome as an entry expected to *pass*, as a regression check for the oracle.
- New control `privileged-multi-key-fixed` (`@control`, `-keys 2`): the only control with privileged fast paths on
  multi key transactions. 1 trial x 90s per mode with the schedule director: clean, with no inconclusive runs.

**Behaviour.** All `KnownDetections` still detect as recorded. No Fingerprint run changed its actions or outcome;
only guided features changed (in ~590 lines: `fast-chosen` now counts the coordinator's own vote), and the feature-
guided `graph:instability` corpus explored differently (all pass). New baselines:
- `Scenario` `combined 7af779d94e28a463 actions d3870691f6412be5`;
- schedule `combined 80e5be4fb192b9fb actions b160a54b7c3a4137`.

**Unrewarded features** (`FaultBench -unrewarded token,...|@unseen-sites`, also via ParallelBench). Checkpoint 15
placed branch events at the `UNSEEN` faults' sites (`REACCEPT_LATER_EXECUTE_AT`, `RECOVER_REPLY_WAIT_UNSTABLE_DEP`,
`RECOVER_AWAIT_REPLY_{WITNESSED,UNSTABLE_DEP,REJECT}`, `RECOVER_RELIES_ON_COORD_VOTE`; `FeatureCounts.UNSEEN_SITES`).
Guided search is rewarded for reaching them, i.e. for reaching the held-out faults' preconditions using knowledge
of where those faults are. Unrewarded features are still counted (coverage reports are unchanged), but neither make
a run novel nor make a corpus entry rare. That applies to any base or temporal feature naming one of the tokens, and
to its conjunctions. Off by default (Fingerprint identical). Guided results on `UNSEEN` should be reported with
`-unrewarded @unseen-sites`, or both ways to measure the leak.

### Stage 4 (in progress): guided search over schedules

**Built** (commits `8a222162`, `aadb05e7`):
- **Operator library** (`schedule.Mutations`). Each operator redraws one aspect of a schedule at one scope, as
  `Schedule.random` draws it, so mutated schedules stay in the generator's vocabulary and options:
  - order: `MOVE` an event (near a neighbour in the schedule's order, or uniformly within its window), `SWAP` an
    event with the next event of another flow, `REVERSE` a few consecutive events, `ORDER_FLOW`, `ORDER_ALL`;
  - per slot: `RECIPIENTS`, `CUT`, `FATE`, `LATE_REPLY`, `PROBE`;
  - per flow: `CRASH`, `LOCAL_TIMEOUT`, `REDRAW_FLOW`; per transaction: `RECOVERY` (add or remove its last),
    `WAITING`; node faults: `FAULT`.
  Order operators are followed by `Mutations.repair`, which restores the generator's causality (each flow's chain
  in order; a recovery after its coordinator's first round; late parts, late replies and probes after what they
  follow; a crash between its chain neighbours; heals after faults). Slots with explicit waves (extracted
  schedules) are moved by the order operators only. Drawing a whole schedule afresh is the coarsest operator:
  directed search is guided search using only it.
- **Crossover** (`Mutations.crossover`): each transaction's flows from either parent; or each transaction's
  coordinator, recoveries and Waiting fetches (as groups) from either; or an order splice (the first parent's
  positions before a random point, the second's after it, for the same events). Faults and blending from either.
- **Genomes** carry an explicit schedule once mutated (until then drawn from `directorSeed`, so existing lineages
  are unchanged), with lineage parts `s<seed>` (schedule mutations), `c<seed>` (mutations of the configuration the
  schedule director uses: topology, each transaction's keys, kind, coordinator, votes, TxnId order; adding or
  removing the last transaction resizes the schedule), `x<seed>(<lineage>)` (crossover, nesting the other parent's
  lineage) and `S{<path>}` (a schedule from a file, to seed a search). `DirectedBurnTest.testScheduleMutationsReproducible`
  checks that an explicit but unmodified schedule runs as drawn, and that mutated and crossed lineages reproduce.
- **`GuidedSearch`** for the schedule director: fresh genomes 20%; of mutations, crossover with another entry 15%,
  configuration 10%, schedule 75%; no flips. A crossover is skipped if the parents' lineages total 4000 characters.
  `Scenario`'s guided search is unchanged.
- **Arrival features** (`ArrivalFeatures`, `-arrival-features true`, default off): for protocol rounds (those with
  a phase), named `T<op>.<flow>:<PHASE>` with flows `c` (coordinator), `r<k>` (k-th recovery or invalidation
  ballot), `x` (another node at ballot zero):
  - arrival orders: for two rounds of different flows reaching the same replica, which came first, as the number
    of replicas (1, 2, 3+), and at each replica that coordinates a transaction;
  - state at receipt: each transaction's status at the replica when a round reached it, and whether the replica had
    promised a ballot.
  Both are temporal features (not conjoined). ~50-100 per two-transaction run.
- `SearchWorkbench`: on the minimal schedules (`ScheduleExtract -minimise true -out <dir>`), compares guided search
  seeded with an order-relaxed minimal schedule against independent order redraws (`Relaxation.order`).
- Fingerprint: schedule corpora `schedule-guided` and `schedule-guided-arrivals` (guided searches of 150 runs);
  schedule baseline `combined 7ae49aa2482c3d82 actions 1b8a172bd962cd14`; `Scenario`'s unchanged
  (`7af779d94e28a463`).

**Workbench** (`bench/workbench-{plain,arrival}.out`; 3 trials x 2000 runs per fault): **negative.** From a single
order-relaxed start, guided search does worse than independent order redraws: the redraws detect 10 of 15 faults
(e.g. `committed-no-wait` 2/3, `privileged-skip-earlier-wait` 2/3), guided 9, with fewer trials each. Neither
finds `not-accept-precommitted`, `propose-no-mark-unstable` or `recover-await-committed`; only guided finds
`recover-coord-vote-wait-rf` (1/3). Arrival features are within noise (better for `instability` and
`medium-path-quorum`, worse for `privileged-commit-fail-stable` and `recover-accept-skip-wait`). So the features
do not reward partial progress towards these orders well enough for local search to beat global sampling where
the order's probability is ~1e-3; and guided runs cost ~1.6x as much CPU.

**FaultBench preview** (`bench/sched-guided1`; directed and guided, 2 trials x 120s, `@tuned,@unseen` without
`replica-execution`, guided with `-unrewarded @unseen-sites`, no arrival features): **positive.**
- `TUNED`: directed 5/15 configs, mean P@120s 0.28; **guided 7/15, 0.36**. Guided detects `privileged-coord-wp`
  (1/2, 25s) and `privileged-skip-earlier-wait` (1/2, 92s), never detected by the schedule director before;
  `instability` 2/2 (directed 1/2); slower on the quickly found faults (~1.6x CPU per run: ~740 runs/s vs ~1200).
- `UNSEEN`: 0/6 in both modes. But guided raises several faults' activation rates 2-35x, including
  `recover-coord-vote-wait-rf` 0.2 -> 7.3/s and `recover-skips-unstable-dep` 48 -> 101/s with their sites unrewarded.
- Every detection was attributable; no inconclusive runs. Controls `control` and `medium-path-quorum-fixed` (1 x
  60s per mode): clean, no inconclusive runs.
- Corpora admit ~2% of runs. Lineages grow long through nested crossovers (the `privileged-skip-earlier-wait`
  reproducer is ~4.5KB).

**Ordering depth** (subagent; `bench/depth-analysis.md`, tool `schedule.OrderDepth` on branch `directed-depth`):
for each minimal schedule, the smallest set C of pairwise orders that, with the rest of the order drawn as the
generator draws it, keeps detection at half the baseline (ddmin over all candidate pairs, 8 restarts, Gibbs-sampled
conditioned orders).
- **d is small but routes are many**: smallest d = 1-8, median 3; restarts find different 1-minimal sets (d varying
  2-3x), so detection is a disjunction of routes, each a conjunction of a few orders.
- **Each order is only moderately unlikely** (P(generator satisfies it) ~0.05-0.3); the 8 hard faults need 3-8 of
  them together, P(gen satisfies C) 1.5e-3 to 1.4e-7.
- **`recover-coord-vote-wait-rf` is unreachable by the generator**: its recovery (begun by T0's coordinator) must
  start before T1's own PreAccept round, which the chain rule forbids (0/20000 strict, 240/20000 relaxed).
- **Recurring motifs** (each P(gen) ~0.1-0.3): the second transaction starts only after the first's PreAccept; a
  recovery starts only after its coordinator's Accept, Commit or crash.
- **A generator sampling d random constraints is not viable** (gains 1-5x): a specific pair is picked less often
  than the plain generator already satisfies it, and 39% of C's pairs share no node.
- **Features**: conditioning only on the per-node consequences of C keeps detection for 3/15 faults with replica
  request arrivals only, 6/15 adding the coordinator's replies and failure notices, 11/15 adding local events (a
  recovery's start, a submission, a crash, an isolation) relative to what the node had received. Not seen by any
  per-node feature: the timing of dropped parts, positions of rounds never sent (director mechanics), orders between
  events at disjoint nodes (acting through a third event), and Waiting fetches' auxiliary timing.

**Built after the depth results** (commit `357c69b1`):
- `ArrivalFeatures` extended to the coordinator's view (every reply and failure notice of its own rounds:
  `T0.c:PRE_ACCEPT/rep`, `/fail`) and local events (a flow beginning at its first protocol round, `T0.r1:start`; and as
  `ScheduleDirector.localEvents` reports them, a flow crashing, `T0.c:CRASH`, and a node isolated or healed), each
  ordered against the node's other observations, with nodes' roles including where a recovery began; state features
  also at local events (`T0.r1:start at T1=Accepted`). ~90-560 features per two-transaction run.
- Early recoveries (`-schedule-early-recoveries P`, default 0; `FlowGenes.early`, text `early`, operator
  `EARLY_RECOVERY`, which weighs nothing while the option is off): a transaction's first recovery bounded only by its
  coordinator's start. Schedules and mutations are unchanged without it.
- Fingerprint: `Scenario` unchanged; schedule `combined 39168ac348b5ccdd actions b4b0903f6687b30a` (only the arrival
  features corpus changed).

**Results since:**
- Guided, 4 trials (`bench/sched-guided2`, at `6c9a0242`, no arrival features): `TUNED` **7/15, mean P@120s 0.31**
  (instability, stable-fast-ignore-promised, privileged-commit-fail-stable, rejected-no-medium-path 4/4;
  discard-preaccept-deps, privileged-coord-wp, **recover-accept-skip-wait** (new for the schedule director) 1/4;
  privileged-skip-earlier-wait 0/4, after 1/2 in the preview). `UNSEEN` 0/6. Directed has 2 trials (5/15, 0.28) until
  `bench/sched-guided1` has 4.
- Workbench with the extended arrival features (`bench/workbench-arrival2.out`): guided finds 9 faults, random
  order redraws 10; slightly better than the first features (privileged-skip-earlier-wait 1/3, medium-path-quorum
  2/3), still not better than random. Neither finds not-accept-precommitted, propose-no-mark-unstable,
  recover-await-committed or recover-coord-vote-wait-rf.
- Early recoveries: `control` clean (1 x 90s directed). `recover-coord-vote-wait-rf` with `-schedule-early-recoveries
  0.3 -schedule-start-roles 0.6` (2 x 120s per mode): not detected; activations directed 31, guided 2545 (~10/s, vs 7/s
  guided without them).

**Comparison at 4 trials x 120s** (`bench/sched-guided1` directed, `bench/sched-guided2` guided at `6c9a0242`,
`bench/sched-guided2-arrival` guided with the extended arrival features at `357c69b1`; `@tuned,@unseen` without
`replica-execution`, `-unrewarded @unseen-sites`):

| arm | `TUNED` | mean P@120s | `UNSEEN` | runs/s | corpus |
|---|---|---|---|---|---|
| directed | 5/15 | 0.28 | 0/6 | ~1200 | - |
| guided | 7/15 | 0.31 | 0/6 | ~750 | ~1.6k |
| guided + arrival features | 5/15 | 0.23 | 0/6 | ~470 | ~10k |

- Guided finds rare faults directed does not (privileged-coord-wp, recover-accept-skip-wait 1/4 each; instability
  4/4 vs 2/4), but is weaker on discard-preaccept-deps (1/4 vs 3/4) and ~1.6x the CPU per run. Within noise per fault.
- **Arrival features dilute**: ~17% of runs are admitted (vs ~2%), so novelty is spread over many meaningless new
  pairs, and runs cost 37% more; instability and discard-preaccept-deps 0/4. Not adopted in this form.

**Cost of guided runs** (async-profiler, `-agentpath:.../libasyncProfiler.so=start,event=cpu,collapsed,file=...`; attach
fails as `pgrep` matches the launching shell): search overhead is small (schedule copies ~3%, mutations 0.5%,
feature counting 1%, corpus selection 0.2%). Guided runs are slower because the corpus favours costlier runs: 153
decisions and 4.3 flows per run vs 100 and 3.2 directed (`-cost-aware true`: 142 decisions, ~9% more runs/s). No
optimisation pursued.

**Arrival features redesigned as state only** (commit `0692d07b`): the pairwise orders produced ~89k distinct
features over 5000 directed runs (64k of them pairs with replies), unsaturated, against ~6.8k for everything else.
The state at each observation encodes most of what the pairs did (e.g. `T1.c:PRE_ACCEPT at T0=PreAccepted` is "T0's
PreAccept reached this replica before T1's"), so the features are now, for each observation (a request, a reply or
failure of the node's own round, a local event), each transaction's status at the node and whether it had promised
a ballot, counted over nodes (1, 2, 3+). ~6.8k distinct per 5000 runs, ~44 per run, ~7% cost.

**Results at 4 trials x 120s** (all with `-unrewarded @unseen-sites`):

| arm | `TUNED` | mean P@120s | `UNSEEN` | runs/s | corpus |
|---|---|---|---|---|---|
| directed (`sched-guided1`) | 5/15 | 0.28 | 0/6 | ~1200 | - |
| guided (`sched-guided2`) | 7/15 | 0.31 | 0/6 | ~750 | ~1.6k |
| guided + pairwise arrival features (`sched-guided2-arrival`) | 5/15 | 0.23 | 0/6 | ~470 | ~10k |
| guided + state features (`sched-guided3-state`) | 6/15 | 0.29 | 0/6 | ~640 | ~3.8k |

State features help discard-preaccept-deps (2/4 vs 1/4) and instability (3/4) but miss guided's single-trial
detections of privileged-coord-wp and recover-accept-skip-wait: neutral within noise; kept opt-in. Workbench with
them (`bench/workbench-state.out`): guided 6/15 vs random redraws 10/15. The workbench (local search from one
scrambled start) has consistently favoured global redraws whatever the features; it measures hill climbing, which
is not how guided search gains in FaultBench (corpus diversity and crossover), so it is not used further.

**Seeded corpora** (commit `e0dd3992`; `-seed-corpus <dir>` for FaultBench and ParallelBench): a guided trial is
seeded with the minimal schedules extracted from the known reproducers (`ScheduleExtract -minimise true -out
<dir>`), leaving out the target configuration's own and any extracted from the same genome (e.g.
committed-no-wait and recover-await-committed share one), and those with another number of keys. Its first run on
`control` found a harness bug: a node fault by an id that the topology lacks (an extracted gene carried into another
genome by a crossover) threw `No node 7`; now it stays unresolved (counted). Attribution flagged the same failure as
unattributed in `committed-no-wait`. Controls (`control`, `medium-path-quorum-fixed`, 1 x 120s guided seeded) clean.

**Seeded comparison** (`bench/sched-guided4-seeded`, guided, 4 trials x 120s, leave-one-out seeds): `TUNED` 11/15,
mean P@120s 0.56; `UNSEEN` **0/6**. The `TUNED` figure is mostly direct transfer between related faults: another
fault's extracted schedule detects the target at the seed run itself (instability by committed-no-wait's schedule
after 1 run; privileged-coord-wp by recover-coord-vote-wait-rf's after 11; privileged-skip-earlier-wait by
recover-accept-skip-wait's after 9; stable-fast-ignore-promised by privileged-commit-fail-stable's after 6). So the
`TUNED` faults share preconditions, and leave-one-out on them overstates generalisation; on `UNSEEN`, seeding does
not transfer. Beyond the seeds, guided search from them also found medium-path-quorum, fast-quorum-medium-path and
committed-no-wait (1/4 each) and recover-accept-skip-wait (2/4).
- **Uncounted fault effect found by attribution**: all four discard-preaccept-deps detections came from
  propose-no-mark-unstable's schedule and were flagged unattributed ("not activated, but passes without"). Decision
  dumps under `discard-preaccept-deps` and `control` diverged at a recovery's Commit whose dependency lacked the
  UNSTABLE flag: with `TXN_DISCARD_PREACCEPT_DEPS`, `Propose.mergeNewDeps` returns before TrackStable's treatment of
  the new deps, i.e. it also does what `PROPOSE_NO_MARK_UNSTABLE` does, without counting. Now counted (main code,
  instrumentation only; `Deps.equals` ignores flags, so the count uses `PROPOSE_NO_MARK_UNSTABLE`'s condition). The
  two faults overlap by definition; their detections may transfer for that reason.
- Fingerprint baselines (activation counts only): `Scenario` `0eb4d766afcbc06c` / `6744641f57e447ee`, schedule
  `7ae7b9126dd468ce` / `e6f8ced4edf31502`.

### Handover (end of the stage 4 session)

**Experiment still running** (started 2026-11-17 ~10:15 UTC; ~3.3h for 60 trials, so expected to end ~13:30 UTC):
`bench/sched-long1`, directed vs guided (no arrival features, no seeds), **2 trials x 600s** each, on the `TUNED`
configs rarely detected within 120s (discard-preaccept-deps, medium-path-quorum, fast-quorum-medium-path,
privileged-coord-wp, recover-await-committed, committed-no-wait, propose-no-mark-unstable,
privileged-skip-earlier-wait, recover-accept-skip-wait) and `@unseen`; narrow options, `-director schedule
-unrewarded @unseen-sites`, `-loop-seed 51`, 3 workers. Launched by `bench/run-long.sh` from the worktree
`/home/agent/projects/wt-guided` (detached at `e0dd3992`): do not rebuild that worktree until it finishes
(`pgrep -fa '[P]arallelBench -out'`). Progress and the final summary are in `bench/sched-long1.out`; trials in
`bench/sched-long1/trials.tsv` (re-summarise with `ParallelBench -summarise bench/sched-long1`).
- Caveat: `e0dd3992` predates the counting of `TXN_DISCARD_PREACCEPT_DEPS`'s TrackStable effect (`345a1cb1`), so
  discard-preaccept-deps detections through that effect are reported as unattributed ("not activated"); the first
  trial's (directed, invariant, 172s) should be checked for this. Any other unattributed detection is a finding.
- Question it answers: does guided search's advantage on rare `TUNED` faults hold with budgets where they are
  findable (MTTD ~400s at 120s budgets), and does any `UNSEEN` fault appear with 5x the budget?

**Other state.**
- Worktrees: `../cage-accord-pmk` (the privileged-multi-key analysis's temporary diagnostics; may be deleted),
  `../cage-accord-depth` (branch `directed-depth`: `schedule.OrderDepth` and `ScheduleExtract -depth`, commits
  `34bb6651`, `245a10b0`; not merged into `directed-burntest`, as it also touches `ScheduleExtract` and
  `ScheduleDirector.recordArrivals`), `../wt-guided` (benchmarks), `../wt-sel` (older).
- Minimal schedules of the known reproducers: `bench/minimal/*.minimal.schedule` (used by `-seed-corpus` and
  `SearchWorkbench`; seeded lineages reference them by absolute path).
- Analyses: `bench/pmk-analysis.md` (privileged-multi-key false positive), `bench/depth-analysis.md` (ordering depth).
- Pitfall: a wait loop on `pgrep -f '<script>.sh'` can match a finished script's zombie (`[run-seeded.sh] <defunct>`)
  and wait forever; wait on the ParallelBench process instead.

**Assessment.** Guided search over schedules helps modestly (`TUNED` 7/15 vs 5/15 directed at 4 x 120s, with rare
faults directed misses), but no variant moves `UNSEEN` (0/6 everywhere): neither per-node features (pairwise or
state) nor seeding. The depth analysis puts the gap at conjunctions of 3-8 moderately unlikely orders, ~40% of
which no single node observes.

**Next (proposed):**
1. ~~Read `bench/sched-long1` (above) and record it here.~~ Done:

   **Long trials** (`bench/sched-long1`, at `e0dd3992`; 2 x 600s per mode; the `TUNED` configs rarely detected in
   120s, and `@unseen`; all 14 detections attributed):
   - directed **4/9** (discard-preaccept-deps, privileged-coord-wp, privileged-skip-earlier-wait,
     recover-accept-skip-wait, each 2/2; MTTD 98-358s), mean P@600s 0.41; guided **5/9** (adds medium-path-quorum 1/2,
     at 399s; privileged-skip-earlier-wait 2/2, the others 1/2), 0.34. So with 5x the budget the schedule director
     detects 9 of the 15 `TUNED` configs in one mode or the other; never: fast-quorum-medium-path, recover-await-committed,
     committed-no-wait, propose-no-mark-unstable, not-accept-precommitted (and privileged-multi-key, intra-node).
   - Guided's advantage at 120s does not hold at 600s (directed is faster on four of the five both detect; guided ~640
     vs ~1,100 runs/s). Guided raises the activation rates of recovery faults 2-40x (recover-coord-vote-wait-rf 8.2/s
     vs 0.2/s, recover-skips-unstable-dep 117 vs 46/s), but not harm.
   - `UNSEEN` **0/6 in both modes** with 5x the budget.
2. Causal ("happened-before") features for orders between events at disjoint nodes (the ~40% per-node features
   cannot see: e.g. a fault isolating a node before a recovery that would have reached it; a dropped part before
   another transaction's round), judged by admission rate and FaultBench.
3. A larger held-out set (PLAN.md's proposal: mutants at uninstrumented sites, or more git-history faults), so that
   strategies are not judged on ~4 live `UNSEEN` faults.
4. Smaller: generator options for the two recurring motifs of the depth analysis (the second transaction after the
   first's PreAccept; a recovery after its coordinator's Accept, Commit or crash), judged on the whole group; cap
   lineage growth from nested crossovers; decide whether to merge `directed-depth`.

### Meta-randomisation (agreed after the stage 4 handover)

**Direction.** Agreed order of work, as the schedule director still misses half of `TUNED` (5-7/15 at 4 x 120s;
11/15 even when seeded with the other faults' minimal schedules; `Scenario` with its fault-specific steering 13/14):
1. meta-randomisation of the generator (swarm testing, Groce et al., ISSTA 2012): each run draws the parameters it
   draws its schedule with, both *which features it uses* (a selection model) and *how it orders* (an order model);
2. gaps in what the generator can draw at all (early recoveries, aux and reply positions), as parameters within it;
3. later, archetypes (parameters fitted to known faults' minimal schedules, mixed or perturbed, leave-one-out) as one
   more model in each family, measured separately so that the effect of knowing `TUNED` is separable.
Causal features (next step 2 of the handover) wait until most of `TUNED` is found; a larger held-out set (3) later.

Why: the depth analysis puts the hard faults at conjunctions of 3-7 orders, each of probability 0.05-0.3, with many
alternative routes. Uniform draws multiply small factors; local search has no gradient. Correlated sampling (a run
whose parameters favour several aspects at once) fits that shape. And most fixed parameters are *densities* drawn
per slot (~8-24 per run), so they are effectively always on: at 0.3 per slot, P(no probe in a run) = 0.7^16 ~ 0.003,
so nearly every run has several probes and several late replies. Where a fault needs one specific instance and
others suppress it, the best density is ~1/n (P(the right one alone) ~0.024 at 1/16 vs ~0.001 at 0.3); where others
are harmless, density 1 is best. We do not know which, so the density is drawn too.

**Built** (`schedule.Meta`; `-schedule-meta P`, default 0: drawn first, only if positive, so that without it
schedules are unchanged: both Fingerprints identical).
- **Selection models** (`-schedule-meta-models`, default all, picked uniformly per run):
  - `DEFAULTS`: the base options (today's generator is one setting of the family);
  - `COINS`: each feature on with chance p, p uniform in [0.2, 0.8] per run (classic swarm);
  - `SUBSET`: a random subset of k features, k uniform in [0, n];
  - `GROUPS`: each group on or off as a whole (failures: crashes, recovery crashes, node faults, heals, DROP and FAIL
    fates; late events: probes, late replies, local timeouts, blending; recoveries: competing and second recoveries,
    Waiting fetches, early recoveries, start roles; selection: stances, selectors; cuts: shape mix, fast quorums).
- **Features** and what "on" means by scope: per run (node faults, blending) present; a few per run (crashes,
  recoveries, Waiting fetches, early recoveries, start roles, local timeouts, stances, heals) a chance uniform in
  [0.25, 1]; per slot (probes, late replies, selectors) a density log-uniform in [1/16, 1]; fate categories (DROP,
  FAIL) a weight of the default times 2^U[-2,2], off 0 (DELIVER is always possible); distributions (cut shapes: each
  shape used or not, at least one, perturbed weights; the chance a PreAccept's early part is a fast quorum, uniform)
  redrawn when on, the default when off. `-schedule-meta-exclude f,...` leaves features as the base options have them.
- **Order models** (`-schedule-order-models`, default both): `UNIFORM` (as before), or `WINDOWS`: each flow's chain
  within a window of the interval after its bound, of width log-uniform in [0.03, 1] at a uniform place, so that
  flows are clustered or spread, early or late, relative to each other (uniform is the width-1 limit; the PCT-like
  bursts, which scored worse than uniform, are an extreme of it). A flow's window is a gene of its own
  (`FlowGenes.windowAt/windowWidth`, text `window=<at>:<width>`), used when its positions are redrawn; mutation
  operator `WINDOW` (weight 0 unless the run draws windows).
- The parameters a run drew are kept with its schedule (`Schedule.meta`, text line `meta ...`), so mutations and
  crossovers of an explicit schedule use them (`Schedule.options(base)`), and run reports show them. Guided search
  does not yet mutate them.
- Workbench: relaxations `order-windows` and `order-meta` (a coin between the two); `ScheduleExtract
  -Daccord.directed.relaxBrief=true` runs only the relaxations (the baseline over at most 400 seeds), for large
  sample counts. `DirectedBurnTest.testScheduleMutationsReproducible` also checks meta-randomised genomes (text round
  trip, explicit vs drawn, mutated lineages).
- Smoke: `control` with `-schedule-meta 1`, directed, 60s: clean, no inconclusive runs, ~1,320 runs/s (as without).
- **Auxiliary positions** (commit `6ac6ce64`; `-schedule-aux-positions P`, default 0, drawn last; meta feature
  `AUX_POSITIONS`): with chance `Schedule.auxDraw` (uniform per run), an auxiliary round proceeds at a position
  uniform between the schedule's frontier (the earliest pending part) and its flow's next part (or the end, if it has
  none), instead of just before its flow's next part (or at once, for flows with no next part, e.g. Waiting fetches).
  Capped at the flow's next part, as the round may be its prerequisite; work-conserving, as an enabled part always
  proceeds once it is the head.

**Workbench** (`bench/meta-workbench/{a,b,c,d}.out`; order relaxations of the 15 minimal schedules, i.e. P(detect)
with S's order redrawn, given the rest of S; 20,000 samples for uniform and windows, 10,000 for the variants):

| fault | uniform | windows | ratio |
|---|---|---|---|
| discard-preaccept-deps | 0.00065 | 0.0131 | **20x** |
| privileged-skip-earlier-wait | 0.0002 | 0.0077 | **38x** |
| propose-no-mark-unstable | 0 | 0.00145 | **>= 29x** |
| instability | 0.058 | 0.124 | 2.1x |
| committed-no-wait | 0.00045 | 0.0009 | 2x |
| fast-quorum-medium-path | 0.00015 | 0.0003 | 2x (3 vs 6 hits) |
| medium-path-quorum | 0.088 | 0.108 | 1.2x |
| rejected-no-medium-path | 0.45 | 0.48 | 1.1x |
| recover-accept-skip-wait | 0.028 | 0.027 | 1x |
| stable-fast-ignore-promised | 0.054 | 0.022 | 0.41x |
| privileged-commit-fail-stable | 0.017 | 0.0038 | 0.22x |
| privileged-coord-wp | 0.019 | 0.0028 | 0.15x |
| recover-await-committed, not-accept-precommitted, recover-coord-vote-wait-rf | 0 | 0 | |

- Windows gain 20-38x on three of the hard faults, and lose 2.5-7x on three faults whose needed orders are tight
  sandwiches within one transaction (a late reply or crash between two of its recovery's rounds). A 50/50 mixture
  (what `-schedule-meta 1` draws) keeps at least half of either, i.e. 10-19x on the winners and at most 2x lost.
- Variants, none better than the mixture: windows for each flow with chance 1/2 (between the two, as expected);
  minimum width 0.1 instead of 0.03 (as windows); late parts placed, with chance 1/2, within another flow's span
  ("attached"; with uniform or windowed chains: changes of at most ~1.6x either way, and no rescue of the losers, so
  their loss is not where late parts land). Not pursued further, to avoid tuning order models to `TUNED`.
- Auxiliary positions: neutral on every fault (e.g. `order-aux` vs `order`), and still 0/10,000 for the two faults
  that need aux timing (`recover-await-committed`, `not-accept-precommitted`; the depth analysis put their order-only
  rate at ~1.5e-4 even with aux unconstrained). Kept as an optional meta feature.
- `recover-coord-vote-wait-rf` stays 0 under every order model, as the relaxations keep the chain rule; early
  recoveries (a meta feature) are what can reach it.

**FaultBench, 4 x 120s directed** (`bench/meta-faults1`, at `ad16d3dd`: all selection models, both order models;
against `sched-guided1`'s directed arm; default configs, i.e. with the controls):
- `TUNED` **5/14, mean P@120s 0.31** (baseline 5/14, 0.30); `UNSEEN` 0/6. Faster on the faults both find
  (instability 4/4 vs 2/4, rate x3.0, p = 0.23; privileged-commit-fail-stable x3.8, p = 0.07; rejected-no-medium-path
  x2.4), discard-preaccept-deps 2/4 vs 3/4 (p = 0.66); the hard faults 0/4 in both.
- Controls (6 configs incl. the epoch and privileged multi-key ones, 24 trials): clean, no inconclusive runs.
  ~1,150-1,250 runs/s (contended machine). Guided with meta (`control`, `medium-path-quorum-fixed`, 60s): clean.
- **Activation rates explained the flat result**: discard-preaccept-deps 10x (134/s vs 14/s, as the workbench
  predicted), but most recovery faults ~halved (committed-no-wait 26 vs 49/s, privileged-coord-wp 5.7 vs 10.7,
  privileged-skip-earlier-wait 207 vs 357, recover-await-committed 6.5 vs 12.2, recover-skips-unstable-dep 29 vs 50,
  reaccept-keeps-max-conflicts 5.7 vs 10.1). Cause: omitting crashes and competing recoveries left 37-41% of
  two-transaction runs with no recovery at all under the non-default models (12.5% without meta), 1.25 recoveries per
  run vs 1.6. Swarm testing assumes features are optional; the recovery structure is the core of what the protocol's
  correctness arguments are about, so it is now never omitted (`Scope.CORE`: off keeps the base chance; commit
  `7a5f57e2`): ~8% of runs without recovery, 2.0 recoveries per run.
- Detections by model (reproduced at the arm's commit): selection DEFAULTS 5, COINS 5, SUBSET 6, GROUPS 4; order
  UNIFORM 16, WINDOWS 4 (the quickly found faults are those windows hurt). privileged-commit-fail-stable was also
  found by a GROUPS run with the failures group off (no coordinator crash; competing recoveries instead).

**FaultBench, 2 x 600s directed** (`bench/meta-long1`, at `7a5f57e2`, i.e. with the recovery structure core; the
configs of `sched-long1`, against its directed arm):
- `TUNED` **3/9, mean P@600s 0.20** (baseline 4/9, 0.41); `UNSEEN` 0/6. Every fault both detect has a lower rate:
  discard-preaccept-deps x0.33 (2/2 both), privileged-coord-wp x0.44 (1/2 vs 2/2), privileged-skip-earlier-wait
  x0.19 (1/2 vs 2/2), recover-accept-skip-wait 0/2 vs 2/2 (p = 0.08). None significant alone; all the same way.
- Activation rates are back to 0.8-1.2x the baseline's (the core fix worked), discard-preaccept-deps 11x. So meta
  reaches the faults' states as often, but composes harm less often. Likely: each optional feature a fault needs
  (node faults, late replies, probes) is present in about half the runs, so a fault needing k of them pays ~2^-k,
  more than the order gains return. Swarm testing pays where features suppress faults; the quickly found faults
  show some of that (detections with late events or failures omitted), the hard ones evidently less.
- **Ablations** (2 x 600s directed, against `sched-long1`; common random numbers, so some detections coincide with
  `meta-long1`'s, e.g. discard-preaccept-deps at run 465,320):
  - *selection only* (`bench/meta-long-select`, `-schedule-order-models uniform`): roughly neutral. discard x0.83,
    privileged-coord-wp x2.3 (2/2 both), privileged-skip-earlier-wait and recover-accept-skip-wait x0.35 (1/2 vs 2/2;
    one genome detected both). Pooled 6 detections vs 8.
  - *order models only* (`bench/meta-long-order`, `-schedule-meta-models defaults`, i.e. base selection, windows in
    half the runs): **this is what hurts**. privileged-skip-earlier-wait and recover-accept-skip-wait 0/2 vs 2/2
    (p ~0.075 each), discard x0.38, privileged-coord-wp x1.4; propose-no-mark-unstable, committed-no-wait,
    fast-quorum-medium-path 0/2 as the baseline.
- **The workbench mispredicted windows**: it gave privileged-skip-earlier-wait 38x and recover-accept-skip-wait 1x,
  but it scores only the route of `Scenario`'s reproducer (S's structure, recipients, start nodes), while the
  generator detects these faults by routes of its own, which windows evidently disrupt. The caveat recorded at stage
  2 ("it can't see new paths"), now with a case where it misleads: workbench gains are not evidence of FaultBench
  gains, only a cheap filter.
- **Power is the binding constraint.** In the baseline, privileged-skip-earlier-wait and recover-accept-skip-wait
  were detected by the same genomes in both trials, so "4 detections" are 2 independent events; distinguishing 2x
  needs ~10 detections per arm, i.e. ~0.5-1 CPU-hour per config per arm for these faults.
- **Verdict: not adopted.** `-schedule-meta` stays opt-in (default 0), as do auxiliary positions. Faster on the
  quickly found faults at 120s; no gain, possibly a loss (from windows), on the hard ones at 600s; `UNSEEN` 0/6.

### Relations between quorums (after the meta-randomisation results)

**Why.** Recipients were the near-zero factor for most never-found faults (stage 2 relaxations), and the schedule
director's quorums were independent seeded permutations per slot: overlap was accidental (two random 3-of-5
quorums meet in exactly one node 30% of the time, 4-of-7 11%, and the right node a quarter to a third of that).
`Scenario` shaped quorums deliberately (`QuorumOverlap`, `CoordinatorOverlap`, `RecoveryShape`, `OtherCoordinator`);
section 3.6 deferred these to selectors "if needed at all", which are off by default and only partition prefer/avoid.
Agreed: a relational mechanism, biased towards MINIMAL, rarely MAXIMAL, with DISJOINT (e.g. a failing coordination
touching no replica its recovery or the opposing transaction consults), deciding each quorum relative to several
other actions (its own recovery, the preceding or following transaction), and single specific nodes as steps.

**Built** (commit `8cf21897`; `-schedule-relations P`, default 0, drawn last: Fingerprints identical):
- `Schedule.RelationGenes` on a slot: partner flow (by label) and slot, `OverlapMode` (MINIMAL: as few common nodes
  as sizes allow but at least one, the pivot; DISJOINT: as few as possible, possibly none; RANDOM; MAXIMAL), and for
  MINIMAL a `PivotKind` (ANY, PARTNER_NODE, OTHER_COORDINATOR, VOTED, ELECTOR, NON_ELECTOR) and index.
- **Applied by whichever of the two rounds is cut second**, against the other's footprint (its early part, probe
  replica and own node, which processes its own request), so a relation with a later round needs no lookahead.
  Several relations: pivots first, then lexicographically per relation, then the seeded order. If the round's own
  node is already in the other footprint, MINIMAL adds no pivot (that node is the single common one).
- Generation: per slot with chance P, a relation to a flow of its own transaction and one to a flow of the
  preceding or following transaction (each 0.7, at least one); partner slot FIRST with chance 1/2, else uniform;
  mode weights (0.55, 0.2, 0.2, 0.05) scaled by 2^U[-1,1] per run; pivot weights (0.3, 0.25, 0.15, 0.15, 0.075,
  0.075). Mutation operator `RELATION`; meta feature `RELATIONS` (last in the enum, so earlier meta reproducers keep
  their draws). Probe kind `FIRST` (the order's first, i.e. a pivot: "only this node has it"), drawn only with
  relations enabled.
- **Mechanics validated** (3,000 `control` runs, `-schedule-relations 0.7`, all pass; overlap stats in the run
  report): with one relation applied, MINIMAL achieves the least overlap the sizes allow 97% of the time, DISJOINT 96%;
  with several, ~88% (lexicographic). MINIMAL gives exactly one common node 51% of the time vs 28% for RANDOM.
- **Workbench** (`bench/rel-workbench`, 4,000 samples; recipients redrawn as the generator draws them, without and
  with relations): small effect. committed-no-wait 0.0005 -> 0.0015, recover-await-committed 0.0005 -> 0.00125
  (tiny counts), medium-path-quorum 0.108 -> 0.124, privileged-skip-earlier-wait 0.050 -> 0.060; the others flat
  (also jointly with order, start and fault nodes). As with selectors at stage 2: the right relation exists per
  critical slot, but random partner flow, partner slot, mode and pivot dilute it. Not yet measured on FaultBench.
- **Canonical graph** (commit `ffc3298e`; `Schedule.RelationGraph.CANONICAL`, now the default for relations; RANDOM
  as above): relations are drawn only between the pairs of slots the protocol's structure makes critical, each edge
  present with chance P, with random mode and pivot (`Schedule.canonicalEdges`):
  - within a transaction: the coordinator's PreAccept, Accept and Commit against its first recovery's BeginRecovery
    (DISJOINT: a failing coordination touching no replica its recovery consults); a second recovery's BeginRecovery
    against the first's BeginRecovery and Accept, and against the coordinator's PreAccept;
  - between adjacent transactions T, U: U's PreAccept against T's PreAccept and Accept; each one's first recovery's
    BeginRecovery against the other's PreAccept and Accept.
  Own-recovery and other-transaction relations are separate genes, with their own modes and pivots, and where
  several constrain a round they apply in a random priority per relation, so that the two kinds of intersection vary
  independently. Mechanics: with one relation, MINIMAL at the least overlap 98%, DISJOINT 97% (3,000 control runs).
  Controls (`bench/rel-controls`: all 8, both modes, 1 x 120s, `-liveness-detects true`): clean, no inconclusive runs.
  Running: `bench/rel-long1` (4 x 600s directed, the 9 hard `TUNED` configs and `@unseen`) against `sched-long1`
  trials 0-1 plus `bench/sched-long1-ext` (trials 2-3, same code; behaviour without relations is unchanged).
- **FaultBench, 4 x 600s directed** (`bench/rel-long1`, `-schedule-relations 0.7`, canonical graph; baseline
  `bench/base-long4` = `sched-long1` directed trials 0-1 + `sched-long1-ext` trials 2-3): **neutral within noise**.
  `TUNED` 5/9 configs (baseline 4/9), mean P@600s 0.24 (0.30): discard-preaccept-deps 4/4 both (x1.2),
  medium-path-quorum 1/4 vs 0/4 (the schedule director's first directed detection of it), privileged-coord-wp 1/4 vs
  3/4, privileged-skip-earlier-wait 2/4 both, recover-accept-skip-wait 1/4 vs 2/4; none significant (p >= 0.33).
  `UNSEEN` 0/6. The baseline's own noise: privileged-skip-earlier-wait and recover-accept-skip-wait were 2/2 in
  trials 0-1 and 0/2 in trials 2-3.
- **Activation rates unchanged** (0.94-1.05x) except discard-preaccept-deps (1.9x). E.g. privileged-coord-wp
  needs T0's coordinator to be the single common node of T1's recovery quorum and T0's fast quorum: exactly the
  canonical edge T1.REC1 BeginRecovery vs T0 PreAccept, MINIMAL with pivot PARTNER_NODE (~10% of runs), yet 9.5/s vs
  9.7/s. So for these faults the generator's limiting factors are evidently elsewhere (privilege, TxnId order, vote
  state, timing), not the quorum intersections; the stage 2 relaxations' recipient factor measured `Scenario`'s
  route, which fixed those other factors. Relations stay opt-in (default 0) for now, as a general mechanism to keep
  iterating on (with the protocol-analysis work item below), rather than adopted on this evidence.
- Recoveries per transaction (unchanged): planned at most 2 (crashed coordinator: 1 at 70%, 2 at 30%, the first of
  two crashing at 75%; live coordinator: none at 70%, one competing at 30%); the progress log may still begin an
  unplanned one (delivered only when no scheduled part can proceed), and retries appear as further ballots.

### Work item: protocol analysis of interactions the vocabulary may miss

Recipients (relations) and orders are the key areas of randomisation and will need iterating. A systematic pass over
the protocol, to find interactions (orders between rounds, quorum intersections, fates, local events) that
Accord's correctness arguments depend on, and to check for each that it is (a) expressible in the vocabulary,
(b) drawn by the generator with reasonable probability (measured with `Timelines` pair statistics and the overlap
stats), and (c) visible (stats, features). Gaps become general vocabulary or distribution changes, judged on the whole
group (principle 1), never steering for one fault.
- Sources: the correctness arguments (fast path, medium path, recovery's inferences from votes and coordinator
  rejects, privileged coordinators, NotAccept / invalidation, stable/commit, TrackStable); the code paths
  (`CoordinateTransaction`, `Propose`, `BeginRecovery`/`Recover`, `RecoverAwait`, `Commit`/`Stable`, `Invalidate`,
  `CommandsForKey`, progress log); and bug history (the fixes of `local/fixes-121126` and upstream Accord: the
  `bug-archaeology` skill can mine interaction patterns from commits).
- Known example to start from: **Accept rounds delayed across recovery** (a coordinator's Accept reaching some
  replicas only after a recovery's BeginRecovery or Accept). Today a late Accept part lands uniformly after its early
  part, so whether it falls between a recovery's rounds is incidental; measure P(late Accept part after the
  recovery's BeginRecovery / Accept at a common replica), and consider late parts placed relative to another flow's
  rounds (the "attached" relaxation was a first, untargeted try).
  First measurement (`Timelines`, 20k control runs, schedule director defaults): T0's Accept and its first recovery's
  BeginRecovery both occur in 12.5% of runs; where they share >= 2 recipients, the Accept reaches all common replicas
  first in 60%, all after in 15%, mixed in 25%: so some replica receives the Accept after the BeginRecovery in ~5% of
  all runs. The bare interleaving is not rare; what to analyse is which of its variants the bugs needed (e.g. at a
  replica that had or had not promised, with the recovery having or not having seen the Accept elsewhere). A third,
  unplanned recovery (`REC3`) appears in ~1.3% of runs.
- Others to check: stale messages of crashed coordinators and recoverers at replicas that have since promised;
  competing recoveries interleaving at replicas; a coordinator's own vote and local state against recovery quorums;
  privileged coordinators' local commit; replies (votes) arriving after a recovery has decided; Waiting fetches
  racing recovery; second transactions' PreAccepts relative to the first's Accept/Commit at the same replicas.

### What the known faults need that the generator fails to compose (`Contrast`)

**Why.** Neither meta-randomisation nor relations moved the hard faults, and relations left activation rates
unchanged: so before tuning further distributions, measure per fault which of its conditions generated runs lack.

**Tool** (commits `a82f6b64`, `7ca45787`: `accord.test.impl.directed.Contrast`; diagnosis only, never steering):
- Positives: the fault's minimal schedule (`Scenario`'s route) over 400 director seeds (detecting ones), and the
  schedule director's own detections recorded in bench directories (its own routes), replayed.
- Generated runs: 50,000 fresh genomes per configuration (with its own options), split by whether the fault was
  activated (`Faults.onActivated`, a null-by-default test hook in main code, and `RunFeatures.activatedAt`, kept
  apart from the features: Fingerprints identical).
- A run's features: what it had (`ScheduleDirector.describe`: privilege, coordinators' membership, injected votes
  and where, flows crashed, slots begun/skipped, where recoveries began, the director's stats), and its outcome
  features split into `pre:` (observed up to the first activation: the state in which the faulty branch was reached)
  and `post:` (what followed); with arrival (state-at-observation) features, also at "one or more nodes"; and all
  of it relabelled by TxnId order (TE earlier, TL later), so routes with the roles exchanged compare alike.
- Report per configuration and positive set: features >= 80% of positives share, rarest among activated generated
  runs first, with their frequency among the minimal schedule's non-detecting seeds (route-incidental if as high);
  and greedy funnels. Results `bench/contrast/*.txt`, digest `bench/contrast-digest.py`.
- Caveats: `post:` features include the bug's own consequences (e.g. `result:null`); `Scenario`-route features are
  partly incidental to that one route; the funnel's greedy order is not causal. Read with care, per fault.

**Findings** (first pass, 10 hard configs):
1. **Pre-activation conditions are not the bottleneck for the faults the generator does detect** (discard,
   privileged-coord-wp, privileged-skip-earlier-wait, recover-accept-skip-wait, medium-path-quorum): of activated
   generated runs, hundreds have everything their own detections share before activation (what the run had, and the
   state when the branch is reached).
2. **The rarest link after activation is the same kind for all five: an order between one transaction's recovery
   deciding and a specific round of the other transaction's recovery or coordination.** privileged-coord-wp: TE's
   recovery proposes its TxnId after TL's fast vote (6% of activated runs); privileged-skip-earlier-wait: TL's
   recovery proposes its TxnId before TE's recovery Accept (1.8%); recover-accept-skip-wait: TL's recovery waits on
   the privileged coordinator before TE's recovery Accept (13%); medium-path-quorum: TE's recovery finds Accepted
   before TL's recovery Accept (1.4%); discard-preaccept-deps: TL's fast vote before TE's recovery Commit (18%). Then
   further links of 30-60% each. So: both transactions recovering, with their decisions interleaved in particular
   ways. The generator interleaves recovery chains uniformly, but both transactions recover in well under half the
   runs, and their recoveries' rounds are only one of many pairs.
3. **A vocabulary gap: slow replies.** All recover-await-committed positives use slow replies (`schedule slow`,
   `RecoverAwaitFanOut`'s SLOW); the generator never draws a SLOW fate (section 3.1 has it; only extracted schedules
   do). 0 of its 386 activated runs.
4. **States at arrival that compositions of leak, crash and recovery produce, almost never generated** (pre-activation,
   all `Scenario`-route positives, ~0-0.5% of activated runs): a recovery's BeginRecovery reaching replicas where the
   transaction is already Committed (committed-no-wait, 0.5%); a second recovery's BeginRecovery at a replica where
   it is Stable and promised (discard, 0.02%); an Apply reaching replicas with no record of the transaction
   (recover-accept-skip-wait, 0); a Commit reaching a replica that accepted on the medium path (propose-no-mark-unstable,
   0); a recovery's Accept reaching replicas where the transaction is Committed (recover-await-committed, 0).
5. **Configuration relations**: injected votes placed relative to the electorate and coordinators (a BUMP_FAR vote
   at a non-elector: fast-quorum-medium-path, 0.9% of activated runs; BUMP votes at the other coordinator and at
   non-electors: not-accept-precommitted, activated in only 2 of 50,000 runs). Vote placement is drawn by seed, not
   relative to roles.

**Next (proposed):** (a) SLOW fates (3); (b) make both transactions' recoveries, and their interleaving, a common
   structure (2), e.g. a structural option for both recovering, and recovery chains of different transactions drawn
   relative to each other; (c) vote placement relative to roles (5), as pivots are for quorums; (d) for (4), measure
   the generator's rates of leak-then-crash-then-recover compositions and whether the late parts' fates and positions
   make them reachable. Each judged on the whole group, with `Contrast` re-run to check the link it targets moved.

### Interleaved recoveries (step (b) above)

**Built** (commits `35d4cf8e`, `58730923`; `-schedule-cross-recoveries P`, default 0, drawn last; meta feature
`CROSS_RECOVERY`; `Schedule.interleaveRecoveries`): in a run with several transactions, with chance P, every
transaction recovers (if it has no recovery: after a coordinator crash at the usual chance, else competing with its
coordinator); and with `-schedule-cross-recovery-common Q` (default 0.5) of such runs, the first recoveries of all
transactions are drawn in a common interval, after the latest of the coordinators' first rounds (else each after its
own coordinator's). Fingerprints identical; reproducibility test covers it; `control` clean (5,000 runs).

**Contrast** (`bench/contrast-xrec{0,5,}` against `bench/contrast`; target = the rarest post-activation link of
each fault's own detections; activated generated runs with it, per 50,000 runs, with P = 1):

| fault | base | both recover only (Q=0) | mixture (Q=0.5) | always common (Q=1) |
|---|---|---|---|---|
| privileged-skip-earlier-wait | 112 | 199 | 192 | 224 |
| recover-accept-skip-wait | 47 | 83 | 92 | 113 |
| medium-path-quorum | 114 | 202 | 170 | 171 |
| privileged-coord-wp | 27 | 33 | 28 | 20 |
| discard-preaccept-deps | 991 | 960 | 996 | 1,100 |

Activation: recover-await-committed 386 -> 418 / 490 / 535, committed-no-wait 1,002 -> 983 / 1,097 / 1,226,
privileged-coord-wp 455 -> 628 / 468 / 318. So "both recover" gives most of the gain (~1.8x on three faults); the
common interval adds for some and costs others (privileged-coord-wp, medium-path-quorum), hence the mixture.
Running: `bench/xrec-long1` (4 x 600s directed, `-schedule-cross-recoveries 1`, the 9 hard configs and `@unseen`,
against `bench/base-long4`) and `bench/xrec-quick1` (4 x 120s: the quickly found faults and three controls).

**FaultBench:**
- Quick (`bench/xrec-quick1`, 4 x 120s, vs `sched-guided1`'s directed arm): no regression. instability 2/4 (2/4),
  stable-fast-ignore-promised, privileged-commit-fail-stable, rejected-no-medium-path 4/4 each (rates x0.90-1.36);
  controls `control`, `medium-path-quorum-fixed`, `privileged-multi-key-fixed` (12 trials, `-liveness-detects true`):
  clean, no inconclusive runs.
- Long (`bench/xrec-long1`, 4 x 600s, vs `bench/base-long4`): **neutral**. `TUNED` 4/9 configs (4/9), mean P@600s
  0.27 (0.30): discard-preaccept-deps 4/4 (x1.3), privileged-coord-wp 2/4 vs 3/4 (x0.61), privileged-skip-earlier-wait
  and recover-accept-skip-wait 2/4 each as before (x0.9; again detected by the same genomes); the other five 0/4
  both. `UNSEEN` 0/6.
- **The measurement cannot resolve what Contrast predicts.** At ~4 detections per CPU-hour, 4 x 600s expects ~3
  detections at the base rate and ~5 at 2x; 2 observed is consistent with either. Resolving 2x (~15 detections per
  arm) needs ~4 CPU-hours per configuration per arm. The targeted link is necessary, not sufficient: the funnel's
  later links (30-60% each) dilute a 2x gain in it, but should pass it through roughly proportionally.
- ~~Not adopted yet~~ **Adopted** (commit `5a0eba3a`) under the adoption rule agreed below: `-schedule-cross-recoveries`
  now defaults to 1 for the schedule director. The mechanism-level evidence (target links 1.5-2x on three faults,
  recover-await-committed activation 1.27x, no regression, controls clean) was judged enough, as the detection-level
  measurement cannot resolve it.

### Adoption rule, and what changed with it (agreed after interleaved recoveries)

**Rule.** A general change is adopted on mechanism-level evidence:
- `Contrast`'s target link up at least 1.5x on at least two faults;
- no fault's activation rate below 0.8x;
- controls clean;
- the quick no-regression run passes.

Adopted changes are stacked. A periodic large FaultBench run (e.g. 8 x 600s overnight) measures the stack's combined
effect, which compounds to something resolvable where each change alone is not. Coupled configurations count once
when scoring: privileged-skip-earlier-wait and recover-accept-skip-wait are detected by the same genomes.

**Interleaved recoveries adopted** (commit `5a0eba3a`).
- Reproducers: `-schedule-cross-recoveries` is now always printed for the schedule director. So a reproducer that
  lacks it was recorded before the change and means 0 (`ScenarioOptions.legacyScheduleArgs`, which `Contrast` applies
  to bench reproducers). `KnownDetections`' two schedule-director entries are pinned to 0.
- To replay an older bench reproducer by hand, add `-schedule-cross-recoveries 0`.
- Fingerprint: `Scenario` unchanged (`combined 0eb4d766afcbc06c actions 6744641f57e447ee`); schedule `combined
  ba4fae1703e49600 actions 1bdc3622ebb8314b` (was `7ae7b9126dd468ce` / `e6f8ced4edf31502`). `KnownDetectionsTest`,
  `DirectedHarnessTest` and `DirectedBurnTest` pass.

**Pitfall: Gradle's file-system watching misses edits in this container** (as in a `git stash` / `stash pop` round
  trip: `compileTestJava UP-TO-DATE` with stale classes). Build with `./gradlew --offline --no-watch-fs -x rat
  :accord-core:testClasses`, and check the class file's time when in doubt. Also, `pkill -f <pattern>` and `pgrep -fa`
  match the invoking shell's own command line (and print the whole classpath): use `pgrep -f '[S]plitting'`-style
  patterns.

### Where harm fails to follow activation (`Splitting`; latent missing dependencies)

**Question.** For the faults the generator activates but rarely detects, is the harm
- missed by the oracles (e.g. the run ends before an inconsistency becomes visible: proposal A, a decision-time
  dependency oracle);
- decided by what follows activation (an order the continuation rarely draws, which a search keeping a run's prefix
  and redrawing its suffix, i.e. splitting, could exploit);
- or decided already by the state at activation?

**Tools** (commit `7fab817b`; diagnosis only, Fingerprints identical):
- `ReplicaAgreement.latentMissingDeps` with `ChosenValues.possiblyChosen`, at the end of each run with
  `-Daccord.directed.latentDeps=true` (`OracleStats.latentDeps`). It looks for stable deps lacking a conflicting
  transaction that no replica knows to be decided or invalidated, but that the votes cast say may already be chosen
  to execute before (fast path, or an Accept quorum), and that no dependency implies transitively. These are exactly
  the inconsistencies the existing oracles miss only because the transaction was never decided. A decided one would
  fail `ReplicaAgreement`, or `ChosenValues` if decided otherwise.
- `ScheduleDirector.redraw` (`redrawAt`/`redrawSeed`): from a given call, every part not yet reached is redrawn as
  the generator draws it, along with the director's own choices. That is:
  - each flow's pending chain in order, after the frontier (a recovery's after its coordinator's first round, if that
    round is still pending);
  - late parts, late replies and timeouts after what they follow;
  - faults after the frontier, and heals after their faults.

  Structure (flows, cuts, fates, crash slots, recipients) is kept. Prefixes replay exactly: 0 mismatches of the
  first activation in every branch.
- `Splitting` (`bench/run-split.sh`): fresh genomes per configuration (as `Contrast` draws them, at the current
  defaults), and for each activated run that passes:
  - its latent missing deps;
  - M continuations redrawn just after the first activation (arm `activation`);
  - M redrawn from the first decision (arm `start`: the same structure, with the order redrawn);
  - each continuation's detection, attributed by rerunning it without the faults.

**Results** (`bench/split1`: 20k runs x 10 branches, both arms; `bench/split2`: 100k runs x 5 branches, activation arm,
for the faults the generator detects; split2's genomes include split1's, so for those faults only split2 counts):

| fault | activated runs | fresh detections | prefixes with a detecting continuation (activation arm) | hits per such prefix | start arm |
|---|---|---|---|---|---|
| discard-preaccept-deps | 10,915 | 3 | 4 of 10,912 | 1,1,2,2 of 5 | 0 of 2,210 (split1) |
| privileged-skip-earlier-wait | 18,620 | 1 | 1 of 18,619 | 3 of 5 | 0 of 3,727 |
| privileged-coord-wp | 913 | 1 | 0 of 912 | | 0 |
| recover-accept-skip-wait | 1,097 | 1 | 0 of 1,096 | | 0 |
| instability | 11,006 | 0 | 0 of 11,006 | | 4 of 11,006 (1 each) |
| medium-path-quorum, fast-quorum-medium-path, committed-no-wait, recover-await-committed, propose-no-mark-unstable | 3,010 / 7,780 / 448 / 189 / 205 | 0 | 0 | | 0 |
| not-accept-precommitted | 2 | 0 | 0 | | 0 |

- Every continuation detection was attributable.
- **Latent missing dependencies: none**, in any of the ~60k activated runs that passed.

**Conclusions.**
1. **No harm hides at the end of runs**, so proposal A (a decision-time dependency oracle against possibly-chosen
   transactions) would add nothing for these faults. It was kept as a diagnosis, not built into an oracle.
2. **Harm is decided by the state at the first activation, not by what follows.**
   - The fraction of activated prefixes from which some continuation detects is about the fresh detection rate per
     activated run (discard 4 vs 3 per ~11k; privileged-skip-earlier-wait 1 vs 1 per ~19k).
   - From such a prefix, continuations detect 20-60% of the time; from the others, 0 in 5-10.
   - So `Contrast`'s rarest post-activation links (1.4-18% of activated runs) mostly read out the prefix's state;
     they are not independent orders still to be drawn.
   - Splitting at activation would gain at most 1/q (about 2-5x) per good prefix, and only extra detections of a bug
     already found, which is worthless for discovery. Not pursued.
3. **The generator reaches the faulty branches mostly in states where they are harmless.** Activation is a weak
   level: the faults are activated 10^3-10^6 times per detection. What is rare is the state in which the branch's
   inference is wrong.
   - The `start` arm (same structure, order redrawn from the beginning) detects no more than fresh runs.
   - Instability is the exception: the `start` arm found 4 detections where the activation arm found none. Its
     activation is common (55% of runs) and says nothing about harm.

### Slow replies (the SLOW fate; `Contrast` finding 3)

**Built** (commit `bc7d940b`; `-schedule-slow P`, default 0, drawn last; Fingerprints identical):
- `Schedule.slow` / `slowSeed`, text `slow <density> <seed>`; meta feature `SLOW`; mutation operator `SLOW`.
- With chance P, a run draws a density log-uniform in [1/32, 1/2]. Each awaited request of a scheduled flow, of any
  round (slot or auxiliary: e.g. PreAccept, a read, a fetch, RecoverAwait), is then slow with that chance. The
  choice is decided by a hash of the seed and the request, so nothing is drawn from the director's own choices.
- For a slow request:
  - its coordinator is told the reply is slow (`Verb.SLOW`, as its slow timer would) at a position uniform after the
    frontier;
  - the reply is delivered at a position uniform after that.

  Like late replies, a slow reply is pulled forward if its flow's next part is due and waits on it. So it is late
  relative to other flows, not beyond its own flow's next step.
- Effects of a slow mark: PreAccept stops waiting for a fast quorum (`recordDelayed`), reads and fetches try
  another replica, and RecoverAwait fans out.

**Measurements:**
- **Mechanics:** 5-30 slow replies planned per run with P = 1; `DirectedBurnTest` covers mutations, crossovers and
  the text round trip.
- **Controls** (`bench/slow-controls`: all 8, both modes, 1 x 60s, `-liveness-detects true`): clean, with no
  inconclusive runs. ~900-1,000 runs/s directed and ~600-700 guided (on a machine shared with other benchmarks), with interleaved recoveries on.
- **`Contrast`** (`bench/contrast-slow` against `bench/contrast-xrec5`, i.e. the current defaults; 50k runs):
  - activations up 1.03-1.15x on 7 configs; recover-await-committed unchanged (490 vs 490);
  - the five target links up 1.1-1.2x (discard 996 -> 1,123, medium-path-quorum 170 -> 207, privileged-coord-wp
    28 -> 34, privileged-skip-earlier-wait 192 -> 208, recover-accept-skip-wait 92 -> 103).
- recover-await-committed's own funnel is unchanged. It ends at the structure: T1 has a second recovery that reaches
  Accept (6% of activated runs), then T1's coordinator's Commit and T0's recovery's Accept are begun (0 of 490). So
  slow replies were necessary to `Scenario`'s route, but they are not this fault's bottleneck under the generator.

**Verdict.** Below the adoption threshold (consistent but small gains, about 1.1-1.2x), so it stays opt-in. It is a
candidate for the first stacked overnight run.

### The remaining obvious gaps (agreed: close them before the state analysis)

**Built** (commit `3a074d2b`; all opt-in, Fingerprints identical; reproducibility test covers them):
- **Scattered late parts** (`-schedule-scatter P` per slot, drawn last; `SlotGenes.scatterAt`/`scatterFates`, text
  `scatter=<p>:<Fate>,...`; meta feature `SCATTER`; mutation operator `SCATTER`, with each scattered position a
  position gene). Each late recipient (by its index among the round's late recipients, modulo 6) is reached at a
  position of its own, uniform after the early part, with a fate of its own. This closes stage 2's residue "extra
  parts per slot beyond early/late", and varies when each replica sees a stale round (Contrast finding 4).
- **Votes placed by role** (`-vote-roles P`, decided from the votes' own seed, so no other draw changes;
  `Genome.VoteGenes.resolveByRole`). Each dissenting vote goes to a replica of a role drawn uniformly from: its own
  coordinator, another transaction's coordinator, an elector, a non-elector, or any replica (Contrast finding 5).

**`Contrast`** (50k runs per config, against `bench/contrast-xrec5`, the current defaults; with common random
numbers): activations / target links, as ratios.

| arm | activations | target links (discard, mpq, pcwp, pse, rasw) | verdict |
|---|---|---|---|
| slow replies (`-schedule-slow 1`) | 1.00-1.15 | 1.13, 1.22, 1.21, 1.08, 1.12 | small, consistent |
| scattered late parts (`-schedule-scatter 0.5`) | 0.99-1.12 | 1.17, 1.29, 0.96, 1.16, 1.00 | small, consistent |
| votes by role (`-vote-roles 1`) | 0.96-1.14 | 0.97, 1.06, 1.07, 1.18, 1.14 | neutral |
| start roles (`-schedule-start-roles 0.6`, built at stage 2) | 0.96-1.10 | 1.00, 0.93, 1.29, 0.97, 1.00 | neutral |
| early recoveries (`-schedule-early-recoveries 0.3`, built at stage 4) | 0.86-0.95 | 0.87, 0.81, 0.82, 0.83, 0.80 | negative |

- **Votes by role** raise the link they were aimed at, fast-quorum-medium-path's BUMP_FAR vote at a non-elector, by
  only 1.4x (0.87% -> 1.26% of activated runs), since few shards have non-electors. Its funnel then ends at the same
  structure (the coordinator a non-elector, then recovery rounds). not-accept-precommitted is still activated in 4 of
  50,000 runs.
- **Nothing reaches the adoption threshold.** Slow replies and scattered late parts are small consistent gains, so
  they are stacked together as the second arm of the stacked run (`bench/stack1-slowscatter`, 8 x 600s from
  `../wt-feat` at `3a074d2b`, started once `stack1-base` finishes; this replaces the slow-only arm).
- **So the obvious vocabulary gaps are closed.** None of them moves the hard faults' bottlenecks, which agrees with
  the splitting result: what is rare is the state at activation, a conjunction of several moderately rare
  conditions, not any single missing kind of event.

### Good against bad prefixes (`PrefixContrast`; step 1 of the next steps below)

**Tool** (commits `11dc532c`, `2c622819`; diagnosis only, Fingerprints identical; `bench/run-prefix.sh`):
- `ActivationState` (`-Daccord.directed.activationState=true`, via `RunFeatures.onFirstActivation`) describes the
  protocol state at a run's first fault activation, relabelled by TxnId order (TE, TL) and by node role (cE, cL, n).
  It records:
  - each transaction's local state per node: status, `+p` promised, `+r` accepted at a recovery ballot, executeAt
    relative to the TxnIds, and whether its deps contain the other transaction (`+dep`/`-dep`);
  - the pair of both transactions' states at each node;
  - what the network saw per ballot and phase (sent, ok replies cast, fast votes cast).
- `PrefixContrast` labels activated fresh runs:
  - **good**: the run detects, or one of 5 continuations redrawn just after the activation detects; also the bench
    detections, replayed;
  - **bad**: the run and all its continuations pass.

  It then contrasts them on these `at:` features and on `Contrast`'s `has:` and `pre:` features.

**Results** (`bench/prefix2`, 100k runs per config; good prefixes 11-34, mostly bench detections):
- **The combined features nearly separate good from bad.** The greedy funnels leave 0-23 bad prefixes of
  1,096-18,618 once the good prefixes' shared features are imposed (recover-accept-skip-wait 0, privileged-skip-earlier-wait 1-5,
  privileged-coord-wp 3-4, discard 23). With `at:` features alone they left 300-2,000.
- **Each good prefix is a conjunction of about 6-12 conditions**, each passed by 25-90% of the bad prefixes still
  remaining at that point. Conditions recurring across faults:
  - **a full electorate** (`electorate=5/5`: 92-100% of good prefixes vs 24-29% of bad), because the narrow options
    shrink electorates with chance 0.7, which other faults need;
  - **a coordination that reached a minority** before the other transaction's recovery: TL's PreAccept cast exactly 2
    (fast) votes, and TL is PreAccepted, promised and without TE in its deps at 1-2 nodes (privileged-skip-earlier-wait,
    recover-accept-skip-wait); TE's PreAccept cast exactly 1 (discard);
  - **orders of votes between the transactions** (e.g. TL's fast vote before TE's later vote), and which
    recovery rounds were begun or skipped (structure).
- **There is no single missing feature.** It is the depth problem of the ordering-depth analysis (3-8 conditions,
  each moderately likely) seen at the state level: P(good) is roughly the product of the conditional pass rates,
  10^-4 to 10^-5 per activated run.

### Next (proposed after the gaps and prefix results): exploring from states, not from schedules

Neither generation (each condition drawn independently, so their probabilities multiply) nor guided search (a mutated
schedule replays nothing of its parent's prefix exactly, so a rare partial state is not kept) is suited to a
conjunction of 6-12 moderately likely conditions that build up over a run. Exact prefix replay plus redraw
(`ScheduleDirector.redraw`) makes a third option possible: **Go-Explore over protocol states** (Ecoffet et al.,
Nature 2021; also multilevel splitting / RESTART in rare-event simulation). Design:
- **Cells:** a coarse abstract state of the cluster at milestones (a round first sent, a recovery begun, a decision
  taken). For example, the `ActivationState` vocabulary reduced to each transaction's status multiset, the pair
  states at the coordinators, and the ballots and phases begun, together with the configuration's roles (privilege,
  electorates, votes).
- **Archive:** each cell keeps the first (or cheapest) genome and call that reached it, and how often it has been
  chosen and has led somewhere new.
- **Loop:**
  - choose a cell, weighted towards rarely chosen cells and those whose children were new;
  - return to it by replaying its genome up to its call;
  - explore by redrawing the rest (`redraw`, a new seed), optionally mutating structure genes not yet used;
  - add the new cells reached;
  - mix in fresh genomes (configuration diversity) and, as now, check every run with the oracles.
- It is generic: cells are protocol states, never fault activations. It is judged as before (FaultBench on the whole
  group, `UNSEEN` included), plus a mechanism-level measure: how quickly it reaches the conjunctions the good
  prefixes share, compared with fresh runs and guided search.
- The expected gain, where conditions arise in sequence, is from their product to roughly their sum. Conditions
  fixed by the configuration (e.g. a full electorate) still multiply, but a cell that has them is revisited cheaply.

Still open from before: a larger held-out set; and the stacked run (above).

### Go-Explore: built, first screens (negative so far)

**Built** (commits `befeded9` to `91f8bdb2`; FaultBench/ParallelBench mode `goexplore`, schedule director only;
Fingerprints identical):
- `Genome.redraw(call, seed)`, lineage `r<call>:<seed>`: replay the run up to the call, then redraw the rest. Later
  redraws are dropped, so nested returns compose (`ScheduleDirector.redraws`, applied in order).
  `DirectedBurnTest` checks that a redrawn genome reproduces from its lineage and returns to its parent's cells up to
  the call, twice nested.
- `Cells`: the run's abstract state, recorded at each call to the director whenever it changes, at a resolution set
  by `-cells`:
  - 0: every class with its flags, counted to 3, the phases of each ballot, and the fast votes;
  - 1: base classes counted to 2, with counts of promised and dependent nodes;
  - 2: each transaction's furthest class and how many nodes reached it, plus the coordinators' pairs;
  - 3: the furthest class, how many nodes know the transaction, whether any promised, and its recovery ballots;
  - 4: resolution 3 plus the set of branch events taken so far, less unrewarded ones.

  Every resolution includes the configuration roles (privilege, full electorates). Recording costs ~5% (identical
  behaviour, checked on 3,000 runs).
- `GoExplore`:
  - an archive keeping the first lineage and call that reached each cell (at most 300k cells, then random
    replacement);
  - selection by a tournament of 8, scored `1/sqrt(1+chosen) + 1/sqrt(1+chosenSinceNew) + 1/sqrt(1+seen)`;
  - each run is fresh with `-goexplore-fresh P`, otherwise a return to the chosen cell plus a redraw;
  - cells are counted only after the return.

**Cell growth on `control`** (new cells per run): resolution 0 about 10; 1 about 6; 2 about 2.5; 4 about 3 (all
fill the archive within minutes). Resolution 3 saturates at about 3-11k cells per configuration (0.04 per run).
Returns cost about 30% more than fresh runs (~650-730 runs/s against ~1,000), since chosen cells lie in longer runs.

**FaultBench screens** (300s trials on the faults the schedule director detects, against the directed baseline
`bench/base-xrec`: `xrec-long1` + `stack1-base` at 8 x 600s, `xrec-quick1` at 4 x 120s;
`bench/ge1-cells{2,1}`, `ge2-fresh{0.3,0.5}`, `ge3-cells3`):

| arm | trials | pse | rasw | pcwp | mpq | discard (rate ratio) | the 4 quick faults (rate ratios) |
|---|---|---|---|---|---|---|---|
| cells 2, fresh 0.1 | 2 | 2/2 (5.1x) | 0/2 | 0/2 | 1/2 | 2/2 (0.36) | 0.15-0.45 |
| cells 1, fresh 0.1 | 2 | 0/2 | 0/2 | 0/2 | 1/2 | 1/2 (0.13) | 0.14-0.45 |
| cells 2, fresh 0.3 | 2 | 0/2 | 1/2 | 0/2 | 0/2 | 1/2 (0.10) | 0.16-2.9 |
| cells 2, fresh 0.5 | 2 | 0/2 | 0/2 | 0/2 | 0/2 | 1/2 (0.08) | 0.9-117 (instability in 1.5s, luck) |
| cells 3, fresh 0.3 | 4 | 0/4 | 0/4 | 0/4 | 0/4 | 0/4 | 0.22-0.78 |

(pse = privileged-skip-earlier-wait, rasw = recover-accept-skip-wait, pcwp = privileged-coord-wp,
mpq = medium-path-quorum.)

- **Pooled over the arms** (12 trials x 300s = 1 CPU-hour per configuration), against the baseline:
  - pse 2 detections (2.0/h vs 4.4/h);
  - rasw 1 (1.0 vs 4.4);
  - pcwp 0 (vs 1.7);
  - mpq 2 (vs 0 in 1.3 CPU-hours: the only gain);
  - discard 5 (5/h vs 76/h: a clear loss);
  - the quick faults mostly slower.

  Every detection was attributable, and most came through chains of 1-4 returns, so the mechanism is exercised.
- **Why discard suffers:** ~1.2M returns across the arms produced next to no detections. The fresh runs alone
  account for what was found. Returning to cells that are novel under these abstractions moves effort away from the
  ordinary states in which discard's harm lies. The abstractions describe how far each transaction got, which fresh
  runs already cover broadly. They do not describe the conjunctions `PrefixContrast` found (vote counts and orders
  between the transactions, a minority-reached coordination met by the other's recovery, configuration), so rare
  cells are mostly odd states unrelated to harm.
- **Verdict so far:** not an improvement in this form; stays a mode, not a default. The abstraction is the crux.
  Screening abstractions by FaultBench is too slow and noisy (each arm is 45 minutes for a handful of detections).

**Next (proposed):**
1. **A mechanism-level yardstick for abstractions:** per CPU-second, how many runs reach k of each fault's good-prefix
   conditions (the `PrefixContrast` funnels, used for evaluation only, never as cells or rewards), for fresh runs,
   guided search and each Go-Explore variant. Counts are in the hundreds to thousands rather than single detections.
2. With it, try abstractions closer to those conditions, but stated generically:
   - the pair of both transactions' local states at each node, by role;
   - the votes cast per round (as at resolution 0), with only the coordinators' nodes kept individually;
   - selection weighted by an interest score (e.g. a transaction stable at exactly one replica while others are
     uncommitted; both transactions in flight), as `AbstractStates` has.
3. A portfolio (fresh runs by default, Go-Explore in a share), if some abstraction gains on some faults without
   losing on others.

### Stock-take (after Go-Explore's first screens)

**Mechanisms and their status** (schedule director):

| mechanism | default | evidence |
|---|---|---|
| crashes, competing and second recoveries, Waiting fetches, late parts with fates, cuts by shape | on | stage 1 |
| probes (0.3 per slot), node faults (0.5 per run) | on | neutral at adoption (4/14 before and after) |
| late replies, local timeouts (0.3) | on | +2 faults (privileged-commit-fail-stable; vocabulary gaps) |
| interleaved recoveries | on (1) | Contrast links 1.5-2x; FaultBench neutral |
| blending | off | no difference |
| stances, selectors | off | no gain (3/16) |
| start roles | off | Contrast neutral; blocks recoveries (REC1 not started 5.9% -> 14.2% of runs) |
| early recoveries | off | Contrast negative (0.8-0.9x) |
| meta-randomisation (selection, windows) | off | windows hurt at 600s; selection neutral |
| aux positions | off | neutral |
| relations (canonical graph) | off | neutral (4 x 600s); activations unchanged |
| slow replies, scattered late parts | off | small consistent gains (1.1-1.3x); stacked run running |
| votes by role | off | neutral |
| search: guided; + pairwise arrival / state features; seeded corpora; Go-Explore | directed default | guided modest +; pairwise features dilute; state features neutral; seeding transfers only between related `TUNED` faults; Go-Explore negative so far |

**Usage** (`Inventory`, commit after `91f8bdb2`: genes drawn against events enacted, 4,000 `control` runs at the
defaults; `-Daccord.directed.countUnscheduled=true` breaks down unscheduled deliveries):
- **Most planned slots never begin:** 12.3 per run, 7.1 of them never begun, because crashes skip later slots and
  fast paths skip Accept. So per-slot genes are often dead:
  - probes: 3.5 genes per run, 3.0 enacted in 58% of runs; 34% of runs also have a void probe (an "other
    coordinator" in a one-transaction run);
  - late replies: 3.5 genes per run, 1.65 enacted in 59% of runs;
  - local timeouts: genes in 41% of runs, enacted in 13.6%.
- **Node faults:** drawn in 49.5% of runs; isolation in about 62% of those (20% unresolved, 6% rejected by the
  budget); heals in 27% of runs.
- **Crashes:** coordinators crash in 71% of runs, recoveries in 16%.
- **About 30% of deliveries are unscheduled** (30 per run in 56% of runs, against 67 scheduled):
  - client polls (52% of runs);
  - Waiting Awaits (12% of runs, ~25 each);
  - **recoveries the schedule did not plan** (BeginRecovery 16% of runs, Commit 13%, Apply 13%, Accept 8%), which
    are delivered only once nothing scheduled can proceed, so they never interleave with anything.
- Opt-in mechanisms fire as intended when enabled (slow replies in 83% of runs, ~6 each; relations applied in about
  half; selectors in about two thirds; aux positions in 81%).

**Reading.** The mechanisms are used, but every per-slot one is diluted about 2x by dead slots. All of them act on
one of 6-12 conditions that must coincide, so 1.1-2x on one condition is invisible at the detection level with our
power. Three gaps stand out:
- unplanned recoveries run uninterleaved;
- harm-based oracles leave 10^3-10^6 activations per detection;
- the evaluation set is small.

### Superseded: next steps proposed after the splitting results

The two probes move the bottleneck. It lies neither in oracles missing late harm nor in the order after activation,
but in the state at decision points: which states the faulty branches are reached in. Options, in order:
1. **Contrast the good prefixes against the bad**, at activation, with state at the branch's inputs (each
   transaction's status, votes and possible executeAts at the deciding node and the nodes it consulted). Do this per
   fault, but read it for general classes of state the generator rarely composes. More good prefixes come cheaply
   from `Splitting` with more runs (discard gives ~4 per 100k runs) and from bench detections. The aim is vocabulary
   or features, judged on the whole group as before.
2. **A larger held-out set** (mutants at uninstrumented sites, or faults mined from history), so that the stacked
   run, and any new direction, are judged on more than ~4 live `UNSEEN` faults.
3. **The first stacked overnight run**: the current defaults (interleaved recoveries) against the same with slow
   replies, 8 x 600s on the hard `TUNED` configs and `@unseen`.

   **Running.** The baseline is `bench/xrec-long1` (trials 0-3) plus `bench/stack1-base` (trials 4-7, the same code
   path; from `../wt-slow` at `bc7d940b`), done. The second arm, `bench/stack1-slowscatter` (slow replies and
   scattered late parts, trials 0-7; `bench/run-stack1b.sh` from `../wt-feat`), was deferred for the Go-Explore
   screens and restarted 2026-11-18 ~17:40 UTC (about 5h). Do not rebuild `../wt-feat` until it finishes. Compare with `ParallelBench -summarise bench/stack1-slowscatter -compare <base trials merged>`.

## 6. Open questions

- Is the macro rule of 3.3 enough to express "B after A" in practice, or do we need explicit waits for parts of other
  flows (measured by deferral rates in stage 1 and gaps in stage 2)?
- Which cut distribution: uniform over sizes, or biased toward the quorum thresholds (`MINIMAL`, `ONE_SHY`), where
  the intersection arguments are tight?
- How many recovery flows to anticipate per transaction (0-2), and whether recoveries may start while the original
  coordinator is still live (competing coordination, not just recovery after a crash).
- Whether node faults should be crash-stop only, or also isolation that heals at a later part.
- Intra-node interleaving (`privileged-multi-key`, `replica-execution`): local command store tasks as parts once the
  simulation can yield between them (PLAN.md item 4); out of scope until stage 3.
