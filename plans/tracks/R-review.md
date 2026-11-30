# Track R: review of the schedule director (participant selection, probability distributions, quorums)

Owner: Track R agent (`worktrees/wt-R`, branch `track-R`, from track-A `0f0c735b`). Brief: `agents/briefs/R.md`.
Measurement-only code: `QuorumAudit` (`4dd4dafe`). Bench directory: `bench/R-quorums/`. Fingerprints identical.

## Status
- 2026-11-30, session 8: **checkpoint: targeted review of stall detection and the liveness tail**, `R-tail.md`
  (measurement `098bace5`, not to merge; bench `bench/R-tail/`). SEQUENCE does not make the tail fire more; the tail's
  recoveries follow crashed coordinators and failed recoveries/decision fates (design); the waiter rule misses some
  real waiters (bug, about a tenth of the tail's recoveries); a tenth of SEQUENCE segments fall to the drain.
- 2026-11-23, session 1: **checkpoint reached.** Review complete. It has the inventory (section 1), the quorum audit
  (section 2, with three short checks), and the ranked proposals with a vocabulary for interacting quorums (section
  3). Nothing is implemented: Track A owns the schedule package. No requests are pending; section 5 has optional
  follow-up checks for whoever implements the proposals.

- 2026-11-27, session 7: **checkpoint:** `R-interleaving.md` section 16 (`02b05174`): the screen's order-diversity and C-rr loss is caused by coordinator anchors serialising starts; recommendation CONCURRENT start 0.8. Merged track-A `8c87a2c2` (`0bc8cd33`); experiments in `e0761a7c` (`-Dr.exp`, not to merge). Bench `bench/R-overlap/`.
- 2026-11-26, session 6: **checkpoint:** `R-interleaving.md` section 15 answers Track B on C-rr-4a's third mechanism (`524ec313`). Two small general additions for A; no experiments.
- 2026-11-26, session 5: **checkpoint: review of Track A's steps 0-7**, `R-interleaving.md` section 14 (`866673f7`).
  Merged track-A (`d7dadb23`) into track-R to run it. Added release counters and `-Dr.exp` experiments to
  `RoundEngine` (`bff2aecf`; for A to re-implement, not to merge; Fingerprints identical to track-A). Tail share
  75% -> 27% at keys 1 with six rules. Bench `bench/R-review-levels/`. Four points flagged for the user (14.6).
- 2026-11-25, session 4: **checkpoint: the note revised for the user's answers** (`cbfd5da2`..`c95d494e`; the list of
  revisions is at the top of `R-interleaving.md`). SUSPECT_FAST is the lower boundary of unknown; FALSE_SUSPECT is
  the favoured variant; sources via a director `TopologySorter`; the composition/catch-up partition with an example.
  Open: the note's questions 11-14. Next: Track A implements (step 0, the sorter, can go first).
- 2026-11-25, session 3: **checkpoint reached: the interleaving design note** `plans/tracks/R-interleaving.md`
  (sections 0-13, committed section by section; design only, Track A implements once the user has reviewed it). It
  subsumes proposals 1, 4 and 5. Merged `directed-burntest` `eebf00c1` (notes only). Added a branch summary to
  `QuorumAudit` (`b970dde6`; Fingerprints identical: Scenario `0eb4d766afcbc06c`, schedule `d910738ed5a038d7`
  actions `2d5816322f4187ac`). Baseline in `bench/R-suspect/`. Next: the user's answers to the note's open questions
  (section 13); then support Track A's screen (9.4) with QuorumAudit runs.
- Held-out note (session 3): while reading the recovery rule I saw two `Faults.h2_*` switch sites by accident
  (`Shard.fastQuorumSize`, `Recover`'s extraRejects). I did not use them; the note says so (section 0).

## Decisions
- **What counts as a participant choice.** Every place the run's outcome depends on *which node* takes part:
  genes, the director's runtime choices (`take()`, the tail), Genome/Scenario configuration the schedule director
  inherits (coordinators, votes, electorates), and rules. Implementation-internal choices (e.g. which replica a read
  or a CheckStatus asks) are listed, marked "implementation", because the director only times them.
- **Measuring enacted relations, not genes.** `QuorumAudit` reads what the run did (`Parts` rounds: delivered,
  replied and reply-delivered calls per node) and the topology (`ScheduleContext.shards`). It does not read the
  schedule's early parts. The relations vocabulary acts on planned early parts, and the protocol acts on what nodes
  knew when they replied. The audit shows these differ (section 2.3).
- **Definitions used by the audit** (`QuorumAudit` javadoc):
  - Q, a recovery's quorum: the replicas whose BeginRecovery (BeginInvalidation) replies reached it no later than
    its next round, plus its own node (it replies to itself locally).
  - F: X's PreAccept voters, i.e. the coordinator (local vote) and every replica that replied, at any time.
  - "excess": the number of common nodes above the least the sizes allow, max(0, |Q|+|F|-|S|). A common node counts
    only if it had voted before it answered the recovery. So "excess −" means some member of Q voted only after
    answering, i.e. the recovery overtook the PreAccept.
- **The baseline arguments** are those of the benchmark: `-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5
  -gates 0.3`, schedule director defaults, config `control`, genomes `0x1A7E0000 + i` as in `Inventory`.
- **Held-out integrity:** I did not read the UNSEEN notes, `heldout*`, track-E, fault switches' activation
  branches, or U's R5. F-nap's report I read for its general lessons only.

---

## 1. Inventory: who takes part, and how likely things are

### 1.1 Participant choices

Legend for "How": **K** = keyed gene (a seed or index in the schedule text, stable under unrelated mutations);
**R** = relative to roles of the run (coordinators, witnesses, electors, ...); **U** = uniform; **RT** = the
director's runtime random stream (`ScheduleDirector.random`: positional, not keyed, and not in the text; it changes
whenever anything earlier changes); **H** = a hash of a seed with a run-dependent key; **G** = Genome/Scenario
configuration, outside the schedule; **Rule** = deterministic rule; **Impl** = the implementation chooses.
"Param": a named field of `Schedule.Options`; "CLI": settable from `ScenarioOptions`. ⚠ marks an inconsistency,
explained in 1.3 (I-numbers).

| # | What is chosen | Where | How | Param / CLI | Mutated by | Text form |
|---|---|---|---|---|---|---|
| P1 | each transaction's coordinator | `Scenario.chooseCoordinator`; `Genome.randomPlan` | G, U over **all** nodes (`coordinator % n`, so often a non-replica, since n ∈ [rf, rf+2]); `CoordinatorOverlap` (ANY/INCLUDE/EXCLUDE the previous coordinator, uniform); avoidance also driven by Scenario-only genes (`quorumOverlap.avoidsCoordinator`, `prev.stop && coordinatorRole.isExcluded`) | no / no | genome structural `m` (cases 4, 9) | genome only ⚠ I6 |
| P2 | a round's recipient order (who forms the early part) | `ScheduleDirector.orderOf`, `SlotGenes.orderSeed` | K, U permutation `mix(orderSeed ^ id)`, **independent per slot** | — | RECIPIENTS | `seed=` ⚠ I11 |
| P3 | the cut size per shard | `earlyOf`, `SlotGenes.shape/fastQuorum/fraction` | K; shape weights; **one shape for every shard** of the round; counts nodes, **blind to the electorate** (a "fast" MINIMAL cut may hold non-electors) | `shapeWeights`, `fastQuorumChance` / no | CUT | `shape= fast fraction=` ⚠ I10, I12 |
| P4 | the effective quorum inside an early part larger than the quorum (shape ALL, RANDOM, overlapping shards), and which reply completes a round | `take()`: `options.get(random.nextInt(...))` | **RT**, U | no / no | none (only a director-seed redraw) | no ⚠ I3 |
| P5 | probe replica | `probeOf`, `Schedule.probeKind` | K index + R kind; kind **uniform** over COORDINATOR / OTHER_COORDINATOR / NON_COORDINATOR (REC) or coin (others); FIRST with 1/2 if relations are on | `probeChance` / CLI; kind weights hard-coded | PROBE | `probe=` ⚠ I7 |
| P6 | which early reply is held late | `lateReplyOf` | K index, U among early recipients (in order), at most one per slot; position U after the early part | `lateReplyChance` / CLI | LATE_REPLY | `lateReply=` ⚠ I16 |
| P7 | which replies are slow | `considerSlow` | H of `slowSeed` and `requestKey(node, messageId)`: message ids depend on history, so the set reshuffles after any upstream change; density log-uniform [1/32, 1/2] per run; **blind to role and kind** | `slowChance`, `minSlow/maxSlow` / CLI for the chance | SLOW (all at once) | `slow <d> <seed>` ⚠ I4 |
| P8 | which late recipients are dropped / failed / delivered, and when | `classify`, `scatter`, `lateFate` | K: one fate per slot, or (scatter) per late index mod 6 (`SCATTER`); positions U after the early part | `lateFateWeights`, `scatterChance` / CLI for scatter | FATE, SCATTER | `fate= scatter=` |
| P9 | when dropped requests time out | `timeout()` | H of `orderSeed + 1`: **coupled to P2** | no | only via RECIPIENTS (side effect) | no ⚠ I2 |
| P10 | recovery start node (default `replica`) | `startNodeOf` | H of slot 0's `orderSeed`, U over reachable replicas: **coupled to the BeginRecovery recipient order**, not role-relative | — | only via RECIPIENTS on slot 0 (side effect), REDRAW_FLOW | no (implicit) ⚠ I1 |
| P10r | recovery start node under `-schedule-start-at role` (opt-in) | `placeNode`, `drawPlace` | K, R (OTHER_COORDINATOR / BOTH / X_ONLY / Y_ONLY / NEITHER), void fallback to a witness | `placeWeights` / CLI | PLACEMENT | `place=` |
| P11 | start roles (off) | `startNodeOf` | K, R | `startRoleChance/Weights` / CLI chance | none | `startRole=` |
| P12 | entry point (Recover / Prepare / Invalidate / MaybeRecover) | `drawVia`, `drawMaybeRecover`; under role `entryOf` by start knowledge | K, shares | `direct*Chance`, `maybeRecoverChance`, `entryUnseen/Neither` / CLI | RECOVERY_START, MAYBE_RECOVER, PLACEMENT | `via= maybeRecover entry=` |
| P13 | Invalidate's shard (default `route`) | `Invalidate.handle`: `tracker.promisedShard()` | **Impl + RT**: the first shard to reach a promise quorum, i.e. by delivery order | — | none | no ⚠ I3 |
| P13s | Invalidate's shard under `-schedule-invalidate-scope shard` (opt-in) | `invalidateScope` | K, home weight | `invalidateHomeWeight` / CLI | PLACEMENT | `shard=` |
| P14 | Waiting fetch: its node | `take()` over the progress-log runs offering the planned start | **RT**, U among the nodes whose progress log offers it | — | none | no ⚠ I3 |
| P15 | fetch sources (which replicas a CheckStatus asks, in which order) | implementation; the director positions aux rounds just before the flow's next part | **Impl**; arrival order **RT** | — | none | no ⚠ I5 |
| P16 | when a fetch may run | `isFetchGated` (`disseminated`: a binary rule); `phase` (opt-in): one H draw per (txn, node, phase) | Rule / H | `fetchChances` / CLI | none (`fetchSeed` never mutated) | `fetchGate`, `fetchPhase` ⚠ I13, I14 |
| P17 | crash targets | `Schedule.transaction`, `crash` | K: coordinator 0.5; second recovery 0.3 (first crashes 0.75); `crashAfter` U over slots, position U. **A crash is of a flow, not of the node: the node still answers recoveries** | chances in Options / no CLI | CRASH (removal 0.3 hard-coded) | `crash=` ⚠ I9 |
| P18 | node-fault targets | `Schedule.fault`, `resolve` | K, R: ANY / COORDINATOR / RECIPIENT / RECOVERER by `targetWeights`; RECIPIENT = a recipient of the *coordinator's* slot round only; slot U, early/late coin, recovery U{1, 2}; count U{1..maxFaults}; heal 0.5 | `faultChance` CLI; the rest in Options, no CLI; coin and U hard-coded | FAULT (0.4 / 0.3 / 1/2 hard-coded) | `fault` lines ⚠ I8 |
| P19 | injected PreAccept votes (who dissents, and how) | `Scenario.chooseVotes`, `VoteGenes.resolve` | G; the coordinator with 0.7, then U over the **front half of an id-sorted list**: biased to low node ids; by role only under `-vote-roles` (default 0), uniform over roles | `-votes` CLI; the internals hard-coded | genome `m` | genome only ⚠ I6 |
| P20 | fast-path electorates | `DirectedBurn.shrinkElectorates` | G, from `baseSeed`: per shard with `-electorates`, size U in [min, n), subset U | CLI chance | only by redrawing `baseSeed` (whole topology) | no ⚠ I6 |
| P21 | relations between quorums (off) | `relate`, `pivotOf` | K, R: MINIMAL / DISJOINT / RANDOM / MAXIMAL between planned early parts on canonical edges; pivot kinds | `relationChance` CLI, `relationModeWeights`, `pivotWeights` | RELATION | `rel=` (section 2.3: no enacted effect) |
| P22 | selectors and stances (off) | `orderOf`, `isSelected` | K, R | `selectorChance`, `stanceChance` CLI; 0.7 constants | none for stances | `selector= stance=` |
| P23 | adhoc flows (unplanned recoveries, fetches, client polls) | `adhoc` | K by label hash, drawn with **`ADHOC_OPTIONS = new Schedule.Options()`** (class defaults, not the run's options); no probes, late replies or scatter | — | none (`adhocSeed` never mutated) | `adhoc <seed>` ⚠ I14, I15 |
| P24 | the liveness tail | `decide0` end, `BenignDirector.unstall` | Rule + RT: unscheduled `random.pick`; a crashed flow's timeouts first; lost timeouts; benign actions vs throttled release by coin 1/2; a gated fetch only when nothing else can proceed; local timeouts `random.pick` | no | none | no ⚠ I17 |
| P25 | a client told its outcome | `notifyClient` / `giveUpIfUnknown` | Rule: by any reachable replica, when nothing scheduled can proceed | no | none | no |
| P26 | which keys a transaction touches; kinds | `Genome.pickKeys`, `randomPlan` | G: 1 + U{0, 1} keys, share-key chance, write coin, readsWrites 0.75, inverted TxnId order 0.3 | `-keys`, `-ops` CLI; the rest hard-coded | genome `m` | genome only |

### 1.2 Probabilities ("how likely"), beyond A's list

A's list (`A-control.md`, "Probability parameters of the schedule director") is complete for the named parameters
of `Schedule.Options`. Three columns are added here: **CLI** (only some are settable), **mutation** (whether the
operators use the same distribution), and **text** (whether a reproducer carries it). I also found constants that
A's list does not have.

| Probability / distribution | Where | Named | CLI | Used by mutations | In text |
|---|---|---|---|---|---|
| `coordinatorCrashChance` 0.5, `secondRecoveryChance` 0.3, `competingRecoveryChance` 0.3, `firstRecoveryCrashChance` 0.75, `waitingChance` 0.3 | `Schedule.transaction` | yes | **no** | REDRAW_FLOW yes; CRASH uses its own 0.3 removal; RECOVERY uses 0.5 | outcome only |
| `shapeWeights`, `lateFateWeights`, `fastQuorumChance` | `Schedule.flow` | yes | **no** | yes (CUT, FATE) | outcome only |
| `targetWeights`, `healChance`, `maxFaults` | `Schedule.fault` | yes | **no** (only `faultChance`) | FAULT yes | outcome |
| probe kind: uniform over 3 roles (REC) or 2 (others); FIRST 1/2 with relations | `Schedule.probeKind` | **no** | no | PROBE (same code) | outcome |
| fault: early/late 1/2, slot U, recovery U{1, 2}, count U{1..max} | `Schedule.fault` | **no** | no | same code | outcome |
| relation drawn 1/2 (RANDOM graph: 0.7 own / 0.7 other); partner slot FIRST 1/2; modes meta-randomised ×2^U[−1, 1] per run | `randomRelations`, `drawRelations` | **no** | no | RELATION: 0.4 removal, 1/2 replace (hard-coded) | outcome |
| selector/stance avoid 1/2, flow 0.7, `stanceOtherChance` 0.7 | `randomSelector`, `random` | partly | no | — | outcome |
| chain positions sorted U; late part U after the early part; late reply U; scatter U; timeouts U (hash of `orderSeed + 1`); slow mark U, then reply U | `flow`, `scatter`, `timeout`, `considerSlow` | **no** (distributions, not chances) | no | MOVE/SWAP/REVERSE/ORDER_* use other kernels (near a neighbour, or U) | positions yes |
| within-part order U; blend; aux draw | `take`, `maybeBlend`, `auxPart` | no / `blendChance`, `auxDrawChance` | yes for the latter two | no | no (RT) |
| tail: benign vs throttled 1/2; unscheduled U; local timeouts U | `decide0` | **no** | no | no | no (RT) |
| `MAX_REPEATS` 8, `MAX_PROGRESS_LOG_RUNS` 4, `SCATTER` 6, `ADHOC_INDEX` | `ScheduleDirector`, `Schedule` | constants | no | — | — |
| fetch gate `disseminated`: 0 before dissemination, 1 after (a binary rule); `phase`: `fetchChances` | `isFetchGated` | `fetchChances` | yes | `fetchSeed` not mutated | yes |
| Genome: votes (count thresholds 0.45/0.8, coordinator 0.7, half-pool), write coin, readsWrites 0.75, inverted order 0.3, shareKeyChance, recoverers 0.4/0.7 (Scenario) | `Genome` | **no** | `-votes`, `-vote-roles`, `-keys`, `-ops` only | genome `m` | genome |
| electorate: size U[min, n), subset U | `shrinkElectorates` | **no** | `-electorates` (chance) | `baseSeed` only | no |
| mutation internals: ops per mutation 1 + (0.3 ? U{0..2}), removals 0.3/0.4, keep position 1/2, RECOVERY 0.5 | `Mutations.mutate` | **no** | no | — | — |

A correction to A's list: `Shape`'s order is MINIMAL, ONE_SHY, SINGLE, ALL, RANDOM, so the weights
0.35/0.2/0.1/0.15/0.2 give ALL 0.15 and RANDOM 0.2. A's list names them in the order MINIMAL, ONE_SHY, SINGLE,
RANDOM, ALL.

### 1.3 The inconsistencies

Ordered by how much they matter for quorums, which section 2 measures.

- **I3. Runtime-stream choices decide who takes part.** `take()` picks uniformly from the head part's enabled
  choices with `ScheduleDirector.random`. This decides:
  - which replies complete a round whenever the early part exceeds the quorum (shape ALL, weight 0.15; RANDOM, 0.2,
    with a large fraction; a node shared by two shards), and which late recipient completes a ONE_SHY round (0.2);
  - which node's progress log starts a planned Waiting fetch;
  - which shard a default Invalidate promises on;
  - the order of a fetch's replies.

  None of this is keyed, mutated or in the text. **Measured:** two runs of the same genome that differ only in the
  director's seed give a different recovery quorum in **24.5%** of matched recoveries (647 of 2,644). Another 208
  recoveries occur in only one of the two runs. The coordinator's PreAccept decision quorum differs in **12%** (369
  of 3,017) (`bench/R-quorums/reseed.txt`, 2,000 genomes). So about a quarter of the recovery quorums that keyed genes
  appear to choose are in fact chosen positionally (principle 4).
- **I11. Quorums are independent uniform draws.** Each slot's order is an independent uniform permutation, so the
  enacted intersections of any two rounds follow the hypergeometric law of their sizes (section 2.2). The only
  vocabulary for interacting quorums, relations (P21), is off, and has no measurable effect when on (section 2.3).
- **I12. Cuts are blind to the electorate.** A "fast" MINIMAL PreAccept cut is `fastQuorumSize` recipients in
  seeded order, electors or not. Under `-electorates 0.7` it is often not a fast quorum of electors, so the
  fast-path boundary (C-np-1b) is hit only by chance. Recovery cuts likewise ignore electors, which C-rec-5b/6c
  depend on.
- **I10. One shape and one order for every shard.** A multi-shard round's cut, and its late part's fate (except
  scatter), are the same in every shard. A decision that reaches a slow quorum in one shard but not in another is
  therefore rare: 0.35% of runs under `-keys 2` (section 2.2, Q8). C-rr-4a needs it (C's finding).
- **I1. The recovery start node is coupled to the BeginRecovery order.** Under the default `replica`, the start node
  is a hash of slot 0's `orderSeed`. RECIPIENTS therefore moves the start node too, no operator moves it alone, and
  the choice is role-blind (U found start nodes cost 0.1-0.7 per route). A's `role` mode fixes this, but is opt-in.
- **I2. Dropped requests' timeouts are coupled to the order** (a hash of `orderSeed + 1`).
- **I4. Slow replies are keyed by message id.** Message ids shift with any upstream change, so the set of slow
  replies reshuffles under unrelated mutations. They are also role-blind: a recovery's reply from the coordinator is
  as likely to be slow as any other. SLOW mutates density and seed only as a whole.
- **I5. Fetch sources are undirected.** CheckStatus asks one replica at a time, chosen by the implementation. The
  director only times the round (just before the flow's next part). F-nap's general lesson was that the knowledge
  of a fetch's sources decides what it propagates. Measured: of CheckStatus rounds sent after a decision, 80% reached
  repliers that knew it, 20% repliers that did not (Q11).
- **I6. Coordinators, votes and electorates live in another director's genome.**
  - They are not in the schedule text.
  - Coordinator avoidance depends on Scenario-only genes (`quorumOverlap`, `stop`, `coordinatorRole`), which mean
    nothing to the schedule director.
  - Dissenting votes are biased towards low node ids (a front-half pool of an id-sorted list), unless
    `-vote-roles` is set (default 0).
  - Electorates can be changed only by redrawing the whole topology (`baseSeed`).
  - Coordinators are uniform over all nodes, so non-replica coordinators occur at a share fixed by n − rf.
- **I7. Role-relative choices use uniform roles in some places and weights in others.** Probe kinds are uniform and
  hard-coded. Vote roles are uniform. Placement roles have named weights, and fault targets named weights without a
  CLI option.
- **I8. Fault targets are relative to the coordinator only.** RECIPIENT means a recipient of the coordinator's slot
  round. There is no target "a recipient of a recovery's round", "the common node of two quorums", or "a node that
  knows the decision".
- **I9. A crash stops a flow, not a node.** A crashed coordinator's node still answers BeginRecovery as a replica.
  So "the coordinator is not in Q" arises only from cuts (45% of recoveries whose coordinator is a replica) or from
  an independent node fault.
  This is defensible: a coordinator that stops is a process that lost its state, not a failed replica. But it
  should be a named choice (proposal 7).
- **I13. The fetch gate's default is a binary rule.** `disseminated` makes fetches impossible before dissemination,
  except in the tail "because nothing else could" (principle 2). `phase` is the parameterised form, but it is opt-in
  (A, R10).
- **I14. Some seeds have no mutation operator:** `adhocSeed`, `progressLogSeed` and `fetchSeed`. A3's adhoc flows
  (unplanned recoveries, fetches, polls) thus have genes that search cannot change one at a time.
- **I15. Adhoc flows are drawn with the class defaults** (`ADHOC_OPTIONS`), not with the run's options. They also get
  no probes, late replies or scatter. Making `shapeWeights` a CLI parameter would leave them unchanged.
- **I16. Late replies are one per slot, from a uniform early index.** They are not relative to roles (e.g. "the
  coordinator's reply", "the only common node's reply").
- **I17. The tail fires rules "because nothing else could".** These are: unscheduled deliveries, crashed-flow
  timeouts first, the 1/2 coin between benign actions and throttled releases, gated fetches, uniform local
  timeouts, and client notification. A3 made the tail small (A's Inventory), but these rules are not parameters.

---

## 2. Quorum audit

### 2.1 The relations the proofs and pseudocode rely on

Sources: `osdi26/recovery.tex` (l.15-38, 54, 92, 136), `proof.tex` (props `fast-cond-rec`, `cond-S`; Inv 8, 11, 13),
the pseudocode (`alg_recovery.tex`: rec-recok, cond:commit/accept/fast, wait), and C's enumeration (C-qi-1..6,
C-rec-*, C-rr-4a). n = |S|, f = max failures, e = |E_S| − fq_S.

| id | Relation (per shard unless noted) | Why it matters | C's case |
|---|---|---|---|
| Q1 | recovery Q against X's fast voters F at the minimum, |Q∩F| = |Q|+|F|−n: the recovery sees only |Q|−e votes for t0 | the fast-path suspicion rule (R l.94); the "pitfall" (recovery.tex l.54) | C-qi-1 |
| Q2 | the coordinator in Q∩F, or not | a privileged coordinator's own vote, its WP (R l.97-100, l.109) | C-qi-2, C-rec-4, C-rec-9 |
| Q3 | an elector or a non-elector in the intersection, or in Q | only electors count towards the fast condition; rejects are counted among electors | C-qi-3, C-rec-5b, C-rec-6c |
| Q4 | Q against a slow (Accept) quorum at a lower ballot in one node, and whether that node is in U (the maximum ballot) | slow-path safety (recovery.tex l.30-31) | C-qi-4, C-qi-4u |
| Q5 | two recoveries' quorums in one node (competing ballots); the promise and accept order there | Paxos-style ballot safety | C-qi-5 |
| Q6 | a superseding transaction's quorum against X's fast voters in one node, and the arrival order at that node | `prop:cond-S` item 2 (deps witness) | C-qi-6 |
| Q7 | Q straddling the decision frontier (some members know the commit, some do not) | R l.67-73 against l.75 (commit vs re-accept); phase trumps ballot | C-rec-1/2/3, C-rec-3c |
| Q8 | multi-shard: a decision reaching a quorum of one shard but not of another; Q straddling differently per shard | C-rr-4a's (2)-(3); the re-accept to complete a shard | C-rr-4a |
| Q9 | Q against another transaction's voters, and its coordinator in Q | superseding / WP rejects from Y (C-rec-6a/6b), waits (C-rr-4b) | C-qi-6, C-rec-6b |
| Q10 | an Invalidate's promise quorum against F (`isSafeToInvalidate`: some promised shard decisively rejects the fast path) | invalidation safety | — |
| Q11 | a fetch's sources against the decision frontier and the ballots they saw | Propagate's correctness (F-nap's general lesson) | — |
| Q12 | timing: a member of Q answered before it voted (the recovery overtook the PreAccept); votes after promises | the promise rule (C-np-6) | — |
| Q13 | two conflicting transactions' voters meeting in nodes that saw them in opposite orders | deps symmetry (each witnesses the other somewhere) | — |

### 2.2 What the director can express, and how often runs reach each relation

Checks: `QuorumAudit` (`bench/R-quorums/keys1.txt`: 4,000 control runs at the baseline; `keys2.txt`: the same with
`-keys 2`). About 450 runs/s, so each check took 1-3 CPU-minutes. Shares are of recoveries (4,942 with a quorum;
5,839 recovery flows, 18% of which never reached one), or of runs where stated. "Chance" is the hypergeometric
value for independent uniform sets of the observed sizes. For example, n = 5, |Q| = 3, |F| = 4 gives a minimum of 2
common nodes with probability 0.6.

| id | Expressible by a gene? | Reached (baseline) | Reading |
|---|---|---|---|
| Q1 | only via relations (off), on planned early parts | F a fast quorum but not everyone: excess 0 in 565, 1 in 460, 2+ in 6, "−" in 196 (12.5% of runs reach excess 0). F was everyone in 57% of recoveries (late parts are mostly delivered eventually) | **by chance, often**: 0.55 of the non-"−" cases, against 0.6 for independent sets. The minimum is the *typical* case at n = 5 |
| Q2 | coordinator as probe kind; pivot PARTNER_NODE (off) | at the minimum: coordinator among the common nodes 181 + 39, not among them 236 + 45. Of recoveries whose coordinator is a replica: coordinator in Q 38%, recovering itself 17%, not in Q 45% | by chance, often |
| Q3 | pivot ELECTOR/NON_ELECTOR (off); cuts ignore electors (I12) | at Q1's minimum (565): Q has a non-elector in 50 (9%), a non-elector among the common nodes in 37 (about 1% of runs); C-qi-3 overall is common (C's Request 9) | **uncommon** as a conjunction with Q1 (about 1% of runs) |
| Q4 | relations on the canonical C.ACCEPT–R1.FIRST edge (off) | ballot 0: excess 0 in 667 (14% of runs), 1 in 339; "−" (Q members accepted only after answering) 726. Ballot k: 81 / 156 | by chance, often |
| Q5 | R2.FIRST–R1.FIRST edge (off) | |Q1∩Q2| excess 0 in 252 (5.8% of runs), 1 in 543, 2+ in 268 | by chance (0.24, against 0.3 for 3-of-5 pairs) |
| Q6 | U.FIRST–C.FIRST edge (off); arrival order only through positions | conflicting voters at the minimum with **one** common node: 42 runs (1.0%); that node a coordinator 27, an elector 15, **a non-elector 0**. Common voters saw both orders in 29% of runs, one order in 19% | the single-node case is **rare**; single node and non-elector **never seen** in 4,000 runs (< 7.5e-4 at 95%) |
| Q7 | indirectly: the Commit slot's cut and fate, and the recovery's start position | 75% of recoveries begin before any decision is sent. Of those after: all know 526, **straddle 591**, none know 113 | by chance, often (straddling in 12% of recoveries) |
| Q8 | **not expressible** (I10): no per-shard cut or fate | `-keys 2`: decision at the end at a slow quorum in some shards but not others in **14 of 4,000 runs (0.35%)**; a recovery whose frontier differs by shard in 46 (1.1%). Impossible under `-keys 1` | **rare** with `-keys 2`, **never** at the benchmark's `-keys 1` |
| Q9 | pivot OTHER_COORDINATOR (off); probe kind OTHER_COORDINATOR | Y's coordinator in Q 1,558, not 1,158; Q against Y's voters (partial) excess 0 in 381, 1 in 471 | by chance, often |
| Q10 | not expressible (the promise quorum is Invalidate's FIRST cut; nothing ties it to F) | Invalidate Q against F (a fast quorum, not all): excess 0 in 81, 1 in 32; begun after a decision: straddles 42 | by chance; only 17% of runs have an invalidation with a quorum |
| Q11 | not expressible (I5): sources by the implementation, timing by the gate | CheckStatus after a decision: repliers all know 846, **none know 207**; before any decision: 299 | by chance; at the run level, not the node level |
| Q12 | only through positions (late PreAccept parts after the recovery) | "−" in 20-35% of recoveries by category | by chance, often |
| Q13 | only through positions | both orders at common voters: 29% of runs | by chance, often |

**Summary.**
1. With n = 5-7 and near-majority quorums, **every pairwise minimum-intersection relation (Q1, Q2, Q4, Q5, Q7, Q9,
   Q12, Q13) is reached often by chance**, at rates close to independent uniform draws. The generator does not need
   help to make two quorums meet in the fewest nodes.
2. What it rarely reaches are **conjunctions that add a role or a shard to a minimum**:
   - a single common node of two transactions' voters (Q6: 1% of runs), never a non-elector; a non-elector
     among the common nodes at Q1's minimum (Q3: about 1%);
   - a decision split by shard (Q8);
   - a fetch reading from an uninformed source after a recovery's ballot-less decision (Q11).

   These are the "explosion" the brief asks about. Each pairwise relation has a probability of 0.1-0.6. A route
   (6.3, 6.5) needs 3-8 of them, on the same nodes, at the right times.
3. The relations reached by chance are reached *independently* of each other. Nothing correlates "Q1 at the minimum"
   with "the common node is the one whose reply is late" or "the one Y's PreAccept reached first". Such
   correlations are what a vocabulary of interacting quorums should express.

### 2.3 Why the existing relations vocabulary is neutral

`-schedule-relations 0.5` (arm 2 of `keys1.txt`) leaves every enacted relation unchanged within noise. Examples:

| Relation | Default | Relations at 0.5 |
|---|---|---|
| Q1 excess 0 | 565 | 584 |
| Q5 excess 0 | 252 | 245 |
| conflicting voters, one common node | 42 | 54 |
| straddling | 591 | 581 |

Yet the planned overlaps are enacted as drawn. An Inventory with relations at 0.5 (400 runs) shows "excess MINIMAL
of 1: 0" in 34% of runs and "overlap MINIMAL 1" in 30%, against "dead rel" in 47.5%. The reasons, from the code:
- **Relations constrain planned early parts (footprints), not knowledge when a node replies.** X's PreAccept late
  part is usually delivered later (deliver 0.7, scatter), often before the recovery's replies, so F grows past the
  footprint. "F was everyone" in 57% of recoveries shows this.
- **Half the relations are dead:** they bind to a slot that never begins, or whose partner never begins.
- **The default modes are already the likely outcome:** MINIMAL agrees with chance (0.55-0.6) at n = 5, so even a
  perfect MINIMAL shifts the minimum share from about 0.6 to 1, at most 1.7x, and only in the runs where it binds.
- **What binds on hard routes is order and recipients jointly** (U R3). Relations fix one pair's set membership,
  but not the timing of the late parts that decide what the common node knows when it replies.

---

## 3. Proposals

Each is general (no fault is named or targeted). Ranked by expected value per cost. "FP" says whether it changes
the Fingerprints. **Every proposal is an option with a legacy value**, printed only when not legacy, and mapped by
`legacyScheduleArgs` when absent, as A has done for the fetch gate and placement. So old reproducers keep their
mechanics.

### 3.1 A vocabulary for interacting quorums: knowledge-relative cuts

The design keeps the space tractable by never naming node sets. A round's cut is described **relative to a few
reference sets evaluated when the round is cut**. The sets are read from the director's own rounds (`Parts`), as
the fetch gate and A's witnesses already are:

- **Reference sets** for the round's transaction X, and for its conflicting transaction Y (chosen as in
  `placeNode`):
  - `V(X)`: X's PreAccept voters so far;
  - `A(X)`: acceptors at the latest ballot so far;
  - `D(X)`: the nodes that know X's decision;
  - `P(X)`: the nodes that promised a recovery ballot of X;
  - `V(Y)`;
  - the same for each shard.
- **Distinguished nodes:** X's coordinator, Y's coordinator, the flow's own node, electors and non-electors.
- **Gene per slot** (a "composition", replacing the plain order seed when the option is on):
  - `ref`: one reference set, or none, which falls back to today's seeded order. Weights are a named parameter
    `compositionRefWeights`, defaulting to the canonical edges' sets: V(X) for a recovery's FIRST, A(X) for its
    ACCEPT, D(X) against a recovery or fetch, V(Y) for a PreAccept.
  - `excess`: 0 (the minimum the sizes allow), 1, or MAX. Weights `compositionExcessWeights`, e.g. 0.5/0.3/0.2. This
    is the excess the audit measures, so the gene and the measurement speak the same language.
  - `pivot`: the role of one common node, or of one non-common node for MAX. The roles are ANY, OWN_COORDINATOR,
    OTHER_COORDINATOR, ELECTOR, NON_ELECTOR, SELF. Weights `compositionPivotWeights`. The pivot is resolved by index
    within the role, as `placeNode` does, and is void and counted when the role is empty.
  - `hold`: whether the reference round's undelivered late parts to the cut's members outside the reference set
    are **held until this round's replies are in**. A per-relation chance, `compositionHoldChance`.

    This is the timing clause the old relations lacked (2.3): it keeps the relation true *when the members reply*.
    It is a priority constraint between two existing parts, so it adds no new mechanism. A "hold" that cannot be
    kept (e.g. the late part was already delivered) is void and counted.
- **Per shard:** for a multi-shard round, the gene applies per shard, with an optional per-shard `excess` or shape
  (`perShardChance`, proposal 3).
- **The space stays small.** One reference set, three excess values, about six pivot roles and a hold bit give at
  most 36 compositions per round, against the C(n, k) node sets times the orders of today's seeds. Compositions
  over k rounds multiply: 36^k, but each is a protocol-level statement ("the recovery met X's voters in the fewest
  nodes, the single common node was a non-elector, and X's remaining PreAccepts were held until it replied"). This
  is also the feature space the learned mixed sampling distribution (Track D) wants: message kind × phase × fate ×
  recipient role, quorum-overlap size.
- **Text:** a slot token `comp=<ref>:<excess>:<pivot>:<index>[:hold]`, parsed and mutated like `rel=`. Mutation
  operator COMPOSITION: redraw one slot's composition, or one field of it.
- **What it subsumes:** relations (MINIMAL = excess 0 with a pivot, DISJOINT = excess 0 without, MAXIMAL = MAX),
  selectors and stances (pivot roles), probe kinds (a pivot reached alone), A's placement roles (the same reference
  sets for the start node), and fetch sources (proposal 5).
- **Cost:** moderate. It touches `orderOf` and `relate` (a generalisation), plus a hold constraint in
  `decide0`'s pending order, the text form, one operator, and stats. Measure it as A did: Inventory for enactment,
  `QuorumAudit` for the enacted excess distribution, then the conjunction cases Q3, Q6 and Q8 (2.2) as the screening
  measure, against the default. FP: no while off.

### 3.2 The ranked list

| Rank | Proposal | Why (evidence) | Cost | FP / compatibility |
|---|---|---|---|---|
| 1 | **Key the within-part order** (I3). Order a part's enabled choices by a hash of the slot's seed (or the part's own key), the recipient and the direction, instead of `random.nextInt`. Requests in the cut order; replies by a keyed rank, or by `lateReply`/slow genes. The runtime stream then remains only for unscheduled and tail choices | 24.5% of recovery quorums and 12% of PreAccept quorums change with the director seed alone (reseed check). Mutations of order and recipients are diluted accordingly, and (my inference) this is part of why minimal schedules detect on only ~50% of director seeds (U's note). Cheap and general | small (`take`, plus a rank per part) | changes FP; option `-schedule-part-order keyed` (legacy `random`) |
| 2 | **Electorate-aware cuts** (I12): count the fast cut (and the recovery cut's electors) among electors, i.e. MINIMAL fast = fq electors (plus non-electors only beyond that, at random) | under `-electorates 0.7`, MINIMAL fast cuts include non-electors at random, so the fast boundary C-np-1b and C-rec-5b/6c are hit by chance. A non-elector among the common nodes at Q1's minimum occurs in about 1% of runs | small (`earlyOf`, `quorum`) | changes FP when on; option, legacy off |
| 3 | **Per-shard cuts and fates** (I10, Q8): with `perShardChance`, a multi-shard slot draws its shape per shard, and its late part's fate per shard (the scatter genes per shard) | Q8 occurs in 0.35% of runs under `-keys 2` and is impossible at `-keys 1`; C-rr-4a needs it. Pair with C's suggestion to keep `-keys 2` configs in the benchmark mix (a coordinator decision) | small-moderate (`SlotGenes` arrays, text, CUT/FATE) | no FP while 0 (drawn last) |
| 4 | **Knowledge-relative compositions** (3.1) | the only way to compose the rare role-and-minimum conjunctions (Q3, Q6) on purpose; a timing clause the relations lacked (2.3) | moderate | no FP while off |
| 5 | **Directed fetch sources** (I5, Q11): a Waiting fetch's CheckStatus target taken from a composition (e.g. `ref=D(X)`, excess 0 = an uninformed source; or "a node that never saw the latest ballot"), by delivering the request to the chosen replica first and failing or holding the others. Plus the per-(txn, node, phase) fetch draw as a keyed gene with a mutation (A's note: `fetchSeed` has none) | sources are the implementation's; F-nap's general lesson is that the source's knowledge decides propagation | moderate (a fetch's aux round gets a cut, like a slot) | no FP while off |
| 6 | **Decouple and expose the start node** (I1): give the default `replica` mode its own index gene (`place=REPLICA:<i>`, drawn last), so RECIPIENTS no longer moves it and a mutation can move it alone; or make `role` the default after R10 (A's regeneration sketch) | U: start nodes cost 0.1-0.7 per route; today they move only as a side effect of RECIPIENTS | small | the gene alone: no FP if drawn last and resolved identically (hash of the new index); as default: new FP |
| 7 | **Crash as a named choice of node behaviour** (I9): a per-crash `crashNodeChance` (default 0, legacy): the crashed flow's node is also isolated until healed (a crash-stop of the node), so "the coordinator not in Q" is a deliberate event rather than only a cut | the coordinator is in Q in 55% of recoveries (17% recovering itself) and not in 45%, by cuts alone; a privileged coordinator's own vote/WP (Q2) depends on it | small (a FaultGenes at the crash) | no FP while 0 |
| 8 | **Move coordinators, votes and electorates into keyed, role-relative genes of the schedule director** (I6): coordinator role (a replica / a non-replica / Y's coordinator / another node) by weights; vote placement by role (the existing `resolveByRole`, with named weights) without the low-id bias; the electorate as a per-shard gene (size relative to the minimum, members by index), mutable alone | today these come from Scenario's genome, depend on Scenario-only genes and are id-biased; the user's "every probability a named parameter" needs them | moderate (Genome and Scenario; outside the schedule package, so coordinate with the coordinator) | FP changes when on; legacy keeps Genome's draws |
| 9 | **Slow replies keyed by round and recipient** (I4), not message id: `mix(slowSeed, flow label, round key, recipient)`, with an optional role weighting (`slowRoleWeights`: coordinator / other coordinator / elector / other) | stability under mutation; slow replies are on in every run (density 1/32-1/2) | small | changes FP when on; option |
| 10 | **Named parameters and mutations for the remaining constants** (1.2): probe kinds, fault internals, relation internals, tail coin, `SCATTER`, the vote internals, mutation internals; plus CLI options for the `Schedule.Options` fields that have none (crash and recovery chances, `shapeWeights`, `lateFateWeights`, `targetWeights`, `healChance`, `maxFaults`, `fastQuorumChance`); and mutation operators for `adhocSeed`/`fetchSeed`/`progressLogSeed` draws (I14), per adhoc flow or per draw, not the seed | the user's aim (profiles trainable later). Each constant keeps its value as the default, so draws are unchanged | small but broad | **no FP** if each default equals today's constant and the draw code is unchanged (as A did for `fastQuorumChance` 0.5) |
| 11 | **Adhoc flows drawn with the run's options** (I15), not `new Schedule.Options()`; and per-slot features (probes, late replies, scatter) for them, drawn from their own stream | consistency; matters once 10 exposes shape weights | small | changes FP if on; option |
| 12 | **Tail choices as parameters** (I17): the benign-vs-throttled coin as `tailReleaseChance`; unscheduled and local-timeout picks keyed by message key | principle 2; the tail is small after A3, so the value is low | small | changes FP if on |

**Constants that become parameters** (proposal 10, defaults unchanged):
- `probeKindWeights` (uniform 1/1/1; FIRST 0.5 with relations);
- `faultLateChance` 0.5, `faultRecoveryWeights` 1/1, `faultCountWeights` (uniform 1..max);
- `relationDrawChance` 0.5, `relationOwnChance`/`relationOtherChance` 0.7, `relationPartnerFirstChance` 0.5,
  `relationModeSpread` 1 (the 2^U[−1, 1] spread);
- `selectorFlowChance` 0.7, `selectorAvoidChance` 0.5;
- `scatterParts` 6, `maxRepeats` 8, `maxProgressLogRuns` 4;
- `tailReleaseChance` 0.5;
- the vote internals (`voteCoordinatorChance` 0.7, count thresholds 0.45/0.8, `votePool` half);
- the electorate size distribution (uniform);
- the mutation internals (removal 0.3/0.4, replace 0.5, extra operations 0.3 × U{0..2}).

Position kernels (sorted uniform chains, uniform late parts) are distributions: name them (e.g. `latePositionModel
UNIFORM`) but do not change them without measurement. PCT-like and window models were negative (6.4).

**Compatibility.** Proposals 3-7 and 10 are behaviour-preserving while off, or at their legacy values: each draws
last and only when enabled, as section 4's convention requires. Proposals 1, 2, 9 and 11 change behaviour when on,
and need new Fingerprint baselines if made defaults. `KnownDetections`' schedule entries and `bench/minimal` then
replay through `legacyScheduleArgs`, as A's fetch gate and placement do. For proposal 1 a legacy line `partOrder
RANDOM` is implied by its absence.

**What I would not do.** I would not re-weight the pairwise relations: they are already reached at chance-level
rates of 0.1-0.6 (2.2), and 6.2 found that re-weighting existing choices did not pay. Nor would I steer towards any
case that a known fault needs. The value is in (a) making quorum membership keyed (1), (b) adding the dimensions
the generator cannot express, namely electors, per-shard decisions, fetch sources and timing (2, 3, 4, 5), and (c)
naming every distribution (10), so that a profile can be learned from interventions later (Track D).

---

## 4. Results

| Check | Commit | Bench | CPU | Finding |
|---|---|---|---|---|
| QuorumAudit, baseline and relations 0.5, 4,000 runs each | `4dd4dafe` | `bench/R-quorums/keys1.txt` | ~3 min | 2.2-2.3: pairwise minima are reached at chance rates; relations do not change the enacted relations |
| QuorumAudit `-keys 2`, 4,000 runs | `4dd4dafe` | `keys2.txt` | ~2 min | Q8: a split decision in 0.35% of runs; a recovery with a per-shard mixed frontier in 1.1% |
| QuorumAudit `-reseed true`, 2,000 genomes x 2 director seeds | `4dd4dafe` | `reseed.txt` | ~2 min | I3: 24.5% of recovery quorums and 12% of PreAccept quorums are decided by the runtime stream |
| Inventory, relations 0.5, 400 runs | — | (console) | <1 min | relations enacted on planned parts (excess 0 in 34% of runs), dead in 47.5% |
| QuorumAudit with branch events, control keys 1, 1,500 runs | `b970dde6` | `bench/R-suspect/keys1-branches.txt` | ~2 min | by deliveries: unknown 1,427 of 1,717 recoveries (467 at SUSPECT_FAST); the protocol: REJECT_INFERRED 319, SUPERSEDING 22, PROPOSE_TXNID 381, **INFERRED_FAST_PATH 0** (confirmation never reached) |
| Fingerprint | `b970dde6` | — | ~1 min | identical (Scenario `0eb4d766afcbc06c`, schedule `d910738ed5a038d7` actions `2d5816322f4187ac`) |
| Fingerprint | `4dd4dafe` | — | ~1 min | identical (Scenario `0eb4d766afcbc06c`, schedule `a6980a651f7854fd`) |

Negative and null results, stated plainly:
- The relations vocabulary (P21), at the setting tested, does not change the enacted quorum relations at all (2.3).
- Minimum intersections are not rare at n = 5-7. So the old framing, "make quorums minimal", is not where the
  generator falls short.

**Caveats.**
- The audit's Q is "the replies heard no later than the next round". A recovery that waits (RecoverAwait) may
  decide later, with the same Q.
- F counts every PreAccept reply, not only t0 votes: injected BUMP/REJECT votes are counted as voters. Q1's
  "fast-quorum-sized" test uses elector counts, but not vote values.
- A CheckStatus has one replier per round, so Q11 is per round, not per fetch.
- The control config was used throughout (no fault active), as for `Inventory`. Per-fault conditions are not
  measured here (section 5).

## 5. Requests (to the coordinator)
- None blocking. Optional, for whoever implements proposals 1-4 (Track A):
  - re-run `QuorumAudit` (baseline, `-keys 2`, `-reseed true`) at the implementing commit, against
    `bench/R-quorums/*.txt`. About 6 CPU-minutes. Command lines as in section 4; arms via `-arms "<opts>|<opts>"`.
  - The adoption measure for proposal 4 should be the conjunction rates of Q3/Q6/Q8 per CPU-hour, plus the usual
    rule (Contrast links, controls, quick configs).

## 6. Open questions
- Should the benchmark mix include `-keys 2` configurations? (C's suggestion; Q8 needs it. A coordinator or user
  decision, as it changes what is measured.)
- Proposal 7 (a crash isolating its node): is a coordinator that stops but keeps answering as a replica the
  intended model of "crash"? I read it as "the coordination dies, the replica survives", which is valid, but then
  crash-stop of the node should be a separate, named choice.
- Proposal 8 moves configuration out of Scenario's genome. Does the user want the schedule director's genome to
  become self-contained (Scenario frozen as a baseline), or is shared configuration acceptable?
