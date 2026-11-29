# Track R2: the simplification review (concepts, overlaps, proposals, capability gaps, vocabulary)

Branch `track-R2` (worktree `wt-R`, from `directed-burntest` `7d3f752e`). The task (the coordinator, 2026-11-26 10:55):
now that levels is the only engine and the positions model is retired, look again at the code as it stands and at
our vocabulary, and say what can be simplified or merged without loss of capability. Proposals only; Track A
implements accepted ones. My earlier rounds are in `R-review.md` (participant selection, quorums) and
`R-interleaving.md` (the interleaving model's design and reviews).

## Status

- **2026-11-26 11:10, done (checkpoint).** The document below is complete: concept map (section 1), ranked
  proposals (2), capability gaps (3), vocabulary pass (4). One measurement-only tool, `OperatorEffect`, committed
  with Fingerprints identical (Scenario `3b97ed3b913d544d`, schedule `d9e28cb711a0ebee`, known-schedule
  `e4a9279f40bf810d`, features `0eea5778dbb63be2`). The tool is a new class that nothing else calls, so I ran
  only Fingerprint, not the five tests.
- **2026-11-26 (second task, done):** design notes for G3 (slow levels), G6 (timeouts in round events), G1 (reply
  fates) and G5 (Y_COORD cut head) in `R-gaps.md`: off by default, keyed, restorable, with glossary entries,
  FeatureCoverage claims and screens whose pass marks are fixed in advance. Documents only.
- **2026-11-26 (third task, done):** G6 decided after A's screen: scope widened to messages lost to isolation, the
  failed mark restated as in-scope tail timeouts, a three-arm screen with verdicts fixed in advance (`R-gaps.md` 6).
  Merged `directed-burntest` (`5a3326de`) first.
- Next (if resumed): answer A's or the user's questions on the proposals and designs.

## Decisions

- "Stream-preserving" below means: the four Fingerprint lines identical, except that the `features` line may change
  by *removing* an item whose feature goes (as A's step 4 changed only `features-meta`). "Stream-changing" means a
  default line changes; those are batched into the one re-baselining (with A's inert genes), after which U and E
  re-verify the held-out material.
- I measured "does this gene act?" by behaviour, not by the stream: FeatureCoverage's perturbation claims hold for
  any field whose draw shifts the schedule's random stream, so a claim does not show that the engine reads the field
  (section 0). For the mutation operators I wrote `OperatorEffect` (below).
- Held-out integrity: I read no UNSEEN or heldout material, no `H2_*` sites, and filtered fault lines out of every
  code print (`grep -v -i 'faults\.\|activatedIf\|h2_'`). No sightings.

---

## 0. Evidence used (new in this session)

**`OperatorEffect`** (`accord-core/src/test/java/accord/test/impl/directed/OperatorEffect.java`, measurement only).
For random genomes at the defaults (Fingerprint's NARROW options, `control`), it applies each mutation operator once
(with repair, as `Genome.mutateSchedule` does) and counts children whose behaviour (decisions, action hash, features,
states, outcome: `FeatureCoverage.behaviour`) differs from the parent's; then whole `mutateSchedule` calls. 30 genomes x
3 tries, ~10 s per keys setting. Output `bench/R-simplify/opeffect-k1.txt`, `opeffect-k2.txt` (applied / changed):

| operator (weight) | keys 1 | keys 2 | | operator (weight) | keys 1 | keys 2 |
|---|---|---|---|---|---|---|
| MOVE (4) | 89 / **0** | 89 / **0** | | RECOVERY (1) | 90 / 90 | 90 / 90 |
| SWAP (3) | 83 / **0** | 83 / **0** | | WAITING (0.5) | 90 / 38 | 90 / 45 |
| REVERSE (1) | 90 / **0** | 90 / **0** | | REDRAW_FLOW (0.5) | 90 / 38 | 90 / 37 |
| ORDER_FLOW (1) | 90 / **0** | 90 / **0** | | RECOVERY_START (0.5) | 72 / 39 | 72 / 39 |
| ORDER_ALL (0.5) | 90 / **0** | 90 / 1 | | PLACEMENT (0.5) | 72 / 30 | 72 / 33 |
| RECIPIENTS (2) | 90 / **0** | 90 / **0** | | CRASH_NODE (0.5) | 63 / 13 | 63 / 13 |
| CUT (2) | 90 / **0** | 90 / **0** | | COORDINATOR (0.5) | 90 / 78 | 90 / 78 |
| FATE (1) | 90 / **0** | 90 / **0** | | VOTES (0.5) | 90 / 66 | 90 / 60 |
| LATE_REPLY (1) | 90 / **0** | 90 / **0** | | ELECTORATE (0.5) | 90 / 6 | 90 / 3 |
| PROBE (1) | 90 / **0** | 90 / **0** | | CRASH (1) | 90 / 50 | 90 / 48 |
| SLOW (0.5) | 90 / **0** | 90 / **0** | | FAULT (1) | 90 / 48 | 90 / 57 |
| SCATTER (1) | 90 / **0** | 90 / **0** | | LOCAL_TIMEOUT (0.5) | 90 / 12 | 90 / 14 |
| MAYBE_RECOVER (0.5) | 72 / **0** | 72 / **0** | | LV_ROUND (3) | 90 / 36 | 90 / 43 |
| ADHOC_FLOW (0.5) | 90 / **0** | 90 / **0** | | LV_ANCHOR (1) | 84 / 25 | 84 / 27 |
| FETCH_DRAW (0.5) | 90 / **0** | 90 / **0** | | LV_SUSPECT (0.5) | 72 / 48 | 72 / 54 |
| START_NODE (0.5) | 72 / **0** | 72 / **0** | | LV_LEVEL (1) | 90 / 7 | 90 / 15 |
| PER_SHARD (0.5) | 90 / **0** | 90 / **0** | | LV_CRASH (0.5) | 63 / 22 | 63 / 21 |
| **`mutateSchedule`** | **90 / 19** | **90 / 22** | | (PROGRESS_LOG_DRAW, COMPOSITION, SOURCE_DRAW: off at the defaults) | | |

Findings:
- **About 79% of guided search's schedule mutations give a child that behaves exactly as its parent** (19/90 and
  22/90 differ). 17 enabled operators never change behaviour; they carry 20.5 of the 34 units of operator weight
  (60%). From the per-operator rates, zero-weighting them would raise the share of children that differ from about
  21% to about 45% (an estimate; a check would need the weights changed). This costs every guided-search CPU-second
  (FaultBench's guided mode, GoExplore-style returns, `-nearby` reproducer search) and is invisible in detection
  benchmarks, which mostly run random genomes.
- **Beyond A's inert list:** MAYBE_RECOVER (the per-flow `maybeRecover` gene is overridden by the role-placed entry
  draw), START_NODE (`startIndex`, overridden by the placement index), ADHOC_FLOW (adhoc flows' genes: the levels
  engine keys their rounds by label and reads none of their slot genes), FETCH_DRAW (salts of the tail's fetch gate),
  PER_SHARD (slot-level per-shard shapes: levels draws its per-shard genes by key in `RoundEngine.perShard`, and
  `LV_ROUND` edits those).
- **A counter-finding: local timeouts are live under levels.** Inventory (300 control runs, keys 1,
  `bench/R-simplify/inv-k1-300.sum`) shows `did: local timeout` (the "schedule local timeout" decision) in 59% of runs,
  1.6 per run, and LOCAL_TIMEOUT changes behaviour in 13-16% of children. They fire as soon as the coordinator's
  LocalExecute registers its timeout (the yield in `ScheduleDirector.shouldYieldOnTimeout`, fired in `prelude`).
  A's INERT list and PLAN section 2 name them inert: the listing should be corrected.
- **Slow replies are never enacted.** `slow planned` 86 per run; no SLOW decision is ever taken (the levels engine
  never reads `slowOf`/`slowReplyOf`, and the tail's `BenignDirector.unstall` never marks a reply slow).
- **The tail decides about 50 actions per run from the director's positional stream:** `tail PROGRESS_LOG` 32.8,
  `tail AWAITING_REPLY` 16.7 per run, via `BenignDirector.unstall(random)`. `tailKeyed` keys only `tailPick`
  (throttled and unscheduled picks, 37 per run). This breaks principle 4 for timeouts and progress-log runs, which are
  protocol-relevant (a timeout is how a DROP fate takes effect).
- **Round modes:** 68% of round events are QUIET (165.7 of ~244 per run), mostly aux rounds (`kindActivity` 0.15).

---

## 1. Concept map (the code at `7d3f752e`)

Columns: where it lives; how it is drawn (K = keyed draw `mix(levelsSeed, key)`, S = the schedule's random stream at
generation, D = the director's positional stream at run time, rule = deterministic); status under levels (live, inert,
stream-only). Overlaps are numbered O1-O14 and listed after the tables.

### 1.1 Run structure and the genome

| concept | where | drawn | status, notes |
|---|---|---|---|
| run, genome, lineage | `Genome`, `DirectedBurn` | seeds | live |
| configuration (rf, nodes, shards, coordinator roles, votes, electorates) | `ScheduleConfig` (`config SCHEDULE`), `Genome.PlanGenes` | S (ScheduleConfig keyed by its own seeds) | live; votes have their own role enum (`VoteRole`, O4) |
| flow (COORD, REC*k*, WAITING; adhoc) | `Flow`, `Parts`, `Schedule.FlowGenes`, `ScheduleDirector.SFlow` | S | live: type, op, crash point, placement, entry, Invalidate's shard. **Inert:** start position, slot lines (positions, shapes, fates, orders, probes, late replies, scatter, per-slot shards), `startIx`, `via`/`maybeRecover` when role-placed, adhoc flows' genes |
| slot (FIRST/ACCEPT/COMMIT/APPLY) | `Schedule.Slot`, `SlotGenes`, `ScheduleDirector.slotOf/bind` | S | only the crash point's round index and node faults' `slot` read it; `binding` maps the index to rounds (ORDER default; KIND kept) |
| part (START, CRASH, NODE_FAULT, NODE_HEAL, ... 14 kinds) | `ScheduleDirector.Part`, `PartKind` | S (positions) | START/CRASH/FAULT/HEAL objects survive as holders; their *positions* are read only by the heal delay (`heal.priority()` -> 1 + u x `HEAL_EVENTS` round events). EARLY, LATE, PROBE, WAVE, LATE_REPLY, SLOW, SLOW_REPLY, AUX, TIMEOUT are positions residue |
| round, round key (`T0.COORD/PA#0`) | `Round`, `Parts`, `RoundEngine.keyOf` | rule | live; kinds: `Levels.RoundKind` PRE_ACCEPT/ACCEPT/DECISION/APPLY/BEGIN/AUX, abbreviated PA/AC/**CM**/AP/**BR** (O12) |
| round genes (cut, fraction, cut seed, fate, order seed, mode, mode seed, reply, shards, `cu.` overrides) | `Schedule.RoundGenes`, `drawnRoundGenes` | K (`u+1..u+9`), explicit `round` lines override | live |
| run profiles (PreAccept first-cut profile; coordinator anchor profile) | `Schedule.preAcceptCutProfile`, `anchors` line | K | live (defaults 4); a second metarandomisation mechanism beside Meta (O9) |
| Meta (swarm over run-structure chances) | `Meta` | S | off; 6 of its 17 features act only on inert genes (PROBES, LATE_REPLIES, SCATTER, SHAPES, FAST_QUORUM, SLOW); LOCAL_TIMEOUTS is live |
| schedule text | `Schedule.toText/parse` | n/a | run-level lines (`delivery`, `replies`, `perShard`, `levelsCuts`, `levelsEvents`, `levelsCrash`, `levelsCrashDead`, `levelsWitness`, `anchors`, ...) + flow lines + **slot lines, nearly all inert** (an example run's text is ~80% inert slot lines) |
| reproducer line | `ScenarioOptions.toArgs` | n/a | always prints ~25 schedule options whose legacy mapping is gone (bind, starts, start-at, crash-ends-coordination, seeded-mutations, tail-keyed, start-gene, crash-node, electorate-cuts, per-shard, adhoc-options, slow-key, config, delivery, slow, scatter, cross-recoveries, ...) (O13) |
| defaults | `Schedule.Options` field defaults **and** `ScenarioOptions` (DEFAULT_* constants, ~40 copied fields) **and** `Options.levelsDefaults(generation)` | n/a | three places; field defaults are often the legacy values (`binding KIND`, `starts PROGRESS_LOG`, `startAt REPLICA`, `faultChance 0`, `slowKey MESSAGE`, ...), so `new Options()` (LevelsTest, ADHOC_OPTIONS, Meta, the text parser's defaults, fault/fetch anchor fallbacks) differs from a run's options (O13) |

### 1.2 One round event (the interleaving model)

| concept | where | drawn | status, notes |
|---|---|---|---|
| event queue, keyed event order | `RoundEngine.enqueue` | K (`^0xE7E7`) | live |
| cut level (ONE, QUORUM_1, QUORUM, FAST, ALL, RANDOM, NONE) | `RoundEngine.cutOf`, `Schedule.CutLevel` | K, weights `cutLevelWeights` / `preAcceptCutWeights` (profiled) | live; one of five level enums (O1) |
| cut heads (ANY, ELECTOR, NON_ELECTOR, X_COORD, P_COORD, WITNESS, !WITNESS) | `RoundEngine.cutHead`, `Roles` | K | live; role list of its own (O4) |
| recovery Y heads (2 roles on Y's state) | `RoundEngine.recoveryYHead` | K | live; another role list (O4) |
| suspect cut (FALSE_SUSPECT, SUSPECT, ABOVE, EXCLUDE, CONFIRM) | `RoundEngine.suspectCut`, `Levels.Suspect` | K | live; a level family of its own (O1) |
| fate of the rest (DELIVER pending / DROP / FAIL) | `RoundEngine.fateOf`, `Schedule.Fate` | K, `lateFateWeights` (named after positions' late parts; the schedule field is `levelFateWeights`) | live (O5, O12) |
| mode (QUIET, LOCAL, REMOTE, FULL, DRAIN) | `RoundEngine.open` | K: active by `kindActivity[kind]`, then `modeWeights` | live; QUIET reachable two ways (O2); LOCAL/REMOTE are opaque names (section 4) |
| composition (P-first / S-first), inside levels | `RoundEngine.compose`, `Levels.Inside` | K per (S, P, shard) | live (O1) |
| catch-up (top-up of P's reach), reach levels, before/with | `RoundEngine.catchUp`, `Levels.Reach` | K per (S, P, shard); `catchUp{PreAccept,Accept,Decision,Aux}`, `placeBeforeChance` | live (O1) |
| catch-up heads (ANY, X_COORD, Y_COORD) | `RoundEngine.catchUpHead` | K | live (O4) |
| superseded remainders (NONE / DROP / ALL) | `RoundEngine.superseded` | K, `supersededWeights` (3 x 3) | live; NONE = "stay pending", DROP = a fate, ALL = a catch-up level ALL (O5) |
| reply levels (IMMEDIATE / LEVELLED; NONE..ALL) and reply catch-up | `RoundEngine.shouldHear`, `replyCatchUp`, `Levels.Reply` | K | live (O1) |
| pair timestamps (HIGHER/LOWER/NATURAL), TxnId skew | `RoundEngine.pairTimestamps`, `TxnIdSkew` | K | off (chance 0, null) |
| window (decided, enacted one per decision) | `RoundEngine.open`, `redecide` step 2 | order seed (K) | live |
| per-shard genes | `RoundEngine.perShard`, `RoundGenes.shards` | K with `perShardChance`, `shardGenes` | live (the slot-level `shards=` in slot lines is inert, and so is operator PER_SHARD) |
| unrounded messages | `redecide` step 3 | rule | live |

### 1.3 Starts and anchors

| concept | where | drawn | status, notes |
|---|---|---|---|
| anchors: coordinator (7 entries), recovery (11), other-transaction recovery (3), fetch phase (4), node fault (= recovery's 11) | `RoundEngine.COORD_ANCHORS`, `REC_ANCHORS`, `OTHER_ANCHORS`, `fetchAnchor`, `faultAnchor` | K | live; **five anchor tables** with their own encodings (Object[] rows); fault anchors reuse `recoveryAnchorWeights`; OTHER_ANCHORS is a hard-coded uniform draw; fetch anchors read `fetchChances` as weights (O3, O6, O7) |
| anchor scope (all / any shard), unrelated, other | `anchorAllChance`, `anchorUnrelatedChance`, `anchorOtherChance` | K | live |
| direct starts: placement role (OTHER_COORDINATOR, BOTH, X_ONLY, Y_ONLY, NEITHER) and index | `ScheduleDirector.placeNode`, `Schedule.Placement` | S | live; another role list (O4) |
| entry point (RECOVER, PREPARE, INVALIDATE, MAYBE_RECOVER) by start-node knowledge | `directStart`, `entryWitness/entryUnseen/entryNeither`, `Schedule.Entry` | S (`entryDraw` quantile) | live; the WITNESS row is built from three chances (`maybeRecoverChance`, `directRecoverChance`, `directInvalidateChance`) whose per-flow genes (`maybeRecover`, `via`) are drawn and then overridden (O8) |
| Invalidate's shard | `invalidateScope`, `invalidateHomeWeight` | S | live |
| start roles (ANY, COORDINATOR, OTHER_COORDINATOR, SAW_FIRST, NOT_SAW_FIRST), `startAt` REPLICA/WITNESS, start gene | `Schedule.StartRole`, `StartAt`, `startIndex` | S / explicit | legacy alternatives; at the defaults the start gene is inert (START_NODE 0/72) (O4, section 4) |
| Waiting fetches; fetch gate (PHASE / DISSEMINATED / NONE) | `RoundEngine.fetchStart`, `ScheduleDirector.isFetchGated` | K (planned), S/salts (gate) | live; `fetchChances` means chances in the gate and weights at the anchor (O7) |
| sources (TopologySorter) | `Sources` | K | opt-in (SORTER); own role lists (FETCH 5, READ 4, AWAIT 3) (O4) |

### 1.4 Failures

| concept | where | drawn | status, notes |
|---|---|---|---|
| crash point (after round k) and crash reply level (NONE..ALL); dead crashes at the last round | `RoundEngine.crashBefore`, `crashLevel`, `fireDeadCrashes`; `FlowGenes.crashAfter` | S (point), K (level) | live; the crash *position* is inert. The crash level is an anchor on the flow's own round's replies, in another encoding (O3) |
| crash takes the node down; heal | `crashNodeChance`, `crashHeal` | S | live |
| node faults (ANY, COORDINATOR, RECIPIENT, RECOVERER, NODE) at an anchor; heal after events | `RoundEngine.faultsAndHeals`, `resolveLevels` | S (target, index, slot, late), K (anchor) | live; the heal delay derives from a positions *position*; `slot`/`late` are positions vocabulary read by RECIPIENT resolution (O6) |
| local timeouts (LocalExecute) | `ScheduleDirector.shouldYieldOnTimeout`, `prelude` | S | **live** (1.6 per run), fired at registration |
| slow replies | `ScheduleDirector.considerSlow` | S + slow seed | **never enacted** (counted only) |
| DROP timeouts, crashed and lost timeouts | `ScheduleDirector.tail` | D (`BenignDirector.unstall`) | live, unkeyed, only at quiescence (G6) |

### 1.5 Liveness

| concept | where | drawn | status |
|---|---|---|---|
| releases (anchor, waiter, unawaited), drain | `RoundEngine.redecide` step 6 | rule (oldest first) | live |
| anchor fallbacks (early, quiescence) | `RoundEngine.never`, `redecide` | rule | live |
| the tail (clients told or lost, clock, crashed/lost timeouts, benign unstall, throttled releases, local timeouts) | `ScheduleDirector.tail` | D, `tailActionChance`, `tailKeyed` | live; glossary title still "positions' prelude and tail" |
| throttling of repeated rounds (`MAX_REPEATS`) | `redecide` step 1 | rule | live |
| the `anchors=false` skeleton path (step 5) | `redecide` | rule | legacy alternative (feature item `no-anchors`) |

### 1.6 Search and measurement

| concept | where | status |
|---|---|---|
| mutation operators (37) and crossover, repair | `Mutations` | 17 enabled operators inert (section 0) |
| seeded mutations (salts) | `Schedule.salts` | ADHOC_FLOW and FETCH_DRAW salts inert |
| Minimisation, Relaxation (levels only) | `Minimisation`, `Relaxation` | live |
| FeatureCoverage (claims by perturbation) | `FeatureCoverage` | sound for "the stream depends on it", not for "the engine reads it" (section 0) |
| Inventory, QuorumAudit, TimelineStats, Tracer | | live |

### 1.7 Overlaps and near-duplicates

- **O1. Five level enums for one ladder.** `Schedule.CutLevel` {ONE, QUORUM_1, QUORUM, FAST, ALL, RANDOM, NONE},
  `Levels.Reach` {NONE, ONE, QUORUM_1, QUORUM, SUSPECT_FAST, FAST, ALL}, `Levels.Inside` {NONE, ONE, SUSPECT_FAST,
  EXCLUDE, CONFIRM, ABOVE, QUORUM_1, ALL}, `Levels.Reply` {NONE, ONE, QUORUM_1, QUORUM, FAST, ALL}, `Levels.Suspect`
  {FALSE_SUSPECT, SUSPECT, ABOVE, EXCLUDE, CONFIRM}. Same names, different orders (NONE first or last; QUORUM_1
  before or after SUSPECT_FAST), so every weight vector's meaning depends on which enum it indexes. They are one
  ladder of protocol thresholds (R-interleaving 2) plus two non-threshold values (RANDOM for cuts; the suspect
  variants, which are inference levels of a recovery quorum).
- **O2. QUIET twice.** P(QUIET | kind) = 1 - a_kind + a_kind x 0.15 (`kindActivity`, `modeWeights[QUIET]`): two
  parameters for one probability; tuning either moves the other's meaning.
- **O3. Anchors in five tables, plus crashes and heals as anchors in disguise.** All are "an event once round R of
  flow F has reached level L on side s (sent, delivered, replied, ended)". The crash reply level is exactly an anchor
  on the flow's own round k on the reply side; the heal delay is "after n round events", a counted anchor.
- **O4. About eleven role vocabularies** for "which node": cut heads (7), catch-up heads (3), recovery Y heads (2),
  placement (5), node-fault targets (5), vote roles (5), coordinator roles (3), source roles (5+4+3), start roles (5,
  legacy), probe kinds (`ReplicaKind` 3, inert), pivot roles (5, inert). R-interleaving 3 proposed one vocabulary;
  `Roles` has the predicates, but each use still has a positional weight vector over its own list, and the same
  role has different names (X_COORD / COORDINATOR / OWN_COORDINATOR; Y_COORD / OTHER_COORDINATOR / P_COORD; WITNESS
  / X_ONLY / SAW_FIRST).
- **O5. "What becomes of a pending message" in three places.** The round's fate (DELIVER/DROP/FAIL), superseded
  remainders (NONE/DROP/ALL), and node isolation (fail/drop). NONE = DELIVER-later, ALL = a catch-up at ALL.
- **O6. Node-fault anchors reuse `recoveryAnchorWeights`**, so tuning recovery starts moves fault timing; fault
  `slot`/`late` and the heal position are positions genes.
- **O7. `fetchChances` has two meanings:** per-(txn, node, phase) chances in the tail's fetch gate, and phase weights
  of a planned fetch's anchor.
- **O8. Entry point drawn twice.** `maybeRecover` and `via` per flow (from three chances) and `entryDraw` with the
  knowledge-indexed distributions, whose WITNESS row is built from the same three chances. Role placement overrides
  the first, so it is drawn and never read.
- **O9. Two metarandomisation mechanisms.** Run profiles (on: PreAccept first cuts, coordinator anchors) and Meta
  (off: run-structure chances, partly on inert genes). Each covers what the other does not (parameters.md).
- **O10. Two crash vocabularies.** `coordinatorCrashChance`, `firstRecoveryCrashChance`, `secondRecoveryChance`,
  `competingRecoveryChance`, `crossRecoveryChance`/`Common` plan flows; the crash point is "slot k"; the crash level
  is a reply level. Fine as concepts, but "slot" survives only here.
- **O11. Slow replies: four parameters, no effect** (`slowChance`, `minSlow`, `maxSlow`, `slowKey`, plus
  `Schedule.slow`, `slowSeed`).
- **O12. Names that differ** between code, glossary, text and protocol: DECISION vs `CM`; BEGIN vs `BR` (paper:
  Recover); `lateFateWeights` vs `levelFateWeights` vs "fate"; "levels", "interleaving model", `RoundEngine`,
  `Delivery.LEVELS` for one engine; `Parts` (a classifier of flows and rounds, named after positions' parts).
- **O13. Defaults in three places, and reproducers that print ~25 options** for a legacy mapping that no longer exists.
- **O14. Legacy alternatives without reproducers:** `anchors=false`, `starts PROGRESS_LOG`, `fetchGate NONE/DISSEMINATED`,
  `startAt REPLICA/WITNESS`, `invalidateScope ROUTE`, `config SCENARIO`, `binding KIND`, `tailKeyed/startGene/
  seededMutations false`, `slowKey MESSAGE`, `adhocOptions DEFAULT`, `electorateCuts false`, proposal 4's
  compositions (`compositionChance`, `comp*`, `PivotRole`, operator COMPOSITION). Positions reproducers are retired,
  and no levels reproducer records these values (levels became selectable after their defaults flipped), so they serve
  only as switchable alternatives; FeatureCoverage claims them through 8 feature items.

---

## 2. Proposals, ranked by value and cost

Each: what is merged or removed; why capability is kept (and which fingerprint shows it); stream class. "Value" is my
judgement of what it buys the search or the reader; "cost" is implementation effort and risk.

| # | proposal | value | cost | stream |
|---|---|---|---|---|
| P1 | levels-native genome: drop inert slot genes and inert operators | **high** | medium | changing (the batch) |
| P2 | keyed tail: `BenignDirector.unstall` picks keyed | high | low | changing (the batch) |
| P3 | correct the inert list; FeatureCoverage gains a behaviour check | high (honesty of claims) | low | preserving (measurement) |
| P4 | one level ladder | medium | medium | preserving |
| P5 | one role vocabulary, named weights | medium | medium | preserving |
| P6 | one anchor vocabulary (starts, crashes, faults, heals, fetches) | medium | medium | preserving (with defaults equal); the heal delay part changing |
| P7 | one place for defaults; reproducers print a generation + non-defaults | medium | medium | preserving with care |
| P8 | retire legacy alternatives without reproducers (O14) | medium | low | preserving (features items removed) |
| P9 | small merges: QUIET once; entry once; `fetchChances` split; fault anchor weights; OTHER_ANCHORS named | low-medium | low | O2/O8 changing, the rest preserving |
| P10 | structure: `ScheduleDirector`'s positions residue out; class names | medium (reader) | medium | preserving |
| P11 | documents: parameters.md and glossary rewritten for levels only | medium (reader) | low | preserving |

### P1. A levels-native genome (the core of the re-baselining)

**What.** `Schedule.random` stops drawing what no engine reads: slot positions and the flow start position, shapes
and fast-quorum flags, recipient order seeds, slot fates and per-slot `shards=`, probes, late replies, scatter, slow
replies (unless P-G3 replaces them), adhoc flows' slot genes, `startIndex` (when `startAt ROLE`), `maybeRecover`/`via`
per flow (P9), crash and fault *positions*. A flow line keeps what is read: type, op, crash round index (and its
reply level, explicit or keyed), placement and entry quantile, Invalidate's shard, explicit anchor and round
overrides. The heal delay becomes an explicit gene in round events (P6). Mutations: remove MOVE, SWAP, REVERSE,
ORDER_FLOW, ORDER_ALL, RECIPIENTS, CUT, FATE, LATE_REPLY, PROBE, SLOW, SCATTER, MAYBE_RECOVER, ADHOC_FLOW, FETCH_DRAW,
START_NODE, PER_SHARD (20.5 of 34 weight units). Keep CRASH (re-aimed: round index and level), FAULT (anchor, target,
heal delay), the LV_* operators. Consider raising LV_LEVEL's usefulness (8-17% effect): draw its (S, P) pair among
pairs that had pending messages in the parent run, if the run is at hand; else leave it.

**Why capability is kept.** Every removed gene is unread: the operators that edit them change no child's behaviour
(0 of 63-90 per operator, keys 1 and 2; section 0), and A's perturbation of the levels engine showed the same for
shapes, slow key, adhoc options, electorate cuts and the composition weights (`FeatureCoverage.INERT`). What reads the
kept genes is unchanged: the `schedule`, `schedule-keys2` and `features` lines' *structure* stays, with new values.
After it, each kept feature must still be claimed (FeatureCoverageTest) and P3's behaviour check must pass for every
remaining operator.

**Expected gain.** Children that differ from their parent: ~21% -> ~45% of guided-search mutations (estimate from
per-operator rates), so guided search and `-nearby` reproducer search get about 2x the distinct runs per CPU-second.
Reproducers' schedule texts shrink to their live content (about a fifth of today's text, by the example in 1.1).

**Stream.** Changing (every genome's draws shift). Batch with A's inert genes, P2 and P9's O2/O8. Old reproducers
replay at the commit before. KnownDetections re-recorded (as in the cleanup pass: `Reproducers -file ... -nearby`),
then U and E re-verify the held-out material.

### P2. The keyed tail

**What.** The tail's benign actions (timeouts of awaited replies: 16.7 per run; progress-log Home and Waiting runs:
32.8 per run; local-timeout fallbacks) are picked by `BenignDirector.unstall` from the director's positional stream.
Give `unstall` the keyed pick that `tailPick` already uses (`tailSeed`, key = the choice's stable description), with
the category fairness kept (a keyed stratified pick: first the category by a keyed draw among those present, then the
member by least hash).

**Why capability is kept.** The same choices remain available with the same fairness; only their selection becomes a
function of keys, so a mutation elsewhere no longer reshuffles every later tail decision (principle 4). The
`schedule` line changes; the claim `tailKeyed=true` keeps its item.

**Stream.** Changing (the batch). Low cost.

### P3. Honest inert list and a behaviour check (measurement; any time)

**What.** (a) Correct the INERT list and PLAN 2: local timeouts are live under levels (1.6 fired per run;
LOCAL_TIMEOUT 13-16% effect); add to the inert list `maybeRecoverChance`'s per-flow gene, the start gene's index,
adhoc flows' genes, fetch-gate salts, slot-level per-shard genes; mark `probeChance`, `lateReplyChance`,
`scatterChance`, `scatterParts`, `slowChance` and `compositionChance` "claimed by stream only" (their perturbations
change runs only by shifting the schedule's stream). (b) Make `OperatorEffect` a test (`OperatorEffectTest`): every
operator with positive weight at the defaults must change behaviour in at least one of N children at keys 1 or 2, so
that a new inert operator (or gene) fails fast. (c) Optionally, a stream-neutral FeatureCoverage check for engine
fields: perturb the field on a *materialised* schedule (draws fixed), so "the engine reads it" is checked apart from
"the generator draws with it".

**Why.** Today's claims cannot tell a live parameter from a stream shifter, so "every live feature is in a
fingerprint" holds, but "every claimed feature is live" does not. Fingerprints identical (test-side code only).

### P4. One level ladder

**What.** One enum `Level` {NONE, ONE, QUORUM_1, QUORUM, SUSPECT_FAST, FAST, ALL} plus the non-threshold values kept
where they belong: RANDOM as a cut-only value with its fraction, and the suspect variants (FALSE_SUSPECT, SUSPECT,
ABOVE, EXCLUDE, CONFIRM) as `Inference` values (the recovery's fast-path inference, used by the suspect cut and by
the inside levels EXCLUDE/CONFIRM/ABOVE). Each use declares its admissible subset in its own order: `CUT = {ONE,
QUORUM_1, QUORUM, FAST, ALL, RANDOM, NONE}`, `REACH = {...}`, `INSIDE`, `REPLY`. Weight vectors in texts and
`-schedule-params` may then be written by name (`QUORUM=0.35,...`), while positional vectors still parse in each
use's order.

**Why capability is kept.** A renaming with each use's order preserved: identical draws (Fingerprints identical).
Mutation "one step on the ladder" (LV_ROUND, LV_CRASH, LV_LEVEL) then means the same ladder everywhere.

### P5. One role vocabulary

**What.** One `Role` enum in `Roles` with the predicates already there: ANY, ELECTOR, NON_ELECTOR, COORD(X) (own
transaction's coordinator), COORD(Y) (another transaction's), WITNESS(P)/!WITNESS(P) (P's request delivered),
DECIDED(X), VOTED(X), ACCEPTED(Y, b>0), NON_REPLICA, NEITHER, and the placement's conjunctions (BOTH = WITNESS(X) &
WITNESS(Y), X_ONLY, Y_ONLY). Each use (cut heads, catch-up heads, recovery Y heads, placement, node-fault targets,
vote roles, coordinator roles, sources) keeps a weight vector over its subset, in its current order, writable by
name. Retire the inert and legacy lists (`ReplicaKind`, `PivotRole`, `StartRole`) with P1/P8.

**Why capability is kept.** Same subsets, same orders: identical draws. It also makes gaps visible: e.g. cut heads
lack COORD(Y) (catch-up heads have it as Y_COORD; positions' probes had OTHER_COORDINATOR): adding it is G5.

### P6. One anchor vocabulary

**What.** One `Anchor` = (whose round: own / X / Y-sharing-a-key / unrelated / Y's recovery; round kind; side: sent,
delivered, replied, ended; level; all/any shard), with one table of named anchors and per-use weight vectors over
subsets: coordinator starts (7), recovery starts (11), other-transaction recovery starts (3; now uniform and
unnamed), fetch phases (4), node faults (today `recoveryAnchorWeights`: give them `faultAnchorWeights` with the same
default values). Express the crash point as an anchor on the flow's own round k on the reply side (it already is,
in another encoding) and the heal as "n round events after its fault" with n an explicit keyed gene (today derived
from a positions position).

**Why capability is kept.** Every existing anchor keeps its table position and weight: identical draws, except the
heal delay, whose source changes from the schedule stream's position to a keyed draw (stream-changing: put that part
in the batch). A gain for free: crashes and faults could later anchor on any flow's round (e.g. crash Y's
coordinator once X's PreAccept reached a quorum), which today only starts can do.

### P7. One place for defaults; short reproducers

**What.** (a) `Schedule.Options` field defaults become the effective defaults, and `ScenarioOptions` stops copying ~40
fields with its own DEFAULT_* constants (it keeps only the options that are not schedule fields). (b) Since the
legacy mapping went with positions, reproducers print `-schedule-levels-defaults N` (renamed `-schedule-defaults N`,
old name accepted) plus only the options that differ from generation N's defaults; every option still parses. A
future default flip bumps N, and `levelsDefaults(N)` restores the older set, so the policy "old reproducers keep
replaying" holds with one token instead of 25.

**Why capability is kept.** Same options, same effective values. **Care:** `new Options()` is used by LevelsTest,
`ScheduleDirector.ADHOC_OPTIONS`, Meta, the text parser's absent-line defaults, and two anchor fallbacks; each must be
checked (the parser's defaults matter for stored schedule texts). Reproducer strings are not hashed by Fingerprint,
but KnownDetections' stored lines must still parse (they will: every option still parses). Stream-preserving if
those call sites are kept equal; verify by Fingerprint and KnownDetectionsTest.

### P8. Retire legacy alternatives without reproducers

**What.** Remove the O14 list: the `anchors=false` skeleton (step 5 of `redecide` and the suspect-only start path),
`starts PROGRESS_LOG` under levels, `fetchGate NONE/DISSEMINATED`, `startAt REPLICA/WITNESS` and start roles,
`invalidateScope ROUTE`, `config SCENARIO` for the schedule director, `binding KIND`, `tailKeyed/startGene/
seededMutations false`, `slowKey`, `adhocOptions`, `electorateCuts`, proposal 4's compositions. Keep the measured
opt-ins that are not legacy: `levelsCatchUpOwn`, `pairTimestampChance`, `txnIdSkewWeights`, sources SORTER,
`progressLogChance`, antithetic, `-conformance`, levels generation 3 (recover-await-committed's pinned reproducer).

**Why capability is kept.** No reproducer uses these values, as far as I can tell: positions reproducers are
retired, and levels became selectable (2026-11-24) after these defaults flipped (2026-11-23), so levels reproducers
print the new values (A should confirm against KnownDetections and the bench reproducers it replays). Each
alternative was measured when its default flipped (A's Results "The defaults flip", "R10", "R11", "Fetch gate",
"Proposal 4: findings"), and the new value was chosen as closer to the protocol. The default lines are
identical; the `features` line loses the items `legacy-values`, `start-replica`, `start-witness`,
`fetch-disseminated`, `no-anchors`, `unseeded-mutations`, `compositions`. **Needs the user's agreement:** the
2026-11-23 policy keeps old behaviour as an option value; its reason (replaying old reproducers) is gone for these.

### P9. Small merges

- **O2, QUIET once** (changing; batch): drop QUIET from `modeWeights` and fold its weight into `kindActivity`
  (a_k' = a_k x 0.85; mode weights renormalised over the four active modes). The law per kind is unchanged; per-run
  draws differ.
- **O8, entry once** (changing; batch): drop the per-flow `maybeRecover`/`via` draws (overridden by role placement);
  one parameter `entryWeights` = a 3 x 4 matrix by start-node knowledge (WITNESS / UNSEEN / NEITHER) x entry
  (RECOVER, PREPARE, INVALIDATE, MAYBE_RECOVER), whose WITNESS row has today's values (0.6, 0.14999995, 0.15, 0.1 as
  stored). The three chances become aliases that set the WITNESS row.
- **O7, split `fetchChances`** (preserving): `fetchGateChances` (the tail's gate) and `fetchPhaseWeights` (the planned
  fetch's anchor), both defaulting to 0.05/0.05/0.3/1.
- **O6, `faultAnchorWeights`** (preserving, defaults equal to `recoveryAnchorWeights`), and **OTHER_ANCHORS'
  weights** named (`otherAnchorWeights` 1/1/1: `pickIndex` on equal weights selects as `(int)(u x 3)` does, except at
  measure-zero boundaries; check by Fingerprint).
- **O11, slow replies**: either remove (with P1) or replace by G3; do not keep four parameters with no effect.

### P10. Structure

- Move what levels still inherits out of `ScheduleDirector` into named collaborators (`Starts`: placement, entry,
  direct starts; `Failures`: crashes, node faults, heals, local timeouts; `Tail`), and delete the positions residue
  that only explicit texts reach (`earlyOf`, `probeOf`, `orderOf`, positions `compose`/`pivotOf`, waves, aux parts,
  `PendingOrder`, the 10 inert `PartKind`s, `redraw`'s position logic). A listed the explicit-only part as removable
  without a stream change; `resolve(RECIPIENT)` under levels already goes through `RoundEngine.resolveLevels`, so
  `earlyOf` is no longer needed by node faults (A's caveat no longer applies at `7d3f752e`). Preserving.
- Rename `Parts` (the classifier of flows and rounds) to `Rounds` or `Classifier`; `Part` to `Step` (start, crash,
  fault, heal). Preserving.

### P11. Documents

`plans/parameters.md` still describes both models (a "Model" column, section 2 "Positions model only", default lines
such as "absent = positions"), and the glossary's `tail` entry is titled "positions' prelude and tail"; the
`positions` legacy entry lists 22 parameters as "drawn, not read", which is now partly wrong (local timeouts). Rewrite
both for the levels engine only, with the corrected inert list, after P3. Preserving.

### What I do not propose

- Merging the cut, catch-up and reply weight families into one distribution: they act at different protocol
  moments with different thresholds (R-interleaving 2.3-2.5), and the per-kind catch-up vectors encode the user's
  choices (e.g. QUORUM_1 most likely while a quorum misses). P4 unifies their vocabulary, not their weights.
- Removing DRAIN: it draws a coherent "everything earlier first" that independent per-P ALL draws reach only
  rarely.
- Merging Meta into the run profiles now: they draw different parameters; a levels-aware Meta is on the
  metarandomisation backlog (parameters.md 2). After P1, Meta's six positions features should go.

---

## 3. Capability gaps under levels (late replies, local timeouts, slow replies, scatter, probes)

For each: what positions did, what levels does, and if needed a minimal levels-native form reusing existing
distributions. Counts are per run, 300 control runs, keys 1 (`bench/R-simplify/inv-k1-300.sum`).

| gap | positions mechanism | levels today | verdict | minimal form (for A) |
|---|---|---|---|---|
| **G1 late replies** | a slot's reply delivered at a later position | LEVELLED replies in ~70% of runs: 107.6 replies deferred per run, topped up by reply catch-up at later events (ALL 6.3, QUORUM 1.8 enacted), superseded NONE/DROP/ALL, released to waiters | **expressed**, except a reply *lost* while its coordinator still waits (the replica processed, the coordinator never hears, and times out) | a reply fate: a keyed draw (`u+10`) per round from `replyFateWeights` over {DELIVER (pending, as now), DROP}; DROP drops the round's replies held beyond its reply level, which then time out (as `lost` requests do). Default off (null) for a screen; suggested 0.85/0.15 |
| **G2 local timeouts** | LocalExecute timeouts at a position | **live**: 1.6 fired per run in 59% of runs, at registration (the earliest moment); LOCAL_TIMEOUT changes 13-16% of children | **expressed** (one timing) | none needed; if a later timing is wanted, fire at the coordinator's next round event or after n events (the heal-delay gene of P6) |
| **G3 slow replies** | a reply marked slow, then delivered later (PreAccept stops waiting for the fast quorum: `tracker.recordDelayed`; reads and fetches try another replica; RecoverAwait fans out; ExecuteSyncPoint) | **never** (86 planned, 0 enacted) | **missing** | a slow level per round: at the round's event, mark SLOW the awaited replies of recipients outside the cut, up to a level of the `Reach` ladder counted over electors for PreAccept (NONE, ONE, FAST_EXCLUDED = enough delayed electors that the prompt ones cannot form a fast quorum, ALL) and over recipients otherwise (NONE, ONE, ALL); keyed draw `u+11`, `slowLevelWeights` (suggest NONE 0.7). Replaces `slowChance`, `minSlow`, `maxSlow`, `slowKey`. The slow replies themselves stay pending as now |
| **G4 scatter** | a late part's recipients at separate positions | each pending message is decided on its own: 172 deferred per run, decided by later events' catch-up (before/with), superseded draws, and oldest-first releases | **expressed** natively | none |
| **G5 probes** | a round reaching one replica of a kind (coordinator, other coordinator, non-coordinator) as a step of its own, before the rest or last | cut ONE (29.8 per run) with head roles (X_COORD 4.3, P_COORD 4.7, WITNESS 12.0, !WITNESS 23.3, ELECTOR 29.8 enacted per run); the rest pending; "last of the cut" by the order seed | **expressed**, except "another transaction's coordinator" as a cut head (P_COORD is the latest round's coordinator, often but not always Y's) | add COORD(Y) (`Y_COORD`, as in `catchUpHeadWeights`) to the cut head roles at 0.05, taken from ANY (P5) |
| **G6 (found) coordinator timeouts** | timeouts of dropped parts at drawn positions | a DROP fate times out only in the tail, at quiescence (16.7 per run, unkeyed, P2) | **missing timing**: a coordinator giving up on a replica while other work proceeds (and then e.g. invalidating or retrying) never happens; FAIL gives "at once" | a timeout delay for DROP-fated requests: n round events after the round's event (n = 1 + u x `HEAL_EVENTS`, keyed by the round, `u+12`), with `timeoutDelayWeights` over {AT_ONCE, EVENTS, TAIL}; TAIL = today. Reuses the heal-delay ladder (P6) |

The "+2 faults" under positions (stage 2: late replies and local timeouts) are partly answered: local timeouts act
under levels, and privileged-commit-fail-stable (whose legacy entry used both) has a levels reproducer from the
cleanup pass. Whether G1, G3 or G6 would restore detection of the faults the cleanup pass did not find under levels
is for a screen, not for me to guess. Priority: G3 (a protocol path, PreAccept's give-up on the fast path, that no
mechanism reaches today), then G6, then G1; G5 is one weight. **Designs:** `R-gaps.md` (G3 and G6 in full, G1 and G5
brief).

---

## 4. Vocabulary pass

Aim: fewer terms, close to the protocol's, the same in code, glossary, text and options. Renames are
stream-preserving if old tokens still parse (aliases).

| today (code / glossary / text) | proposed | why |
|---|---|---|
| levels / the interleaving model / `RoundEngine` / `Delivery.LEVELS` / `-schedule-levels-defaults` / category prefix `levels ` | **the interleaving model** (concept), `RoundEngine` (class); drop `Delivery` and the `delivery` line (one value; parse and ignore); `-schedule-defaults N` | one engine, one name |
| slot (`slot R0`, `Slot` FIRST/ACCEPT/COMMIT/APPLY), "crash after slot k" | **round index** k of a flow: `crash=k` | slots are gone |
| part, `PartKind` (14 kinds) | **step** (start, crash, fault, heal) | parts were positions |
| `RoundKind` DECISION, key `CM`; BEGIN, key `BR` | **COMMIT** (Commit, Stable, Read: the paper's commit/stable phase), keep `CM`; **RECOVER** (paper: Recover; BeginRecovery/BeginInvalidate), keep `BR` in keys for compatibility | protocol names |
| `CutLevel`, `Reach`, `Inside`, `Reply` | **Level** (one ladder: NONE, ONE, QUORUM_1, QUORUM, SUSPECT_FAST, FAST, ALL) + RANDOM (cuts) | P4 |
| `Levels.Suspect` variants, inside EXCLUDE/CONFIRM/ABOVE | **Inference** (FALSE_SUSPECT, SUSPECT, ABOVE, EXCLUDE, CONFIRM): what a recovery quorum lets the recovery infer about X's fast path | P4; the term the glossary already uses ("the fast-path inference") |
| mode QUIET / LOCAL / REMOTE / FULL / DRAIN | **NONE / COMPOSE / CATCH_UP / BOTH / DRAIN** | says what happens; LOCAL/REMOTE suggest nodes |
| catch-up / top-up / reach | **catch-up** (glossary and notes) | one term |
| composition, P-first / S-first, inside levels | **composition** (P-first / S-first) | keep |
| `lateFateWeights` / `levelFateWeights` / "fate of the rest" | **fate**, `fateWeights` (alias the old names) | late parts are gone |
| superseded remainders NONE / DROP / ALL | **LINGER / DROP / DELIVER** | NONE and ALL read as levels |
| start, placement, place, `startAt`, start role, start node, start gene, `startIx` | **placement** (role + index) | P5/P8 |
| via, entry, `RecoveryStart`, `StartMode`, direct starts | **entry point** (RECOVER, PREPARE, INVALIDATE, MAYBE_RECOVER); "direct start" for the director starting it | P9 |
| adhoc flows / unplanned flows / "unscheduled" | **unplanned flows** | says what they are |
| tail / liveness tail / "positions' prelude and tail" / releases / drain | **liveness tail** (benign actions), **releases** (pending messages), **drain** | glossary title |
| X_COORD / COORDINATOR / OWN_COORDINATOR; Y_COORD / OTHER_COORDINATOR / P_COORD; WITNESS / X_ONLY / SAW_FIRST | **COORD(X), COORD(Y), COORD(P), WITNESS(P), ...** | P5 |
| `Parts` | **Rounds** (or `Classifier`) | P10 |
| gene / keyed draw / materialised / explicit | keep: a gene is a value in the text; a keyed draw is its default; materialising writes it | already clear |

Glossary entries to retire or merge after P1/P8: `positions` (to a one-line history note), `event-order` into
`round-event`, `unrounded` into `round-event`, `timestamps` and `txnid-skew` into one "timestamps" entry (both off).

---

## 5. Results

- `OperatorEffect` (measurement only): `bench/R-simplify/opeffect-k1.txt`, `opeffect-k2.txt` (section 0).
- Inventory at the defaults, 300 control runs, keys 1: `bench/R-simplify/inv-k1-300.sum` (the summary lines;
  `inv-k1-300.txt` has the run logs too).
- Commit: this document and `OperatorEffect`, Fingerprints identical (Scenario `3b97ed3b913d544d`, schedule
  `d9e28cb711a0ebee`, known-schedule `e4a9279f40bf810d`, features `0eea5778dbb63be2`).

## 6. Requests (to the coordinator)

- None that needs CPU. For the user: P8 (retiring legacy alternatives) needs the user's agreement under the
  2026-11-23 defaults policy; P1, P2 and P9's O2/O8 belong in the one re-baselining with A's inert genes.
- For Track A, if P1 is accepted: re-run `OperatorEffect` after it (every remaining operator should change some
  child), and keep it as a test (P3b).

## 7. Open questions

- Should guided search skip a child whose behaviour equals its parent's (cheap to detect after the run, not before)?
  P1 removes most such children; the rest come from operators with low effect rates (LV_LEVEL, ELECTORATE).
- G3's FAST_EXCLUDED level needs the electorate and fast-quorum size per shard, which `Levels.Params` has; for reads
  and fetches the ladder is NONE/ONE/ALL. Does the user want slow replies at later events too (a "slow catch-up"), or
  only at the round's own event? I propose the latter as the minimal form.
