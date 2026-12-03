# Track C: proof-case coverage

Owner: Track B+C agent (worktree `../wt-BC`, branch `track-BC`). Companion: `B-rules.md` (rules and the oracle).

## Status

- **2026-12-03:** no Track C change. The achievability funnels (B-rules.md, Results, "Achievability funnels") count
  route steps with `FaultFunnels` (per-fault probes), not with case counters; a case row for "a replica PreCommitted
  with a stale NotAccept in flight, not promised beyond" would be the counter to add if Track A screens for it.
- **2026-11-30 (evening): RarePanel** (B-rules.md Decision 17 and Results, "RarePanel ..."; `bench/BC-panel2`,
  `@control` 844k matched runs per arm, `-keys 1 -ops 1-2`). Rates of the rare cases per run, g5 | P | S3N2 | S4b:
  C-stbl-c-bc 2.55e-3 | 2.68e-3 | 2.85e-3 | 2.79e-3; C-rec-8c 3.2e-3 | 3.3e-3 | 2.9e-3 | 3.1e-3; C-rec-9 2.6e-3 |
  2.5e-3 | 2.4e-3 | 2.3e-3; C-rr-4a 16 | 10 | 5 | 4 runs (now reached at `-keys 1`, in multi-key privileged
  controls, ~2e-5). Track U's F7 1.1e-3 | 1.35e-3 | 1.63e-3 | 1.64e-3, F8 1 | 1 | 5 | 6 runs. The SEQUENCE arms
  move recovery-quorum shapes (NEITHER x2.3-2.5), and the proof cases hardly at all (C-stbl-c -10%, C-rr-4a down).
- **2026-11-29 (B increment 6):** a proof case not in the enumeration yet: Invariant `inv:stbl-ms-t`'s proof, case
  (c) slow path, "q sends RecoverOK after AcceptOK" (proof.tex l.473-499): the recovery of id' waits for the slow-path
  transaction id, reported in W at ballot b_q, to commit at a ballot > b_q, whose deps are then final. RA2 (B-rules.md
  Decision 15) checks the implementation's side of it; its diagnosis observations count the sub-case where the
  commit is below a higher accept (`ra2-commit-below-a-higher-accept`, ~6e-4 per run with `recover-await-committed`,
  0 on controls, where RA2 is never reached). **Counted since `06159f72`** (enumeration rows C-stbl-c, -b, -bc;
  `RecoveryConformance.stableDepsCases`, at RD3's check of each t0 proposal after a wait). Short controls
  (`bench/BC-ctl26`, `@control` 1 x 30s, loop seed 34, `-conformance true`; 0 detections in all 24 trials):

  | arm | C-rec-8a | C-stbl-c | C-stbl-c-b | C-stbl-c-bc |
  |---|---|---|---|---|
  | schedule `-keys 1` | 3,757 | 1,810 | 1,669 | 429 |
  | schedule `-keys 2` | 2,074 | 1,419 | 1,329 | 314 |
  | Scenario `-keys 1` | 3,644 | 2,433 | 931 | 394 |

  So the case is not rare: about half of the t0 proposals after a wait rest on the dep clause, and the boundary
  shape (a commit below a higher ballot of the awaited transaction, read at the decision) is reached ~300-430 times
  per 4 CPU-minutes on controls. The implementation is correct there because it waits for Stable (RA2 never reached
  on controls). Caveat: -bc is a superset of the harmful shape (it does not require the lower commit's deps to differ
  from the final ones, e.g. a Stable record at b_0 re-committed unchanged at b_1 counts). So Track U's rarity of
  `recover-await-committed`'s harm is not that the case is unreached; it is the further conditions after it (U R6
  steps 5-7: the re-proposal's deps lacking T_L, and the awaiting replica still holding the stale commit).
- **Request 9 read** (`bench/BC-cases2`, at `07c983be`, 2026-11-21; Results, "Request 9"): case counts per mode
  (schedule director directed and guided, and Scenario directed; `@control,@tuned`, 1 x 120s each). Rarest by
  rate: C-rec-8c, C-rec-8b, C-rec-9, C-rec-6b (thousands per CPU-hour at most, outside guided); **C-rr-4a never
  reached** in any mode (~2.7 CPU-hours): **real, and structural under the benchmark's `-keys 1`** (Results, "Why
  C-rr-4a is unreached"): it needs a multi-shard earlier transaction re-proposed by a recovery with deps computed
  at its execution timestamp; one key means one shard. Guided reaches the rare recovery cases 5-40x more often than directed per
  CPU-hour, but it was rewarded for `CASE:` features in this run; the Scenario director reaches them least.
- **Enumeration**: first pass done (below), from the same reading as B1 (osdi26 pseudocode = newer; `proof.tex`;
  Lean `Spec.lean`). Each case lists how it could be observed and whether an existing branch event covers it.
- **Instrumentation** (increments 2-3): case counters as `observed case:<name>` lines of
  `RecoveryConformance.summary()` (FaultBench prints them with `-conformance true`) for all C-rec-* (incl. 8b, 8c, 9,
  6b, 6c), C-rr-1/3/3a/3b/3c/4a/4b/7 and C-np-1/1b/2/3 (and C-np-3r: a commit after a recovery's Accept); and, with
  `-case-features true`, the same as per-run features `CASE:<name>` (`RunFeatures.onCase`). Not done: C-rr-5/6 (the
  existing branch events cover them), C-rec-8d (not implemented by the implementation), C-np-4..6 (branch events),
  C-qi-1..5 were added in increment 4 and C-qi-6 in `9c099c98` (below). The recovery oracle's per-rule counters
  (`RecoveryConformance.CHECKED/SKIPPED`) already give coarse counts for the recovery decision classes; the plan for
  case counters is under "Instrumentation plan".

## Decisions

- Cases are named `C-<area>-<n>`; a case is a branch of the pseudocode, a disjunct of a definition, or a boundary of
  a quorum inequality that a proof step distinguishes. Boundaries matter because the proofs' counting arguments are
  tight there (e.g. Prop. `prop:coord-reject` is exactly the `|Q∩S| − e` boundary).
- Observation will reuse `RecoveryConformance`'s bookkeeping (Q as the coordinator saw it, per-replica facts), so
  that coverage events and rule checks agree on what a case is. Coverage events are evaluation-only unless judged as
  guided-search features (unrewarded for `UNSEEN` sites).

## Enumeration

Notation: Q the recovery quorum (as the coordinator counted it), U ⊆ Q the replies at the maximum accepted ballot,
S a shard, E_S its fast-path electorate, fq_S its fast quorum size, e_S = |E_S| − fq_S, "rejects" = electors in
Q∩S not reporting a t0 vote (plus the WP extra).

### Recovery decision (R l.57-150)

| case | condition | observable via | existing event |
|---|---|---|---|
| C-rec-1 | some U stable/applied ⇒ commit+stable | replies | `RECOVER_FOUND_STABLE`, `_APPLIED` |
| C-rec-2 | some U committed (incl. impl `PreCommitted`) ⇒ commit | replies | `RECOVER_FOUND_COMMITTED` |
| C-rec-3 | some U accepted ⇒ re-accept its value | replies | `RECOVER_FOUND_ACCEPTED` (`_KNOWN_COMMITTED`) |
| C-rec-3b | U accepted-invalidate / Q invalidated ⇒ invalidate | replies | `RECOVER_FOUND_ACCEPTED_INVALIDATE`, `_INVALIDATED` |
| C-rec-3c | U ≠ phase-max reply (paper and implementation choose different replies: mixed ballots and phases in Q) | replies | none (new) |
| C-rec-4 | privileged coordinator ∈ Q ⇒ invalidate | replies | `RECOVER_REJECT_COORDINATOR_IN_QUORUM` |
| C-rec-5 | fast condition fails (rejects > e_S in some S) ⇒ invalidate | replies + topology | `RECOVER_REJECT_INFERRED` (mixed with C-rec-6b) |
| C-rec-5b | **boundary**: rejects = e_S exactly in some shard (condition holds with no slack) | replies + topology | none (new) |
| C-rec-6a | some reply rejects (S ≠ ∅) ⇒ invalidate | replies | `RECOVER_REJECT_SUPERSEDING` |
| C-rec-6b | WP element whose coordinator ∉ Q at the boundary (l.97-99) ⇒ invalidate | replies + topology | `RECOVER_COORD_REJECT_NOT_ELECTOR` (non-elector part only); else none (new) |
| C-rec-6c | `isCoordIn = false` at `|Q∩S| − e + 1` (l.100) | replies | none (new) |
| C-rec-7 | W empty ⇒ Accept(t0) at once | replies | `RECOVER_PROPOSE_TXNID` |
| C-rec-8a | wait; every awaited committed not superseding ⇒ Accept(t0) | replies + awaited records | `RECOVER_AWAITED_ACCEPT` |
| C-rec-8b | wait; some awaited committed superseding ⇒ invalidate | as above | `RECOVER_AWAITED_REJECT` (rare: ~10 per 120s control run) |
| C-rec-8c | wait inconclusive ⇒ retry at a new ballot (implementation only) | pkt (new BeginRecovery) | `RECOVER_AWAITED_UNKNOWN_RETRY` |
| C-rec-8d | late RecoverOK outside Q decides (l.133-139) | — | not implemented (permitted) |
| C-rec-9 | awaited via WP of a privileged coordinator's own reply (W_all's `(id', 0)` term, l.109) | replies | `RECOVER_AWAIT_COORD_REJECTS`, `RECOVER_RELIES_ON_COORD_VOTE` |
| C-stbl-c | C-rec-8a, and some awaited earlier transaction executes after t0, so t0 rests on l.126's dep clause (proof of Inv. `inv:stbl-ms-t`, case (c) slow path) | replies + awaited records at the decision | none (new, `RecoveryConformance.stableDepsCases`) |
| C-stbl-c-b | C-stbl-c, and that transaction was itself accepted at a ballot > 0 (b_q may exceed its first commit's ballot) | as above | none (new) |
| C-stbl-c-bc | C-stbl-c-b, and a replica holds a commit of it below the highest ballot it is accepted or committed at (the boundary RA2 guards: only a commit at cbal >= b_q carries the final deps) | as above | none (new) |

### BeginRecovery reply (R l.20-53)

| case | condition | existing event |
|---|---|---|
| C-rr-1 | replica in init (adopts payload, computes deps) | none (new; visible as reply status after a delivery to a replica without the command) |
| C-rr-2 | replica already accepted/committed (no S/W computed) | `RECOVER_REPLY_ALREADY_ACCEPTED` |
| C-rr-3a | S via Def. 1 item 1 (committed/stable, ts > t0, no dep) — earlier t0' | `RECOVER_REPLY_REJECT_EARLIER_NOT_WITNESSING` (also covers the implementation's extra earlier-accepted reject) |
| C-rr-3b | S via item 1 — later t0' | `RECOVER_REPLY_REJECT_LATER_NOT_WITNESSING` (shared with item 2) |
| C-rr-3c | S via item 2 (accepted, t0' > t0, no dep) | as above (not separated) |
| C-rr-4a | W (accepted, t0' < t0 < ts') with dep | `RECOVER_REPLY_WAIT_UNSTABLE_DEP` |
| C-rr-4b | W without dep / unknown | `RECOVER_REPLY_WAIT_ACCEPTED` |
| C-rr-4c | **boundary**: accepted with ts' = t0 exactly impossible (distinct timestamps); ts' just above/below t0 | none |
| C-rr-5 | earlier txn stable / invalidated (no wait) | `RECOVER_REPLY_NO_WAIT_STABLE`, `_NO_WAIT_INVALIDATED` |
| C-rr-6 | WP: later pre-accepted, coordinator's deps lack us | `RECOVER_REPLY_COORD_REJECTS`, `_SELF_COORD_*`, `_COORD_DEP` |
| C-rr-7 | optimised W member the implementation does not report (earlier pre-accepted, unprivileged) | none (new; relates to B Open question 1) |

### Fast, medium and slow paths (N l.56-125)

| case | condition | existing event / observation |
|---|---|---|
| C-np-1 | fast quorum of t0 votes (all of Q, or a fast-quorum subset of Q: the 2026-09-08 change) | coordinator path counts (`executing:FAST`) |
| C-np-1b | **boundary**: exactly fq_S t0 votes in some shard | none (new; `ProtocolModel.fastVotes`) |
| C-np-2 | medium path: Accept at ts = t0 succeeds | `executing:MEDIUM`, `PROPOSE_FAST_QUORUM_MEDIUM_PATH` |
| C-np-3 | slow path: ts > t0 | `executing:SLOW` |
| C-np-4 | privileged: coordinator's own vote needed / precommit | `PRIVILEGED_LOCAL_COMMIT_FAILED` |
| C-np-5 | PreAccept vote later than t0 because of a conflict vs expiry | `PREACCEPT_VOTE_LATER`, `_EXPIRED` |
| C-np-6 | PreAccept after a recovery promise | `STABLE_FAST_PATH_AFTER_PROMISE` (stable part only) |

### Quorum intersections at minimum sizes (observed per pair of rounds of one transaction)

| case | condition | observation |
|---|---|---|
| C-qi-1 | recovery Q ∩ original fast quorum = exactly fq + |Q| − n nodes (the minimum) | `ProtocolModel` sentFastVotes vs Q |
| C-qi-2 | the common node is the original coordinator | as above |
| C-qi-3 | the common node is a non-elector / an elector | topology |
| C-qi-4 | recovery Q ∩ a slow (Accept) quorum = exactly one node; that node's reply is in U | `ProtocolModel` Accept sentOk vs Q |
| C-qi-5 | two recoveries' quorums intersect in exactly one node (competing recoveries) | Q of both |
| C-qi-6 | the superseding transaction's quorum and ours intersect in exactly one node (Prop. `prop:cond-S` item 2) | needs the other transaction's PreAccRecOK quorum |

### Invariants' preconditions (proof.tex Fig. `fig:aux-invs`), as observable events

| invariant | precondition | observation |
|---|---|---|
| Inv 4 (`inv:zero-ms-t`) | Accept(0)/Commit(0)/PreCommit sent | pkt |
| Inv 5 (`inv:fast-ms-t`) | fast Commit sent (non-noop) | pkt |
| Inv 6 (`inv:medium-ms-t`) | medium Commit sent | pkt |
| Inv 7 (`inv:slow-ms-t`) | Accept(b) sent (non-noop) | pkt |
| Inv 8 (`inv:fast-cond-rec`) | fast Commit(0) sent and a recovery evaluates l.94 | pkt + replies (C-rec-5 with a fast commit) |
| Inv 10 (`inv:preacc-order`) | a process sends PreAcceptOK(id, t) and PreAccRecOK(id', ...) with t < id'.t0 | pkt + hook |
| Inv 11 (`inv:slow-path-ms-t`) | a slow quorum accepted (b, t) and a higher ballot proposes | pkt (`ChosenValues`) |
| Inv 13 (`inv:fast-path-ms-t`) | fast commit at 0 and a later Accept/Commit | pkt |
| Inv 14-18 | stable at a process with given path; competing records (§3a) | loc + pkt |

## Instrumentation plan

1. (partly done) Case counters in `RecoveryConformance` for C-rec-* and C-rr-* (one counter per case, per run, as features
   `CASE:<name>`), computed from the same Q and facts the rules use; boundaries C-rec-5b, C-np-1b, C-qi-*.
2. Report coverage per mode (fresh, guided, Go-Explore) with `FaultBench`'s totals, and list cases never or rarely
   reached (below 1 per 10^4 runs).
3. Candidate guided-search features: the new boundary cases only (to be judged as usual).

## Results

Case counts (increment 2; `bench/BC-ctl5` schedule director, 8 `@control` configs x 30s, about 4 x 10^4 runs;
counts are decisions checked by the recovery oracle, so in scope: key transactions, single epoch):

| case | count | note |
|---|---|---|
| C-rec-1 (stable in U) | 40,144 | |
| C-rec-2 (committed) | 11,670 | |
| C-rec-3 (accepted) | 22,493 | |
| C-rec-3b (accepted-invalidate/invalidated) | 3,461 | |
| C-rec-3c (paper's and implementation's choice differ) | 2,558 | phase trumps ballot, e.g. paper AcceptedSlow@b vs implementation Applied@0, same executeAt |
| C-rec-4 (privileged coordinator in Q) | 3,726 | |
| C-rec-5 (fast condition fails) | 23,496 | |
| C-rec-5b (boundary: no slack) | 10,664 | |
| C-rec-6a (a reply rejects) | 6,590 | |
| C-rec-7 (no waits, t0) | 9,389 | |
| C-rec-8a (waited, t0) | 6,137 | |
| C-rec-8 waited, invalidated | 13,049 | includes invalidations for other reasons with waits present |

Increment 3 additions (control and privileged-multi-key-fixed, schedule director, 30s each, ~3,000 runs each;
counts for the two configs):

| case | control | privileged-multi-key-fixed | note |
|---|---|---|---|
| C-rec-6b (unwitnessed coordinator outside Q counted) | 0 | 61 | privileged transactions only |
| C-rec-6c (privileged coordinator's vote unknown, counted as reject) | 0 | 181 | |
| C-rec-8b (invalidated because of a wait) | 6 | 6 | **rare**: ~1 per 500 runs; matches `RECOVER_AWAITED_REJECT` |
| C-rec-8c (retry after an inconclusive attempt) | 57 | 116 | |
| C-rec-9 (waits on a privileged coordinator's own WP) | 0 | 103 | |
| C-rr-1 (replica in init) | 2,624 | 2,731 | |
| C-rr-3a / 3b / 3c (S item 1 earlier / item 1 later / item 2) | 741 / 917 / 1,286 | 767 / 1,044 / 1,240 | |
| C-rr-4a / 4b (W with / without dep) | 1 / 5,437 | 3 / 5,460 | **4a rare** |
| C-rr-7 (earlier pre-accepted not reported) | 8,915 | 6,083 | see B Open question 1 |
| C-np-1 / 1b (fast commit / with exactly fq votes in a shard) | 837 / 1,178 | 911 / 1,259 | 1b counts shards |
| C-np-2 / 3 / 3r (medium / slow at 0 / after a recovery's Accept) | 443 / 2,237 / 3,557 | 365 / 2,200 / 3,296 | |

Rarely reached so far: C-rec-8b (a wait that ends in invalidation), C-rr-4a (a potentially superseding transaction
that already depends on us), and in `control` (no privileged coordinators) the privileged cases by construction.

No recovery decision case is unreached in controls at this size; the boundary case C-rec-5b is common (~25% of
pre-accepted decisions). The rare cases in branch counts (`RECOVER_AWAITED_REJECT`) are among those not yet
separated (C-rec-8b vs other invalidations).

Earlier note: existing branch-event counts Existing branch-event counts (e.g. `bench/base2-controls`, control, schedule
director, 120s) already show some rare cases: `RECOVER_AWAITED_REJECT` 10, `RECOVER_AWAIT_REPLY_REJECT` 20,
`RECOVER_FOUND_ACCEPTED_KNOWN_COMMITTED` 90, per ~120k runs.

### Increment 4: quorum intersections at minimum size (C-qi-1..5)

Definitions as implemented (`RecoveryConformance.intersectionCases`, at each recovery decision, per shard of the
route; ground truth, i.e. votes and acceptances *cast*, delivered or not, from `ProtocolModel`, plus the original
coordinator's own vote):
- C-qi-1: the electors that voted t0 in the original PreAccept form a fast quorum, and Q meets them in the fewest
  nodes possible given the sizes (`|Q∩S| + |F∩S| − |S|`); C-qi-2: the original coordinator is one of the common nodes.
- C-qi-3: Q contains a non-elector of the shard.
- C-qi-4: some Accept round's acceptances (lenient: plus its coordinator) form a quorum in every shard, and Q meets
  them in exactly one node per shard; C-qi-4u: that node's reply is at the maximum accepted ballot (it is in U).
- C-qi-5: an earlier recovery of the same transaction reached a quorum meeting this one in exactly one node per shard.

Counts (decisions; `bench/BC-ctl12`, 8 `@control` configs x 30s, schedule / `Scenario`):

| case | schedule | Scenario |
|---|---|---|
| C-qi-1 | 41,552 | 93,944 |
| C-qi-2 | 19,219 | 38,194 |
| C-qi-3 | 0 | 0 |
| C-qi-4 | 11,804 | 15,683 |
| C-qi-4u | 8,493 | 11,317 |
| C-qi-5 | 12,168 | 14,939 |

`9c099c98` adds **C-qi-6** (Prop. `prop:cond-S` item 2's proof, `q ∈ Q' ∩ Q_f`): for a rejecting reply's per-key
superseding transaction, the replicas that sent it a PreAcceptOK and those that voted t0 for the recovered
transaction meet in exactly one node of some shard. **C-qi-6z** counts the case where they meet in none, in every
shard (the fast path is then impossible by counting alone). `bench/BC-ctl19` (8 controls x 30s; schedule director
with the baseline arguments incl. `-electorates 0.7` / `Scenario` defaults): C-qi-6 2,819 / 1,449, C-qi-6z 16,218 /
7,189, **C-qi-3 72,002** / 0 (reached with reduced electorates), C-qi-1 32,085 / 110,148, C-qi-2 9,129 / 42,670, C-qi-4
8,472 / 17,269, C-qi-4u 7,714 / 12,593, C-qi-5 5,698 / 16,046. So C-qi-6 is the least common intersection case,
about 1 in 7 of the rejects it applies to. C-qi-6z dominates: most superseding rejects come where the fast path was
already impossible by counting.

Earlier: all minimum-size intersections are common, except C-qi-3, which these runs cannot reach: the short control runs
use full electorates (no `-electorates`). Request 6's configuration (`-electorates 0.7`) will count it. Open
question answered: the cases are measured against the ground truth (votes cast), as the proofs reason.

### C-rr-4a's three multi-shard mechanisms against R's delivery model (for Tracks R and A; 2026-11-25)

Checked against `track-R:plans/tracks/R-interleaving.md` (sections 2.4, 3.1, 4.4, 4.7). The target state (above):
an earlier multi-shard T', committed in one shard and only accepted in the other, is re-proposed by a recovery
with commit-round deps. A later conflicting T, still pre-accepted at a replica R that holds the re-proposal, is
then recovered with R in its quorum.

1. **Per-shard delivery of a decision: expressed.** Per-shard cuts and fates (4.7, as today) plus per-shard levels
   with `perShardChance`. For example, T'/CM#0's catch-up drawn QUORUM in shard A and NONE in shard B leaves T' decided
   in one shard only. One caveat: without `perShardChance`, later shards reuse shard 0's draw, so this split needs
   that chance to be nonzero in the default weights (section 10).
2. **A recovery quorum that straddles the decision: expressed.** These are the composition levels ONE and QUORUM-1
   (2.4, "a recovery straddling a decision"), which are per shard (4.7), and cut ranks over `DECIDED(X)` /
   `WITNESS(P)` (3.1). An anchor naming a shard (`T'/CM#0:del:QUORUM:0`, 4.4/4.7, already motivated by C-rr-4a)
   starts T''s recovery once shard 0 has the decision and shard 1 does not. Mechanisms 1 and 2 together give
   conditions (2)-(3) of C-rr-4a by construction, rather than by chance.
3. **A recovery of a later transaction aimed at the re-proposal: lacking, in two places.**
   - (a) *Anchor.* 4.4 anchors recoveries on their own transaction's rounds ("X's rounds"), and coordinators of Y on
     another transaction's rounds. It has no recovery of X anchored on Y's *recovery* rounds (e.g. T's recovery
     on `T'.R1/AC#0:del:ONE`). The key syntax already names such rounds, so this is a matter of the start gene's
     allowed targets.
   - (b) *Cut role.* The predicates of 3.1 give knowledge of X (`VOTED`, `ACCEPTED`, `DECIDED`) but of Y only `VOTED(Y)`
     and `ORDER`. T's recovery cut wants "holds Y accepted by Y's recovery, and X still undecided": either
     `ACCEPTED(Y, latest)`, or `WITNESS(P)` with P = Y's recovery Accept if P may be a round of another
     transaction. Please state whether P in `WITNESS(P)` and in compositions ranges over other transactions' rounds
     ("all pairs" in 2.4 suggests yes). If so, (b) needs only a default role `WITNESS(Y.R/AC) & VOTED(X) &
     !DECIDED(X)`.
   - Both are general (a recovery overlapping another transaction's re-proposal at chosen protocol points). Neither is
     specific to any fault.
4. **Not delivery, but needed:** multi-shard workloads (condition (1)), now in the mix via `-keys 2`. Also the
   timestamp order t0' < t0 < ts' (T' starts before T, but is accepted after a conflict later than T). R's
   coordinator anchors for Y (`T0/PA#0:del:ONE`) can produce that order; the default weights decide how often.

Measure: C-rr-4a per CPU-hour (it is counted by `-conformance true`; the example names the earlier transaction), at
`-keys 2`. The baseline is 7-10 per 30s on `control` with the schedule director (`bench/BC-rr4a`), and 0 at `-keys 1`
by construction.

### Why C-rr-4a is unreached (2026-11-21; short checks in `bench/BC-rr4a`)

**The counter is fine; the absence is real.** `control`, schedule director, 1 x 30s, loop seed 26, at `0131b32e`:
| arguments | C-rr-4a | C-rr-4b |
|---|---|---|
| defaults (random keys, ops) | 7 | 6,236 |
| `-keys 1` | 0 | 10,894 |
| `-ops 1-2` | 3 | 1,951 |
| baseline (`-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`) | 0 | 2,977 |
| `-keys 2` / `-keys 3` | 10 / 2 | 9,057 / 6,068 |

`-keys` is the size of the key space, so `-keys 1` means one key and one shard. The history agrees: increment 3's
checks (BC-ctl11..18, random keys) saw it; BC-ctl19 onwards (baseline arguments) did not, nor did Request 9. A
temporary probe (not committed) looked at every BeginRecovery reply, whatever the recovered transaction's status
at the replica. With `-keys 1` the state never occurred at all (none in 30s); with `-keys 2` it occurred 42 times,
10 of them as counted cases.

**What protocol state C-rr-4a needs, and why one shard cannot have it.** C-rr-4a is a replica R, asked to
recover T, holding an earlier conflicting T' (t0' < t0) *accepted* at ts' > t0 whose accepted deps contain T.
- A replica stores the deps in the Accept message (`Commands.accept(..., inputDeps)`; the deps it computes at ts'
  go back in AcceptOK only). On the normal path, these are the union of PreAcceptOK deps, which contain only
  conflicts with TxnId < t0' (the pseudocode's D; the traces agree). So **no first Accept of T' can carry the
  later T**, in the paper or the implementation.
- Deps that contain later TxnIds exist only from the commit round on: the union of AcceptOK deps computed at ts'.
  For an *accepted* T' to carry them, a recovery must re-propose T' (Accept at a higher ballot) using a committed
  reply's deps. In one shard, a recovery whose quorum reports Committed commits (R l.67-73) rather than accepting,
  so this cannot happen. In a multi-shard T' it does. Example (`-genome -1052864673672940115`, schedule director,
  defaults, observation made fatal): T' = `[1,600,144(KR),2]`, reading two keys in two shards, slow path to
  `[1,801,0,5]` (its ts' comes from a write at 800 on the *other* key). Its coordinator committed in one shard
  (only locally, deps computed at ts', now containing T = `[1,700,146(KW),1]`); the Commit to the other replicas was
  not delivered. Node 1 recovered T' at `[1,1303,0,1]`: one shard's reply said Committed, the other's only
  AcceptedSlow, so the implementation sent an Accept (to complete the shard whose deps were only proposed) with the
  committed deps. Node 1 then held T' AcceptedSlow with T in deps, and T (pre-accepted at node 1, undecided) was
  recovered with node 1 in its quorum.
- So C-rr-4a needs, in general terms: (1) an earlier transaction spanning shards, on the slow path; (2) its
  decision reaching part of the replicas of one shard but not the other (a partially delivered Commit, or a
  coordinator stopped mid-commit); (3) a recovery of it whose quorum mixes a committed replica with uncommitted
  ones, so that it re-proposes; (4) a later conflicting transaction, still pre-accepted at a replica of the shared
  shard, recovered by a quorum that includes that replica while the earlier one is in that re-accepted state.

**Why the generator misses it.** The benchmark's arguments (`-keys 1`, in the baseline, Requests 8 and 9, and the
bench configs except those that override keys) exclude multi-shard transactions altogether, so (1) never holds:
not a sampling weakness but a scope restriction. With random keys (1) and (2) are common enough, but (3) and (4)
are two overlapping recoveries of *different* transactions with constrained quorums, which the director composes
only by chance (about 1 in 1,000 W instances: C-rr-4a 7 against C-rr-4b 6,236). For step 4 and the review of
participant and quorum selection, general mechanisms in this direction (not tied to any fault):
- keep some multi-shard workloads (`-keys >= 2`) in the benchmark mix, since one key removes this case and the
  multi-shard partial-decision cases in general (C-rec-3c's "phase trumps ballot" across shards, the re-accept to
  complete deps seen in `BC-fp3-scenario`'s NP3 case);
- per-shard delivery of a decision: deliver a Commit/Apply to a quorum of one shard and hold it for the other;
- recovery quorums chosen to straddle the decision frontier (some replicas that know the decision, some that do
  not), rather than uniformly;
- after a recovery re-proposes a transaction, prefer starting a recovery of a later conflicting transaction whose
  quorum includes a replica of the re-accepted one (both are recoveries of undecided transactions; the targeting
  is by protocol state, not by any fault).

**Protocol note.** Definition 2's W has no dep condition, so C-rr-4a and 4b are both W. RR4 checks both, but C-rr-4a's
accepted-with-dep form arises only through the implementation's multi-shard re-accept. The pseudocode commits a
decided value (R l.67-73) without this step, so the state may have no counterpart in the pseudocode. That is a
modelling gap to note, not a deviation. The replica then waits for T' (RECOVER_REPLY_WAIT_UNSTABLE_DEP), and RD3's
handling of such waits is unchanged.

### Request 9 (`bench/BC-cases2`, at `07c983be`): case counts per mode

Three single-threaded FaultBench processes, `@control,@tuned` (24 configs) x 1 trial x 120s, `-conformance true
-case-features true -loop-seed 22`: `directed.out`, `guided.out` (schedule director) and `scenario.out` (Scenario
director, directed). CPU per process (24 trials, detected ones end early): directed ~3,530s, guided ~3,460s,
Scenario ~2,650s. Each `.out` prints its summary twice (the same cumulative values); counts are case *occurrences*
summed over all 24 configs (so the TUNED faults' altered behaviour is included), not runs reaching the case. Rates
in thousands per CPU-hour, sorted by the smallest of the three:

| case | directed | guided | Scenario |
|---|---|---|---|
| C-rec-8c | 3.2 | 46.8 | 0.0 |
| C-rec-8b | 0.2 | 7.2 | 0.2 |
| C-rec-9 | 4.8 | 27.0 | 1.2 |
| C-rec-6b | 3.7 | 21.0 | 2.2 |
| C-qi-2 | 127.4 | 150.0 | 13.0 |
| C-rec-3c | 27.1 | 81.2 | 17.4 |
| C-rec-4 | 108.2 | 104.1 | 20.0 |
| C-qi-5 | 49.6 | 152.1 | 20.7 |
| C-qi-6 | 28.7 | 122.0 | 33.5 |
| C-rr-3c | 76.5 | 154.6 | 33.1 |
| C-rec-8a | 36.9 | 127.7 | 36.6 |
| C-rec-8-invalidated | 107.4 | 143.7 | 37.7 |
| C-rec-6c | 114.1 | 88.1 | 39.2 |
| C-rr-3a | 47.5 | 153.3 | 102.4 |
| C-rec-6a | 49.4 | 115.7 | 53.4 |
| C-rec-3b | 152.7 | 204.5 | 62.5 |
| C-rr-3b | 73.0 | 177.4 | 156.0 |
| C-qi-4u | 82.5 | 108.0 | 135.3 |
| C-qi-4 | 91.8 | 135.6 | 146.4 |
| C-np-2 | 114.2 | 108.5 | 240.9 |
| C-rr-4b | 284.5 | 519.2 | 116.0 |
| C-qi-1 | 407.7 | 491.5 | 119.8 |
| C-np-1 | 125.7 | 248.2 | 265.0 |
| C-np-1b | 125.7 | 248.2 | 265.0 |
| C-qi-6z | 166.3 | 352.4 | 246.7 |
| C-rec-1 | 375.3 | 520.6 | 179.1 |
| C-rr-3 | 197.0 | 485.3 | 291.5 |
| C-rr-7 | 775.3 | 823.3 | 231.6 |
| C-rec-2 | 274.6 | 325.9 | 231.7 |
| C-rec-5b | 320.6 | 345.4 | 297.1 |
| C-rec-5 | 704.9 | 511.9 | 367.7 |
| C-rec-7 | 432.1 | 384.2 | 437.7 |
| C-qi-3 | 663.0 | 661.2 | 503.4 |
| C-np-3 | 567.9 | 506.0 | 2253.1 |
| C-rr-1 | 1850.5 | 1378.4 | 543.6 |
| C-rec-3 | 728.5 | 735.9 | 695.4 |
| C-np-3r | 1029.0 | 887.6 | 991.7 |

Not in any output: C-rr-4a (counted, never reached: a potentially superseding accepted transaction that already
depends on us; 1 and 3 in increment 3's 30s checks of ~3,000 runs each, at the old defaults; now 0 in ~10^6 runs: the baseline's `-keys 1`
excludes it structurally, see "Why C-rr-4a is unreached"); C-rr-2, C-rr-5/6,
C-np-4..6 and C-rec-8/8d have no case counter (branch events cover them, or the implementation lacks the path).

Reading:
- **Rarest reached, all modes**: C-rec-8b (a wait ending in invalidation: 160 / 6,957 / 182 occurrences), C-rec-8c
  (an inconclusive wait retried at a new ballot: 3,174 / 45,025 / 14), C-rec-9 (waiting on a privileged
  coordinator's own WP), C-rec-6b (an unwitnessed coordinator outside Q counted as a reject at the boundary). These
  are recovery decisions after waits and the privileged boundary clause: the parts of the proofs where RD2/RD3 and
  the wait rules are tight.
- **By mode**: guided reaches these 5-40x more often than directed per CPU-hour (8b 7.2k vs 0.2k, 8c 47k vs 3.2k).
  Caveat: with `-case-features true` guided search rewards `CASE:` features, so this measures guided search *with*
  case rewards, not guided search as benchmarked. The Scenario director reaches the waited cases least (8c 14 in
  total) but the normal-path cases (C-np-3 2.3M/h) most.
- **Never reached**: C-rr-4a, in all three modes.
- Candidate for D or A (not done here): a general mechanism that makes an accepted, potentially superseding
  transaction depend on the recovering one (C-rr-4a), and recoveries whose waits end in invalidation (C-rec-8b) in
  directed mode. Whether guided-with-case-features is worth a candidate needs the usual benchmark (Request 6's
  note); it changes guided runs only.

## Requests

- Request 6 (`BC-cases`, run by the coordinator) cannot give case counts: trials.tsv keeps only feature totals, and
  ParallelBench workers do not print the conformance summary (my specification error). Request 9 in `B-rules.md`
  replaces it: FaultBench, one process per mode.

None yet.

## Open questions

- (Answered in increment 4: C-qi-* use the ground truth, votes cast.) A variant against what the recovering
  coordinator could know (replies only) would separate "the proof's boundary" from "the decision's boundary"; not done.
