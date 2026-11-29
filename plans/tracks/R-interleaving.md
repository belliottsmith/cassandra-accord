# Track R: the interleaving model (catch-up of earlier rounds by protocol thresholds)

Owner: Track R (`worktrees/wt-R`, branch `track-R`). Status: **design for review by the user**; Track A implements
once it is accepted. It subsumes R's proposals 1 (keyed order within a part), 4 (knowledge-relative compositions,
with the hold) and 5 (fetch sources), from `plans/tracks/R-review.md` section 3. Measurement code: `QuorumAudit`
(`adfbc935`, and a branch summary in this session's commit). Bench: `bench/R-suspect/`.

Sources: the user's model as agreed (coordinator's brief to R, 2026-11-25), Track A's findings on proposal 4 at
legacy (`git show track-A:plans/tracks/A-control.md`, Results, "Proposal 4: findings for the joint design"), R's
review, and the protocol: `osdi26/recovery.tex` l.15-60 (fast-path recovery, the "pitfall"), the pseudocode
(`code/alg_recovery.tex`, `cond:fast`), `proof.tex` (`inv:fast-cond-rec`), and the implementation's rule
(`Shard.rejectsFastPath`/`acceptsFastPath`, `RecoveryTracker.inferFastPathDecision`, `Recover`'s privileged
coordinator rules).

**Held-out note.** While reading the implementation's recovery rule I saw two fault-switch sites by accident (a
`Faults.h2_*` branch in `Shard.fastQuorumSize`, and one in `Recover`'s `extraRejects`): my filter excluded
`activatedIf` but not those switches. I did not use them: every rule below comes from the paper and the non-fault
code paths, and nothing in the design refers to them. I report it so that the coordinator can judge.

**Revisions (session 7, 2026-11-27):** section 16, the order-diversity loss at A's screen. The cause is the
coordinator starts (anchors serialise transactions), not the compositions. Recommended: a concurrent start at 0.8,
and the see-X wait narrowed to the dissent case. Two points are flagged for the user.

**Revisions (session 5, 2026-11-26):** section 14, a review of Track A's implementation of steps 0-7. It covers
A's deviations, a diagnosis of the tail share with six experimental rules (75% → 27%), the arranged dissent, A's
design questions, and a prioritised list. Four points are flagged for the user.

**Revisions (session 4, 2026-11-25), after the user's answers:**
- 1.1 (new): composition and catch-up as one partition of the pending messages by destination, with a worked example.
- 2.2: SUSPECT_FAST kept as the lower boundary of the **unknown** state (confirmed separate), after a brief detour
  through "not ruled out" that the user reverted; the inference in the implementation's terms, with the n = 5
  example (Accept impossible); when more than r replies are recorded (multi-shard only, and the director can make
  it); both kinds at rf 3, 5 and 7, with unknown intervals and delivery levels; the **falsely suspected** state;
  electorate frequency under `-electorates 0.7` (CONFIRM unreachable for Unoptimised at the benchmark's rf).
- 2.4: inside levels renamed and ABOVE added.
- 4.4: every start anchored (coordinators and node faults too).
- 4.5: FALSE_SUSPECT as the favoured variant; CONFIRM conditional; invalidations included.
- 4.6: sources by a director-controlled `TopologySorter` (replaces FAIL/defer).
- 6: the drain agreed.
- 9.1-9.2: why confirmation never happens; audit on recorded replies.
- 10: variant and read-source weights.
- 12: step 0 (the sorter).
- 13: answers recorded; new questions 11-14.

Contents: 1 the model; 2 levels; 3 roles; 4 genes, keys and text; 5 resolution order; 6 tail and release; 7 what it
replaces; 8 how it avoids A's findings; 9 enactment measures; 10 default weights; 11 compatibility and the cleanup
pass; 12 implementation plan; 13 open questions.

---

## 1. The model in one page

Today a schedule places every part (a slot's early part, its late part, scattered recipients, probes, late replies,
slow replies) at an absolute **position** in [0, 1], and the director takes parts in position order. Interleaving
is therefore uniform over positions, and what one round knows of another depends on where two independently drawn
positions happen to fall. R's audit (review 2.2-2.3) and A's measurement of proposal 4 showed the consequence:
relations drawn on planned parts do not survive to what nodes know when they reply.

The new model has **no positions for messages**. Time advances by **round events**, and each round decides how far
the earlier rounds have progressed.

Terms:
- A **round** S is one protocol step of one flow: the requests one coordinator sends for one step (X's PreAccept, a
  recovery's BeginRecovery, a Commit, a fetch's CheckStatus...), to every shard the step addresses. Rounds are bound
  to slot genes as today (`bind`).
- A **pending message** is a sent, undelivered message whose fate is DELIVER: a request of an earlier round to a
  recipient outside that round's cut, or a reply not yet delivered. DROP and FAIL are decided by the round that sent
  the message (its own explicit fate) and never become pending.
- S's **round event** is the moment the director takes S's requests. At that moment it resolves, in this order
  (section 5): S's **cut** (the recipients S reaches now); S's **composition** (for the pending messages of earlier
  rounds to nodes in S's cut: P-first or S-first at each such node); the **catch-up** (for the other pending
  messages, requests and replies: delivered before S, with S, or after S); and the **order** of the deliveries so
  decided.
- **After S** is a **deferral**: the message stays pending and is decided again at the next round event. So the
  later round decides how far the earlier rounds' remainders have progressed.
- The amount delivered is stated as a **level**: a protocol threshold of the earlier round P (section 2), meaning
  "top P up to this level if it is not already there". A level that is already met is a **no-op**, and no-ops are
  counted. The levels are none, one, quorum-1, a minimal quorum, the fast quorum among electors (PreAccept), the
  suspect level SUSPECT_FAST (PreAccept), and all (at a low weight).
- **Replies** are pending messages like requests, decided by the same mechanism. A run-level mode delivers replies
  immediately instead.
- **Starts** of recoveries and fetches (and, proposed, of further coordinators and node faults) are **anchored**: a
  flow starts once an earlier round has reached a level, not at a position.
- The run is **work-conserving**: if anything waits on a deferred message and nothing else can proceed, the oldest
  deferral that something waits on is released, as a recorded tail event (section 6).

Round events are processed one at a time, in the order the rounds are sent. A round sent while another round's
decided deliveries are being enacted (e.g. a coordinator that heard a quorum during S's window sends its next round)
is queued and decided after S's window closes. So decisions never nest.

### 1.1 Composition and catch-up: one partition of the pending messages
Both concern **only pending messages** of earlier rounds P (sent, fate DELIVER, not yet delivered). At S's round
event they are partitioned **by destination**:
- to a **member of S's cut** (a request of P to that member; or a reply of P, when P's coordinator is a member): the
  **composition** decides it, P-first (delivered in S's window, before S's request at that member) or S-first (not
  before S's request there; it stays pending);
- to **any other node**: the **catch-up** decides it, before S, with S, or after S (deferred).

The user's reading is right, with four clarifications. (1) Messages already delivered are decided by neither: they are
the actual knowledge that S's cut ranks read (the cut decides *which* existing witnesses are in S's quorum; the
composition can only add to them). (2) A message left S-first or deferred is still pending, and the next round decides
it again: as a composition if that round's cut holds its destination, else as a catch-up. (3) The catch-up's level
for P counts P's total reach, including the composition's P-first deliveries. (4) S's own requests outside its cut
join the pending set at S, and are decided only by later rounds.

**Worked example** (one shard, n = 5, replicas c, n1..n4; c is X's coordinator).

| Event | Pending before it | Decision | Effect |
|---|---|---|---|
| X's Accept A (ballot 0), cut QUORUM-1 = {c, n1} | — | A to n2, n3, n4 join the pending set | c waits one short; then c crashes (`crash=AC#0:after`) |
| R's BeginRecovery B at n4 (anchor `X/AC#0:del:ONE`), cut QUORUM = {n4, n2, n3} (rank head `!WITNESS(A)`) | A→n2, A→n3, A→n4 (all to members) | **composition**, inside level ONE: P-first at n2 (rank), S-first at n3 and n4. The catch-up has nothing of A to decide: no pending A outside the cut. B to c and n1 join the pending set | Q = {n4, n2, n3} with exactly one acceptor at ballot 0 (n2): the recovery must re-propose A's executeAt (`RECOVER_FOUND_ACCEPTED`) |
| R's Accept A' (ballot b), cut QUORUM = {n4, n2, n1} | A→n3, A→n4, B→c, B→n1 | **composition** for the members: A→n4 (P-first: n4 then NACKs the old Accept; it promised b), B→n1 (S-first: n1 sees A' before B). **Catch-up** for the rest: A→n3 at level ALL, placed with A' (A's reach was {c, n1, n2}, so ALL delivers it; n3 rejects it, having promised b); B→c at NONE (deferred, c is down) | the old Accept's remainder reaches the replicas only after their promises |

Every decision in the example is about a message the director holds, and each is counted at the level it names.

What the model buys:
- Every statement is about **actual knowledge**: a level counts deliveries that have happened (or are decided in
  this round event), never planned parts.
- Every constraint is on **deliveries the director holds**, so it can always be kept (A's finding 1).
- The vocabulary is the protocol's: thresholds and roles, the same for cuts, catch-up, compositions, starts, fetch
  sources and pivots.

---

## 2. Levels: exact definitions per round kind, with electorates

### 2.1 Notation (per shard of the round, in the round's epoch)
- n = rf: the shard's replicas; f = n − r, where r = `recoveryQuorumSize` (= `slowQuorumSize` unless replicas are hard
  removed); q = `slowQuorumSize`.
- E: the fast-path electorate (`fastPathElectorateSize` = |E|; `notInFastPath` = the m = n − |E| non-electors). The
  implementation requires |E| ≥ r (`Shard.fastQuorumSize`).
- fq = `fastQuorumSize(txnId)`, which depends on the transaction's `FastPath`: d = 1 (Unoptimised), 0 (privileged
  coordinator without deps), −1 (privileged with deps); fq = max(⌊(d + |E| + n − r + 1)/2⌋, ⌊n/2⌋ + 1).
- e = |E| − fq: the elector slack (`rejectsFastPath`: more than e rejecting electors exclude the fast path).
- priv = 1 if X has a privileged coordinator, else 0.
- A level counts **deliveries per shard**: the shard's replicas that the round's message has reached (a node in two
  shards counts in each). The coordinator's own message to itself counts as delivered when the round is sent (as
  `QuorumAudit`'s F does). For reply levels, the count is the replies delivered to the round's coordinator.
- Levels on electors count only members of E, and the top-up then delivers to electors only.

### 2.2 The recovery's fast-path rule, and SUSPECT_FAST

The implementation's rule (`RecoveryTracker.inferFastPathDecision`, `Recover`), per shard of the current epoch,
for a recovery quorum Q (r replies per shard, or more, below):
- an elector of Q **accepts** if it pre-accepted X with t0 before it answered (for a privileged coordinator, by its
  own vote rule), and **rejects** otherwise; non-electors count neither way;
- for priv = 1: if X's coordinator is in Q, the fast path is **ruled out** (`RECOVER_REJECT_COORDINATOR_IN_QUORUM`);
  otherwise the coordinator's vote counts as one more accept if some member of Q reports it, and as one more reject
  if none does;
- a superseding transaction reported by Q, or a later privileged coordinator outside Q that is an elector and did
  not witness X, adds rejects (`supersedingRejects`, `extraRejects`); the director does not control these (they are
  "hidden dissent", section 9);
- **ruled out** if rejects > e; **confirmed** if accepts ≥ fq; otherwise **unknown**: the recovery can neither
  confirm nor exclude the fast path, and proposes t0 subject to the superseding and waiting rules.

**Q's size, and when more than r replies are recorded.** `Recover.onSuccessInternal` records every reply in the
tracker. As soon as `recordSuccess` returns Success (every shard has r replies, `hasReachedQuorum`), `recover()` runs
synchronously: it calls `finishOks()` and reaches the inference in the same call. So:
- **For a single shard, exactly r replies are recorded.** The r-th success triggers the inference, and no later
  reply counts. The recovery's own node is one of the r (it replies to itself locally).
- **In a multi-shard recovery, a shard can record more than r.** A shard that reached r early keeps recording replies
  while another shard is still short.
  - The director *can* make this happen under LEVELLED replies: per-shard reply levels (4.7), e.g. shard A at ALL and
    shard B at QUORUM, with B's last reply ordered last.
  - With more than r recorded replies, CONFIRM becomes possible where it is not at r (below).
- `QuorumAudit`'s Q ("the replies heard by the next round") can exceed r even for one shard. It therefore overstates
  "confirmed" (section 9.1), and the audit extension uses the recorded replies instead (9.2).

**Definition: SUSPECT_FAST is the lower boundary of the unknown state** (the user's choice, 2026-11-25; also this
note's original formulation). It is the fewest fast votes inside Q at which the recovery can neither confirm nor
rule out the fast path. **Confirmed** is a separate state with its own boundary, CONFIRM.

The inference, rephrased in the implementation's terms. Per shard, `RecoveryTracker.inferFastPathDecision` counts the
fast-path accepts and rejects among the replies recorded (electors only), plus a privileged coordinator's own vote:
- it returns **Reject** if rejects > |E| − fq = e;
- it returns **Accept** only if accepts ≥ fq in every shard;
- otherwise it returns **Unknown**.

**Worked example (n = 5, full electorate, Unoptimised).** fq = 4, e = 1, r = 3. Exactly 3 replies are recorded, so
accepts ≤ 3 < 4, and **Accept is impossible**. The outcomes are:
- **Reject**, if 2 or 3 of the 3 rejects (non-t0 voters, or electors that had not voted when they promised);
- **Unknown**, if 0 or 1 rejects, i.e. 2 or 3 fast votes inside Q.

So the unknown interval is v ∈ [2, 3], SUSPECT_FAST = 2, and the shard can never confirm. The same holds whenever fq
exceeds the replies recorded. With the full electorate that is the normal case (n = 7: fq = 6 > r = 4).

**Derivation, both kinds.** Let v be the fast votes among Q's electors, and m the non-electors (a privileged
coordinator is always an elector replica, by `SupportsPrivilegedFastPath`).
- Q holds at least r − m electors, so its rejects are at least r − m − v. "Not rejected" therefore needs
  v ≥ r − m − e = fq − f, with every non-elector in Q.
- **Unoptimised:** accepts = v. The state is unknown for v ∈ [fq − f, min(fq − 1, r − m)], so **SUSPECT_FAST =
  fq − f** votes inside Q. As a delivery level of X's PreAccept, that is fq − f electors, counting X's coordinator's
  local vote if it is an elector replica (it may sit in Q).
- **Privileged (priv = 1):** X's coordinator must be outside Q (else Reject). It is always informed first, and Q's
  voters report its vote, which adds one accept: accepts = v + 1. The state is unknown for
  v ∈ [fq − f, min(fq − 2, r − m)].
  - So SUSPECT_FAST = fq − f votes inside Q, and fq − f + 1 deliveries **counting the coordinator**.
  - It is **void when the interval is empty**: at f = 1 (rf = 3), every quorum that is not rejected is confirmed.
- This is the paper's `cond:fast` (recovery.tex l.38): with e_p = n − fq = m + e, "|Q| − e_p pre-accepted t0" is
  v ≥ r − m − e. It also equals `QuorumAudit.suspectFast`'s max(1, r − m − e), where the max is only a guard.

**Values at the electorates the harness generates.** The harness shrinks an electorate only to sizes |E| > fq
(`EpochChanges.minElectorateSize`, with the with-deps fast quorum for privileged configs). The table gives
SUSPECT_FAST as votes inside Q, the unknown interval, and the **delivery level** (votes + priv), at r recorded
replies:

| n, r, f | |E| | Unoptimised: fq, e; SUSPECT_FAST; unknown v; deliveries | Privileged without deps: same | Privileged with deps: same |
|---|---|---|---|---|
| 3, 2, 1 | 3 | 3, 0; **2**; [2, 2]; 2 | 2, 1; void (no unknown state) | 2, 1; void |
| 5, 3, 2 | 5 | 4, 1; **2**; [2, 3]; 2 | 4, 1; **2**; [2, 2]; 3 | 3, 2; **1**; [1, 1]; 2 |
| 5, 3, 2 | 4 (privileged only) | — | 3, 1; **1**; [1, 1]; 2 | 3, 1; **1**; [1, 1]; 2 |
| 7, 4, 3 | 7 | 6, 1; **3**; [3, 4]; 3 | 5, 2; **2**; [2, 3]; 3 | 5, 2; **2**; [2, 3]; 3 |
| 7, 4, 3 | 6 | 5, 1; **2**; [2, 3]; 2 | 5, 1; **2**; [2, 3]; 3 | 4, 2; **1**; [1, 2]; 2 |
| 7, 4, 3 | 5 (privileged only) | — | 4, 1; **1**; [1, 2]; 2 | 4, 1; **1**; [1, 2]; 2 |

The two kinds differ, more so at larger quorums:
- **The delivery level.** A privileged transaction needs one more delivery (its coordinator, informed first), and
  its quorum must avoid the coordinator.
- **The width of the unknown interval.** At n = 5 with the full electorate it is two votes wide for Unoptimised, but a
  single value for privileged. At n = 7, priv with deps on a 6-elector shard is unknown at 1 or 2 votes, where
  Unoptimised needs 2 or 3.
- **The rf = 3 example** is only where privileged's interval vanishes.

**The boundaries, as levels inside Q (2.4) and variants (4.5):**
- SUSPECT: v = SUSPECT_FAST;
- EXCLUDE: v = SUSPECT_FAST − 1, rejected by a single reject;
- ABOVE: the top of the unknown interval, if it is wider than one value;
- CONFIRM: accepts = fq, i.e. v = fq − priv.
  - CONFIRM needs fq − priv voters among Q's recorded electors. That is **impossible for Unoptimised at r recorded
    replies at every electorate the harness generates** (fq > r in every Unoptimised row above).
  - It is possible for privileged transactions (e.g. n = 5, |E| = 5, fq = 4: three voters outside the coordinator,
    plus its vote).
  - For Unoptimised it is possible only through a multi-shard Q above r, or at even rf (e.g. n = 6, |E| = 5, fq = 4 =
    r).
  - Its weight is therefore **conditional**: drawn only where possible, per shard, and otherwise renormalised away,
    with the void counted.

**Falsely suspected (the user's main interest).** The state is unknown, but the fast path was in fact impossible:
more than e electors of the shard could not have voted t0. Q sees at most e rejects, so the dissent is **hidden
outside Q**. Its sources, both controllable through the order of deliveries at electors outside Q:
- **a later conflicting transaction first.** Y, with a higher t0, reaches the elector before X's PreAccept, so the
  elector votes X a later executeAt. This is `QuorumAudit`'s "hidden dissent": 251 of 1,427 unknown quorums in the
  baseline;
- **another ballot's promise first.** An earlier or competing recovery's BeginRecovery reaches the elector before X's
  PreAccept, so the elector can no longer vote for X at ballot 0.

Its boundary: SUSPECT_FAST votes inside Q, and exactly e + 1 − (the rejects inside Q) dissenters outside Q, i.e. the
fast path impossible by a single elector. The feature in 4.5 targets it.

**Electorate frequency under `-electorates 0.7`.** The chance of shrinking an electorate is 0.7 per shard, where a
shrink is possible:
- Unoptimised (e.g. `control`): rf 5 is never shrunk (no |E| < 5 has |E| > fq); rf 7 is shrunk to |E| = 6.
  - With the benchmark's rf mix 5, 5, 5, 7, about 17% of shards have a non-elector (0.25 × 0.7).
  - Even then fq = 5 > r = 4, so a reduced electorate never makes CONFIRM reachable for Unoptimised.
- Privileged configs: rf 5 is shrunk to |E| = 4, and rf 7 to 5 or 6, each with chance 0.7.
- So NON_ELECTOR is a minority role in every config (cf. A's finding 4), and role draws must be conditional on
  presence (3.3).

### 2.3 Levels of a round's total reach (catch-up, anchors), per round kind

"Top up to L" delivers pending requests of P until P's count reaches L; already at L or above is a no-op.

| Level | PreAccept (X's coordinator) | Accept (any ballot) | Commit / Stable | Apply | BeginRecovery / BeginInvalidation | CheckStatus, reads, other aux |
|---|---|---|---|---|---|---|
| NONE | nothing (defer all) | same | same | same | same | same |
| ONE | 1 replica | 1 | 1 (some node knows the decision) | 1 | 1 promise | 1 |
| QUORUM-1 | q − 1 | q − 1 | f (= q − 1 at odd n): the most a decision can reach while some recovery quorum misses it | q − 1 | r − 1 | — |
| QUORUM | q (a slow-path quorum) | q | f + 1: every recovery quorum meets the decision | q | r | — |
| SUSPECT_FAST | fq − f electors (Unoptimised, counting the coordinator's local vote); fq − f + 1 counting the coordinator (priv; void at rf 3); table in 2.2 | — | — | — | — | — |
| FAST | fq electors (a fast quorum, counting the coordinator's local vote if an elector replica) | — | — | — | — | — |
| ALL | every replica | every replica | every replica | every replica | every replica | every recipient |

At odd n (the benchmark's rf 5 and 7), q = r = f + 1, so Commit's QUORUM-1/QUORUM coincide with q − 1/q; at even n
they differ, and the Commit column's definitions (f and f + 1) are the ones the recovery proof needs.

### 2.4 Levels inside S's cut (compositions)

A composition states what S's cut knows of P when its members reply. Its level counts the members of S's cut (per
shard) that have received P before S: |C_S ∩ K_P|, where K_P is P's actual reach.

| Level (inside C_S) | Meaning | Applies to |
|---|---|---|
| NONE | S-first at every member with P pending | all pairs |
| ONE | one member knows P | all pairs (e.g. a recovery straddling a decision: one member of Q knows the commit) |
| SUSPECT_FAST | exactly SUSPECT_FAST electors of C_S voted (2.2), the rest are non-voters: the lower boundary of unknown | S a BeginRecovery/BeginInvalidation, P X's PreAccept |
| EXCLUDE | e + 1 non-voting electors in C_S (the fast path just ruled out) | same |
| CONFIRM | fq − priv electors of C_S voted (a separate state, confirmed) | same, only where possible (2.2; never for Unoptimised at r recorded replies) |
| ABOVE | the top of the unknown interval, if wider than one value | same |
| QUORUM-1 | all members but one know P | all pairs |
| ALL | P-first at every member with P pending | all pairs |

The cut (section 4.4) chooses which members are witnesses of P already; the composition can only add knowledge
(P-first deliveries). So an exact inside level such as SUSPECT_FAST needs a cut that holds at most SUSPECT_FAST existing
witnesses: the dedicated recovery feature (4.5) chooses that cut.

### 2.5 Reply levels
For S's own replies, and for pending replies of earlier rounds: NONE, ONE, QUORUM-1 (the coordinator stalls one
short), QUORUM (exactly what its tracker needs: r, q or fq per kind), FAST (PreAccept: fq electors' replies), ALL.

### 2.6 No-ops, shortfalls and voids (counted, per level and round kind)
- **no-op**: already at or above the level;
- **short**: fewer pending messages than the level needs (drops, fails, crashes); everything pending is delivered;
- **void**: the level is undefined for the pair (e.g. SUSPECT_FAST for a non-recovery S, CONFIRM where impossible,
  an empty unknown interval); the draw falls back to the next lower level, so that a void is never silent.

---

## 3. Roles: one vocabulary

Every choice of *who* (cut members, which pending messages top a level up, which shared nodes are P-first, start
nodes, fetch sources, pivots) is a **rank** over role predicates, evaluated on actual state at the decision.

### 3.1 Predicates (for a node v in a shard of round S; P an earlier round)
| Group | Predicates | Notes |
|---|---|---|
| position | `S_COORD` (v is S's coordinator), `P_COORD` (P's coordinator), `X_COORD` (X's original coordinator), `Y_COORD` (the coordinator of a conflicting transaction Y, chosen as `placeNode` chooses Y) | for a recovery S of X, P_COORD may be X's coordinator or an earlier recovery's |
| electorate | `ELECTOR`, `NON_ELECTOR` | of the shard, in the epoch the round uses |
| knowledge of P | `WITNESS(P)` (P's request delivered to v), `REPLIED(P)` (v's reply to P sent), `HEARD(P)` (v = P's coordinator and it has received the reply in question) | actual, from `Parts` rounds, never planned parts |
| knowledge of X | `VOTED(X)` (X's PreAccept delivered), `ACCEPTED(X, latest)` / `ACCEPTED(X, older)`, `DECIDED(X)` (a Commit, Stable or Apply of X delivered), `PROMISED(X, b)` (a BeginRecovery/BeginInvalidation at ballot b delivered) | the reference sets of proposal 4, made actual |
| knowledge of Y | `VOTED(Y)`, and `ORDER(X<Y)` / `ORDER(Y<X)` (which PreAccept v received first) | the order relation of Q6/Q13 |
| cut | `IN_CUT(S)`, `OUT_CUT(S)` | known once S's cut resolves (step 1) |

### 3.2 Ranks
A rank is an ordered list of at most three predicates (conjunctions allowed, e.g. `ELECTOR & !VOTED(X)`), each with
an optional count. Nodes are ordered by the first predicate they satisfy, then by a keyed per-node hash
(`mix(seed, node id)`), so that a node's place does not move when another node's role changes. A rank's tail is
always "everyone else", so a rank never empties a choice.

### 3.3 Drawn among present roles
A role is drawn only among the predicates that some candidate satisfies at the decision (as `-schedule-start-at role`
already does); the weights of absent roles are renormalised over the present ones. A role absent at every candidate
counts as **void-absent** (a diagnostic), never as a silent fallback. This answers A's finding 4 (NON_ELECTOR void in
61% of runs, OWN_COORDINATOR in 55%).

### 3.4 Uses
| Use | Rank over | Default head roles (weights in section 10) |
|---|---|---|
| S's cut | S's recipients | ANY, ELECTOR, NON_ELECTOR, P_COORD/X_COORD, WITNESS(latest P), !WITNESS(latest P) |
| catch-up top-up | destinations of P's pending messages (outside the cut) | ANY, ELECTOR (forced for elector levels), X_COORD, Y_COORD |
| composition | members of S's cut with P pending | ANY, ELECTOR, NON_ELECTOR, P_COORD |
| start node (placement) | reachable replicas | A's roles, rewritten: Y_COORD; `VOTED(X) & VOTED(Y)`; `VOTED(X) & !VOTED(Y)`; `VOTED(Y) & !VOTED(X)`; neither (Invalidate only) |
| fetch source | the replicas the implementation addresses | `DECIDED(X)`, `VOTED(X) & !DECIDED(X)`, `ACCEPTED(X, older)`, `!VOTED(X)`, ANY |
| pivot | (a composition at level ONE restricted to a role) | as composition |

---

## 4. The gene model, keys and text form

### 4.1 Run-level genes (the model, the modes' weights)
- `delivery LEVELS | POSITIONS`: the model. Absent means POSITIONS (legacy: today's positions, late parts, scatter,
  blending, relations, holds, slow replies), so that every schedule written before replays.
- `replies IMMEDIATE | LEVELLED` (drawn per run, `replyImmediateChance`): IMMEDIATE delivers every reply as it is
  produced (S's reply level and reply catch-up are then inert); LEVELLED applies reply levels.
- **Named weights**, all parameters (`Schedule.Options`, CLI, text only when not default): `modeWeights`,
  `levelWeights[mode][kind(P)][side][scope]`, `insideLevelWeights`, `replyLevelWeights`, `kindActivity[kind(S)]`,
  `placeWeights` (before/with), `suspectChance` and `suspectVariantWeights`, `anchorWeights`, `roleWeights[use]`,
  `fetchSourceWeights`. Meta-randomisation (`Meta`) may perturb each vector per run, as for today's groups.

### 4.2 Per-slot genes (round S)
| Gene | Values | Replaces |
|---|---|---|
| `cut` | a level (ONE, QUORUM-1, QUORUM, FAST for PreAccept, ALL) or RANDOM:fraction; a cut seed; a rank head (3.4) | shape/fraction/fastQuorum; the order seed's role in forming the early part; selectors, stances, probes (a cut ONE with a role) |
| `fate` | DELIVER / DROP / FAIL for the recipients outside the cut; optionally per recipient (`fates=`) | lateFate; scatterFates |
| `mode` | a named mode (4.3) and a mode seed | relations, holds, the late part's and scattered parts' positions |
| `ord` | an order seed (separate from the cut seed) | the runtime stream in `take()` (proposal 1) |
| `reply` | S's own reply level (2.5) | lateReply, slow replies |
| `suspect` | for a recovery's or invalidation's first round: the dedicated feature (4.5) and its variant | — |
| `shards=` | per-shard cut and fate (as today), and per-shard level draws (4.7) | — |
| `cu.<P>=` | explicit overrides of single (S, P) draws, written by Extraction, Minimisation and the LEVEL mutation | waves (for new reproducers) |

`kindActivity[kind(S)]` is the chance that S's mode is anything but QUIET: high for a recovery's first round and
for PreAccept, lower for Commit and Apply, low for fetches, reads and retries (section 10), so that auxiliary rounds
involve earlier rounds less often.

### 4.3 Modes (per S) and keyed draws (per S, P)
| Mode | Composition (in cut) | Catch-up (out of cut, and replies) |
|---|---|---|
| QUIET | NONE (S-first at shared nodes) | NONE (everything stays deferred) |
| LOCAL | drawn | NONE |
| REMOTE | NONE | drawn |
| FULL | drawn | drawn |
| DRAIN | ALL | ALL (S comes after everything earlier) |

For each earlier round P with pending messages at S's round event, and each side (requests, replies) and scope (in,
out) the mode draws, one level is drawn from `levelWeights[mode][kind(P)][side][scope]` by the keyed draw

    mix(modeSeed(S), key(P), side, scope, shard)

and, for out-of-cut deliveries, a placement (before S / with S) from `placeWeights`, keyed the same way. The draw
depends only on S's seed and P's key: mutating S changes only S's draws, and mutating P's genes changes no key.

**Keys.** A round's key is its flow's label (as today: `T0`, `T0.R1`, `T0.W`, adhoc `A3`) and its step by kind and
occurrence (`PA#0`, `AC#0`, `AC#1`, `CM#0`, `AP#0`, `BR#0`, `CS#2`...), e.g. `T0/AC#0`. Occurrence within a kind is
stable when a flow gains or loses a round of another kind (a fast path turning slow keeps `T0/CM#0`), which a plain
step index would not be. A shard's key is its index in the transaction's route shard order.

### 4.4 Anchors (starts relative to levels)
A flow's start gene is `anchor=<round key>:<side>:<level>[:<shard>]`: the flow starts at the first moment the named
round has reached the level (delivered requests, or replies heard), in the named shard, in every shard (`all`) or
in some shard (`any`). The start is then queued as a round event (its first round). If the named round is never
sent (e.g. `AC#0` of a fast path), the anchor falls back along the flow's kind order (PA, AC, CM, AP) to the latest
round sent, and the fallback is counted. An anchor whose level is reached only through a deferral release is
counted separately (section 6).
- Recoveries and invalidations: anchored on X's rounds (the default weights put SUSPECT_FAST and the decision rounds
  first; section 10).
- Fetches: anchored on the round of the phase the fetch was planned for (replacing `fetchGate`; `fetchChances` by
  phase stay as the chance a fetch is planned at a phase).
- Coordinators after the first, and node faults (agreed by the user, open question 1): Y anchored on an earlier
  transaction's round at a level (e.g. `T0/PA#0:del:ONE`), so that conflicting transactions overlap at chosen protocol
  points; a fault's isolate and heal each anchored on a round. The first coordinator starts the run. No position
  remains in the model.

### 4.5 The dedicated recovery feature: a quorum at the boundaries of the fast-path inference
The user ranks first the state in which a recovery can neither confirm nor exclude the fast path, and above all the
case where it **falsely suspects** a fast path that was in fact impossible (2.2). Invalidations get the feature too
(the answer to open question 3). With
chance `suspectChance`, per recovery or invalidation and keyed by its label, the flow's first round S
(BeginRecovery or BeginInvalidation) gets the following:
- **anchor** `X/PA#0:del:SUSPECT_FAST`, unless its own anchor gene is already later, so that the votes exist;
- **cut**: the rank `[NON_ELECTOR (admissible), ELECTOR & VOTED(X) up to k, ELECTOR & !VOTED(X)]`, filled to r, with
  X's coordinator excluded if priv = 1. Which voters fill the k places is drawn by `roleWeights[suspect]` (X_COORD
  for Unoptimised X, Y_COORD, `ORDER(Y<X)` voters, ANY);
- **composition** for X's PreAccept: S-first at every member that has not voted, so that no member votes before it
  replies; and P-first top-up to k if fewer than k members have voted (from pending PreAccepts to electors of the
  cut);
- **reply level** QUORUM for S, so that Q is the cut (the other members' requests stay pending), and, for CONFIRM,
  S-first for X's Commit and Stable at Q's members (otherwise the recovery finds the decision first, 9.1);
- **k by the variant** (2.2):
  - **FALSE_SUSPECT**, the user's main target: k = SUSPECT_FAST inside Q, and **hidden dissent outside Q**, i.e.
    exactly e + 1 − j electors outside Q that cannot vote t0, where j is the number of rejects inside Q. Built from
    the director's own levers:
    - for "a later conflict first": a conflicting Y whose start is anchored on X's PreAccept (`X/PA#0:del:ONE` or
      `SUSPECT_FAST`). Y's PreAccept composition is S-first (Y before X) at the chosen electors outside the
      recovery's planned quorum: the rank `ELECTOR & !VOTED(X)` first. Y gets a higher t0 when its coordinator
      starts later, which the anchor makes likely but not certain; the audit counts whether the dissent held;
    - for "another ballot's promise first": an earlier or competing recovery's BeginRecovery delivered before X's
      PreAccept at those electors (the composition of that recovery's first round against X's PreAccept, S-first);
    - the recovery's cut then takes SUSPECT_FAST voters and non-electors as above, and avoids the dissenters
      (`!ORDER(Y<X)`, `!PROMISED(X, other)` ranked first).
  - **SUSPECT**: k = SUSPECT_FAST, with no dissent arranged (whether the fast path was possible is then by chance);
  - **ABOVE**: k at the top of the unknown interval, where it is wider than one value (2.2);
  - **EXCLUDE**: k = SUSPECT_FAST − 1, rejected by a single reject;
  - **CONFIRM**: k = fq − priv. It is **conditional**, drawn only where 2.2 says it is possible for that shard: never
    for Unoptimised single-shard recoveries at the benchmark's rf and electorates, but for privileged transactions,
    or a multi-shard Q with more than r recorded replies. Elsewhere it is renormalised away, and the void is counted.
    CONFIRM also needs S-first for X's Commit and Stable at Q's members (otherwise the recovery finds the decision
    first, 9.1).
  - Weights: FALSE_SUSPECT 0.4, SUSPECT 0.15, ABOVE 0.1, EXCLUDE 0.15, CONFIRM 0.2 (renormalised where void).
- **For invalidations**, the same quorum decides `isSafeToInvalidate`: EXCLUDE lets the invalidation proceed (that
  shard rules the fast path out), and SUSPECT or CONFIRM makes it fall back to recovery.
- **Per shard** for multi-key transactions, with the variant drawn per shard (keyed), so that one shard can be
  unknown while another is ruled out.
- **Counted:** drawn, enacted exactly (the audit's state equals the variant's; for FALSE_SUSPECT, the protocol's
  Unknown with dissent > e in truth), partial (not enough non-voters, voters or dissenters at the round event), void
  (CONFIRM impossible, ABOVE equal to SUSPECT), and dissent lost (Y's t0 not higher).

Nothing in the feature refers to a fault. It is the protocol's own case split (ruled out / unknown / confirmed) at
its boundaries, which the director otherwise reaches only by chance, or never (CONFIRM, 9.1).

### 4.6 Sources: a director-controlled TopologySorter (revised, the user's proposal)
The earlier draft directed a fetch by FAILing or deferring the implementation's other targets. The user asks why we
do not supply a `TopologySorter` that picks the source, since we control the fetch. Assessed from the code:

**What goes through the sorter.** `TopologySorter` has `compare(node1, node2, ShardSelection)` (the least preferable
sorts first) and `status(node)`. Each node gets a `TopologySorter.Supplier` at construction (`TopologyManager`), and
each `Topologies` (one per coordination, `Topologies.Single`/`Multi`) takes an instance from `Supplier.get`. The
simulation supplies `SizeOfIntersectionSorter`: nodes covering more of the shards still to read sort later, i.e. are
preferred.
- **`compare` has one caller**, `ReadTracker.trySendMore`. It sorts the candidates, contacts them from the end until
  the shards to read are covered, and sorts again after each failure or insufficient reply. `ReadTracker` serves
  `ReadCoordinator` and its subclasses: `ExecuteTxn` (the coordinator's reads), `ExecuteEphemeralRead`,
  `CheckShards` (the CheckStatus family behind fetches), and `SynchronousRecoverAwait` (a recovery waiting on another
  transaction).
- **`status` is called everywhere**: `AbstractCoordination.contact`, used by PreAccept, Accept, NotAccept,
  BeginRecovery and BeginInvalidation, as well as `Stabilise` (the commit kind per node), `Node`'s send helpers and
  `filterAndRecordUnreadable`. A non-HEALTHY status changes *what* is sent (e.g. no PreAccept to a node unable to
  calculate deps). The director's sorter therefore returns HEALTHY, as today. Degraded nodes would be a separate
  protocol-level feature (open question 12).
- **Broadcast rounds do not sort.** Commit, Stabilise, Apply, InformDurable, Persist, Accept, PreAccept and
  BeginRecovery address every replica, and who hears first is the cut's business.

So the sorter makes **source choice a general feature for every "ask one replica, then the next" coordination**:
reads, ephemeral reads, fetches and recovery awaits, and for nothing else. Today the choice has an id bias: the sort
is stable, so among nodes with equal coverage the highest id is asked first. That is the same kind of inconsistency
as the review's I6.

**How the sorter knows the flow and round.** `compare` receives nodes and shards, no transaction. The options:
1. **The event being processed (recommended).** The simulation is single-threaded, and every coordination's code runs
   inside an event the director takes: a delivery, a reply, a task, a start or a timeout.
   - Before releasing an event, the director publishes its context: the node, the transaction, and the flow and round
     it serves.
   - The sorter is one instance per node (from the node's supplier), so it knows its node. It binds to the published
     context in `Supplier.get(topologies)`, i.e. when the coordination builds its `Topologies`, and otherwise reads
     the context at `compare` time.
   - **Validation:** when the resulting request is sent, the director checks that its transaction and kind match the
     context the sorter used. Mismatches are counted.
   - Track A's first check: that coordination callbacks run inside director-taken events. Tasks on a node's executor
     are director-taken too, and carry their transaction.
2. Identify the round after the fact, from the request sent, and fail or defer the others. This is the earlier
   draft; it cannot change the order, only override it, so it is rejected.
3. Pass the `TxnId` to the sorter. That is an API change in protocol code, out of our scope.

**Design.**
- `compare(a, b, shards)` orders by the round's **rank** over source roles (3.4; most preferred last), then by shard
  coverage (as `SizeOfIntersectionSorter`, so a multi-shard read stays minimal), then by a keyed hash
  mix(seed, node id) instead of the id order. Without a context (an unscheduled coordination, or a mismatch) it
  delegates to `SizeOfIntersectionSorter` exactly.
- Genes: per sorted round, a slot token `src=<rank head>:<seed>`, drawn from its own stream. The head roles per kind:
  - fetches (`fetchSourceWeights`): `DECIDED(X)`, `VOTED(X) & !DECIDED(X)`, `ACCEPTED(X, older)`, `!VOTED(X)`, ANY;
  - reads (`readSourceWeights`): X_COORD (a local read), `STABLE(X)` / `!STABLE(X)` at the replica, ANY;
  - recovery awaits: `DECIDED(Y)`, `!DECIDED(Y)`, ANY.
- **Retries follow the rank.** If the first source FAILs (an explicit fate) or replies insufficiently, `ReadTracker`
  sorts again and asks the rank's next node. So FAIL stays a fate of its own and is no longer a means of steering.
- The round's cut is then the chosen source, and its fate and reply level apply as for any round. The
  per-(transaction, node, phase) fetch draw becomes a keyed gene with a mutation (A's note: `fetchSeed` had none).

**Fingerprint and compatibility.**
- Option `-schedule-sources sorter | implementation`. The legacy value `implementation` keeps the supplier's sorter
  and gives identical Fingerprints. `sources SORTER` is printed in the schedule text when on, and its absence maps to
  legacy in `legacyScheduleArgs`.
- With `sorter` on and every head ANY, the keyed hash replaces the id ties, so the Fingerprint changes. ANY with id
  ties would be the no-op setting, for a check.
- The supplier is installed where `DirectedBurn` builds the cluster (harness code, the only change outside the
  schedule package). The Scenario director and `BurnTest` keep `SizeOfIntersectionSorter`.
- The sorter is independent of `delivery LEVELS`. It can be built and adopted first (it also serves POSITIONS), which
  makes it a cheap early step (section 12).

### 4.7 Per shard
- Cuts and fates per shard, as today (`shards=`, `perShardChance`).
- Levels per shard: each shard's count must reach the level. With `perShardChance`, a shard after the first draws its
  own level (key with the shard index); otherwise it uses shard 0's draw, so single-shard rounds are unchanged.
- Compositions and the suspect feature per shard, as in 4.5.
- Anchors name a shard, `all`, or `any` (4.4), so that a recovery can start once a decision has reached a quorum of
  one shard but not another (Q8, C-rr-4a).

### 4.8 Text form
```
delivery LEVELS
replies LEVELLED
weights modeWeights=0.15,0.2,0.2,0.4,0.05 suspectChance=0.35        (only the non-default ones)
flow T0 COORD crash=AC#0:after
  slot PA#0 cut=FAST:9f21c3:ANY fate=DELIVER mode=FULL:77a0 ord=31d4 reply=QUORUM
  slot CM#0 cut=QUORUM:0be1:ANY fate=DROP mode=QUIET:0 ord=c0de reply=ALL shards=ONE:0:DELIVER
flow T0.R1 REC anchor=T0/PA#0:del:SUSPECT_FAST place=VOTED_X_ONLY:2
  slot BR#0 cut=QUORUM:4411:ANY suspect=SUSPECT mode=LOCAL:5e5e ord=aa01 reply=QUORUM cu.T0/PA#0=in:SUSPECT_FAST
```
Tokens parse and mutate like today's slot tokens; absent tokens take their defaults; the legacy tokens (positions,
`rel=`, `scatter=`, `lateReply=`, probes, selectors) parse only under `delivery POSITIONS`.

### 4.9 Mutation operators
CUT (level, seed or rank head of one slot), MODE (one slot's mode or seed), LEVEL (one (S, P, side, scope) override:
one step along the level ladder, or set), ORDER (one order seed), REPLY (one reply level, one step), ANCHOR (the
anchor round, one step of level, or the side), SUSPECT (toggle, or the variant), FATE (as today), WEIGHTS (meta, one
named vector). The ladder for LEVEL and ANCHOR is the kind's column in 2.3, so a mutation moves by one protocol
threshold.

---

## 5. Resolution order within a round, and why it has no circularity

State before S's round event: the delivered history (who received and replied to what, actual), the pending set Π
(each message with its round key, destination, side, and **age**: the round event at which it was first deferred),
the anchors still waiting, and the queue of round events.

| Step | Reads | Decides |
|---|---|---|
| 1. **Cut** | S's recipients (known when S is sent), the topology and electorates, actual knowledge (3.1), S's cut genes and suspect gene | C_S per shard. S's other recipients get S's fate: DELIVER joins Π (age = S); DROP is dropped (timeout later); FAIL fails now |
| 2. **Composition** | C_S, actual knowledge, Π restricted to destinations in C_S (requests of P to members; replies of P when P's coordinator is a member), S's mode draws | per shared (P, member): **P-first** (delivered in this window, before S at that member) until the inside level is met; **S-first** for the rest (stays in Π, not delivered before S's request at that member) |
| 3. **Catch-up** | C_S, actual knowledge **plus step 2's P-first deliveries**, Π outside C_S, the mode draws | per P: deliveries (ranked, 3.4) until P's total level is met, each placed **before S** or **with S**; the rest stays in Π (deferred). Reply levels are thresholds applied online in step 4 |
| 4. **Order and enactment** | all decisions above, S's order seed | the window's sequence: the before-group, then S's cut requests interleaved with the P-first and with-S deliveries by keyed priority mix(ord, round key, destination, side), respecting the constraints below; then replies as they are produced, in keyed priority, until each reply level (S's own, and each P's reply catch-up) is met; the rest join Π |

Constraints inside the window: (a) each P-first delivery precedes S's request at its member; (b) the before-group
precedes S's first request; (c) a reply follows its request. S-first messages are not in the window at all.

**Why there is no circularity.**
- Each step reads only the state before S and the outputs of earlier steps. The cut never reads a composition or a
  catch-up; the composition reads the cut; the catch-up reads both (so a P-first delivery counts toward P's total
  level, and is never decided twice); the order reads everything and decides nothing about *whether*.
- Levels count actual deliveries plus deliveries already decided in this window. None counts a planned part or a
  reply that does not exist yet. Reply levels are counted online as replies arrive: a threshold, not a plan.
- The constraint graph inside the window is acyclic: every edge runs from an earlier round's message to S's (a), from
  the before-group to S (b), or from a request to its reply (c). No pair is ordered both ways, because a pair at a
  shared node is either P-first (edge a) or S-first (outside the window). So a topological order always exists, and
  the order seed picks one.
- Protocol reactions during the window (a coordinator that reached a quorum sends its next round; a recovery's
  start is triggered by an anchor) are **queued** as new round events and decided after the window closes. They
  never change S's decisions.

**Why every constraint can be kept** (A's finding 1). S-first holds P's message to member v until S's request has
been delivered at v, and S's request to v is delivered inside S's window. So the constraint resolves within the
window, waits on nothing the protocol controls, and never needs the tail. It lapses only if v becomes unreachable
(a node fault) before S's request arrives: counted as "S-first lapsed". A reply that v sends only later (a reply
that waits, e.g. `RECOVER_REPLY_WAIT_*`) may follow a later delivery at v; that is counted as "reply after a later
delivery at v", and for BeginRecovery it is harmless, because the promise is taken at delivery.

---

## 6. The tail and release rules

**Quiescence**: no queued round event, no decided delivery left in the window, and no runnable local work. Then, in
order:
1. **Release for a waiter.** Waiters are: a flow whose current round's tracker is not yet satisfied; an anchor not
   yet reached; a fetch or progress-log run waiting on a round. Among the pending messages that would advance some
   waiter (the waiting round's own pending requests or replies; the anchor round's messages on the anchor's side),
   release the **oldest** (smallest age; ties by the keyed order of message keys). One message per release.
2. **Timeouts and scheduled events.** If none applies: fire the due timeout (a DROP's, or a local timeout), crash,
   fault or heal, by the existing rules.
3. **Unawaited release.** If pending messages remain that nothing waits on, release the oldest (counted
   separately).
4. **End.** Otherwise the run ends. At its end, remaining pending messages are drained in age order (counted), as
   today's late parts are eventually delivered, so that the final checks see a quiesced system (agreed by the user;
   a message that should never arrive is a DROP, the sending round's explicit fate).

Each release is a **recorded tail event** (its message key, and the waiter it served) in the run's action trace.
Extraction can then write it back as an explicit `cu.` override at the round event after which it happened, so a
replay of the extracted schedule is exact and needs no tail.

Rules that keep this sound:
- **Drop is not deferral.** DROP and FAIL are the sending round's explicit fates. A dropped message is never pending
  and never released; its sender times out by the existing rule. A deferred message is always delivered eventually.
- **Progress.** Each quiescence releases one message or fires one event, and the messages are finite (flows are
  finite), so the run terminates. Every deferred message is delivered by a later round's catch-up, a release, or the
  drain, in age order among releases, so no message starves.
- **No hidden steering.** The tail does not read the genes' intent. It releases by age, and what it serves is
  recorded and counted (section 9). If releases dominate, the levels or the reply mode are wrong, and the counts show
  it.

---

## 7. What it replaces, and what remains

Replaced (kept selectable under `delivery POSITIONS` until the cleanup pass removes them, section 11):

| Legacy mechanic | Options and genes | Replaced by |
|---|---|---|
| positions of parts | slot `early`/`late`, chain priorities, `Meta.OrderModel`, `windows` | round events; levels |
| late parts | the late part's position | deferral and catch-up |
| scatter | `scatterChance`, `scatterParts`, `scatterAt` | per-recipient deferral (each pending message decided at each round) |
| scattered fates | `scatterFates` | per-recipient fates (`fates=`) |
| slow replies | `slowChance`, `minSlow`/`maxSlow`, `slowKey` | reply levels and reply catch-up |
| late replies | `lateReplyChance`, `lateReply` | reply levels (2.5); the composition for replies at P's coordinator |
| blending | `blendChance`, `maxBlend` | interleaving within S by the order seed |
| relations | `relationChance`, `relationModeWeights`, `pivotWeights`, `relationGraph`, the relation internals | compositions (inside levels) and ranks |
| proposal 4's compositions and hold | `86e51703` on track-A (not merged) | compositions on actual knowledge; S-first constraints |
| selectors, stances | `selectorChance`, `stanceChance`, their internals | cut ranks (3.4) |
| probes | `probeChance`, probe kinds | a cut ONE with a rank head, its remainder deferred |
| cross-recovery relations | `crossRecoveryChance` | the composition of R2's first round against R1's (promise levels inside) |
| early recoveries, fetch gate | `earlyRecoveryChance`, `fetchGate` | anchors |
| the runtime stream in `take()` | — | order seeds (proposal 1) |

Remains (unchanged, or re-anchored where it had a position):
- flows, binding, start modes (DIRECT, PROGRESS_LOG), entry points, placement (roles rewritten in the vocabulary),
  Invalidate's scope and shard gene, `fetchChances` by phase;
- fates DROP and FAIL; coordinator crashes (`crash=<round key>:before|after|reply:<level>`), `crashNodeChance`;
- node faults (targets, heal), with their times re-anchored on rounds (agreed, 4.4);
- local timeouts, adhoc flows, progress-log runs, `maybeRecover`/direct entry chances;
- waves and explicit orders (needed to replay legacy reproducers, and by Extraction under POSITIONS);
- `Meta` selection models (meta-randomising named weights), the mutation framework, Minimisation, Relaxation and
  OrderSensitivity (adapted to round events: they act on modes, levels and anchors instead of positions);
- the liveness tail (with the rules of section 6) and the keyed tail;
- Scenario-level configuration (votes, electorates, coordinators; proposal 8 as built).

---

## 8. How the design avoids A's findings on proposal 4, and the review's

| Finding | Cause | How this design avoids it |
|---|---|---|
| A1: holds mostly released by the tail (3.8 set, 11.2 released, 2.4 kept per run) | the hold waited until each cut member had *sent* its reply, which the protocol controls (replies that wait on dependencies; possibly a cycle through the held parts) | S-first is a constraint on **deliveries only**: P's message waits until S's request is *delivered* at that member, inside S's window (section 5). It resolves without the protocol, so the tail never needs to break it. Counted: S-first set, lapsed (node faults only) |
| A2: reference sets from planned early parts, not actual repliers | footprints read when the round was cut; late parts delivered later | every predicate and level reads **actual** deliveries and replies (3.1, 2.1); an inside level is counted at reply time, by the same rule as `QuorumAudit` (voted before replying) |
| A3: decision references void in 87% of runs (A(X) 42%, P(X) 46%) | a recovery's later rounds were cut before any decision was sent, and D(X) was their only reference | (a) catch-up and compositions act only on rounds that **have** pending messages, so a reference exists by construction; (b) **anchors** start recoveries after decision rounds are sent, at a straddling level, by weight (section 10: 30-45% of recoveries, against 27% begun after a decision today); (c) an anchor whose round is never sent falls back along the kind order, counted |
| A4: role pivots void (NON_ELECTOR 61%, OWN_COORDINATOR 55%) | roles drawn unconditionally | roles are drawn **among present roles** (3.3); absence is a diagnostic |
| A5: null result on the conjunctions (Q3, Q8) | the relation did not survive to what is counted | the composition holds **at reply time** by construction; Q8 gets per-shard anchors and levels (4.7); the screen counts the protocol's own decisions (section 9). If the screen shows no gain at equal CPU, that is reported as a null result, and the model is not adopted on faith |
| A6: QuorumAudit counts depend on the arm's position in a file | unexplained; within-JVM state across runs. (Two runs of the same arm in separate JVMs gave identical counts this session, `bench/R-suspect/keys1*.txt`) | compare arms within one file, interleaved; and a request to Track A: find the state that leaks between runs in one JVM, since it would also affect replays (Track A is investigating, 13.1) |
| R I3: 24.5% of recovery quorums decided by the runtime stream | `take()` ordered enabled choices by `random.nextInt` | order seeds (4.2) |
| R 2.3: relations neutral | planned footprints; dead relations; late-part timing undecided | compositions on actual knowledge, with S-first; levels decide the remainders' timing |
| R 2.2: conjunctions of a role with a minimum rare (Q3, Q6), split decisions never at keys 1 (Q8), uninformed fetch sources by chance (Q11) | no gene for roles at the minimum, per-shard decisions, or sources | ranks with roles (3.4), the suspect feature with role-drawn voters (4.5), per-shard levels and anchors (4.7), fetch sources (4.6) |

---

## 9. Enactment measures

### 9.1 Baseline for the fast-path states (this session; `bench/R-suspect/keys1-branches.txt`)
Control, keys 1, 1,500 runs, the benchmark's options (`-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5
-gates 0.3`), schedule director defaults of `directed-burntest` `eebf00c1`:
- Recoveries with a quorum: 1,717 (in 71% of runs). By deliveries (`QuorumAudit`, `adfbc935`): ruled out 238,
  confirmed 52, **unknown 1,427** (467 of them at exactly SUSPECT_FAST votes in Q). Hidden dissent (a later
  conflicting PreAccept first at more electors than the slack, so that the fast path was impossible in truth while
  Q could not tell): 251 of the unknown.
- The protocol's own decisions (branch events, recoveries and invalidations together): a decision or an Accept found
  first (`RECOVER_FOUND_*`) 1,096; at the fast-path inference, `RECOVER_REJECT_INFERRED` 319, `_SUPERSEDING` 22,
  `_COORDINATOR_IN_QUORUM` 0, **`RECOVER_INFERRED_FAST_PATH` 0**, `RECOVER_PROPOSE_TXNID` 381 (the unknown state
  proceeding with t0); awaits 50.

Reading, plainly:
- **The unknown state is not rare** at n = 5: about half the recoveries that reach the inference are in it, and a
  third of the unknown quorums sit exactly at SUSPECT_FAST. Its coarse form needs no help.
- **The confirmed state is never reached** by the protocol (0). Deliveries alone would give it 52 times, but the
  inference sees only the r recorded replies (2.2). In `control` (Unoptimised, rf 5 and 7), fq > r at every
  electorate the harness generates, so `inferFastPathDecision` can return only Reject or Unknown for single-shard
  recoveries. The 52 come from the audit's larger Q (replies heard by the next round) and from vote values it does
  not read. CONFIRM is reachable only in privileged configs and in multi-shard recoveries, hence its conditional
  weight.
- The **privileged-coordinator rules** never fire in `control` (Unoptimised); the configs with privileged fast paths
  have a different SUSPECT_FAST and unknown interval (2.2).
- **Falsely suspected:** 251 of the 1,427 deliveries-unknown quorums had hidden dissent (a later conflict first at
  more electors than the slack), so the fast path was impossible in truth. The protocol's own count of these is not
  yet measured; the audit extension below adds it.

So the suspect feature's value is less in making the unknown state common than in reaching its boundaries
**deliberately, with the dissent placed**: FALSE_SUSPECT at the boundary (one dissenter more than the slack, hidden
outside Q), EXCLUDE, and CONFIRM where possible, per shard. Chance reaches these without control, or (CONFIRM)
never.

### 9.2 QuorumAudit extensions
- Per recovery: the protocol's decision (branch events attributed to the recovery by transaction and ballot) next to
  the deliveries-based state, with their agreement matrix; Q as the replies the tracker **recorded** (up to the r-th
  success per shard), not the replies heard by the next round.
- Falsely suspected: the protocol's Unknown (`RECOVER_PROPOSE_TXNID` path) while more than e electors of the shard
  could not vote t0 (a later conflict first, or another ballot's promise first), split by the dissenters inside and
  outside Q.
- The deliveries-based state by the implementation's exact rule: a privileged coordinator in Q rules out; its
  inferred vote; vote values read from the PreAccept replies (t0 or not), not deliveries.
- The states per shard, and recoveries whose shards are in different states.
- For the suspect feature: per variant, enacted exactly, partial, void.
- Per composition: the inside level drawn against the level realised at reply time.
- Q3, Q6 and Q8 conjunctions per CPU-hour (the review's screen), and Q7 straddling.

### 9.3 Inventory extensions
- Per level × kind(P) × side × scope: drawn, no-op, short, void, enacted.
- Deferrals per run; age at delivery (in round events); delivered by catch-up, by release (by cause: flow waiter,
  anchor, unawaited), by drain.
- S-first set and lapsed; P-first deliveries; "reply after a later delivery at v".
- Anchors: reached by level, reached through a release, fallback, never.
- Roles: void-absent per use.
- Reply mode share; reply stalls (QUORUM-1) and how each ended (catch-up, release).
- Cost: runs/s against POSITIONS.

### 9.4 Screen and adoption
Arms POSITIONS (today's defaults) and LEVELS (section 10's defaults), interleaved in one file, 1,500 control runs
each, keys 1 and keys 2 (~5 CPU-minutes per pair). Pass marks for adoption, besides the usual rule (Contrast links,
controls clean, quick configs, the three tests, `BurnTest -s 1`):
- the tail serves less than 20% of deferred messages (else the levels or reply mode are wrong);
- the protocol reaches `RECOVER_INFERRED_FAST_PATH` and a per-shard mixed state, which POSITIONS never does;
- Q3, Q6 and Q8 per CPU-hour no lower than POSITIONS;
- the benchmark's P@600s per config, by the coordinator's run, no lower in aggregate (the user's policy then makes it
  the default).

---

## 10. Default weights, and why

Principles: every value of a vector keeps at least 0.05, so that mutations, meta-randomisation and later profile
learning (Track D's mixed sampling) can move it; ALL is low (the user); NONE is high, because partial rounds that
persist across later rounds are the states the protocol's case splits are about, and the tail completes them anyway;
the PreAccept thresholds the user ranks first (SUSPECT_FAST, FAST) are favoured. These are **starting points for the
screen** (9.4), not tuned values.

| Vector | Values | Why |
|---|---|---|
| `modeWeights` QUIET/LOCAL/REMOTE/FULL/DRAIN | 0.15 / 0.2 / 0.2 / 0.4 / 0.05 | FULL exercises both sides; QUIET lets S race ahead of every remainder; DRAIN is "S after everything", low like ALL |
| `kindActivity` (chance S is not QUIET) | BR/BI 1.0, PA 0.8, AC 0.6, CM/ST 0.5, AP 0.3, CS/reads/inform/retries 0.15 | the user: fetches and retries involve earlier rounds less often; recoveries are where interleaving decides outcomes |
| out-of-cut levels, P = PreAccept | NONE 0.25, ONE 0.1, QUORUM-1 0.1, QUORUM 0.15, SUSPECT_FAST 0.15, FAST 0.2, ALL 0.05 | thresholds the protocol distinguishes; today F is everyone in 57% of recoveries (review 2.2), so NONE keeps F partial |
| P = Accept, BeginRecovery/Invalidation | NONE 0.3, ONE 0.15, QUORUM-1 0.2, QUORUM 0.3, ALL 0.05 | QUORUM-1 is the most a round can reach while a quorum misses it |
| P = Commit/Stable/Apply | NONE 0.35, ONE 0.2, QUORUM-1 0.15, QUORUM 0.25, ALL 0.05 | straddling (ONE, QUORUM-1) against "every recovery quorum knows" (QUORUM) |
| P = aux (CheckStatus, reads, inform) | NONE 0.5, ONE 0.45, ALL 0.05 | they have no quorum thresholds that matter to the proofs |
| inside levels (compositions; renormalised where void) | NONE 0.3, ONE 0.2, SUSPECT_FAST 0.15, EXCLUDE 0.05, CONFIRM 0.05, QUORUM-1 0.1, ALL 0.15 | NONE and ALL are the two pure orders; ONE is the single shared node (Q6's rare case) |
| `replyImmediateChance` | 0.3 | keeps a share of runs with today's prompt replies, so the coordinator's own progress is not always throttled |
| S's reply level (LEVELLED) | QUORUM 0.55, ALL 0.2, FAST 0.1 (PA), QUORUM-1 0.1, ONE 0.05 | QUORUM is what the tracker needs: the others become late replies, as `lateReply` and slow replies did |
| reply catch-up of P | NONE 0.4, ONE 0.15, QUORUM 0.3, ALL 0.15 | a coordinator hearing its quorum before or after another round's members answer |
| `placeWeights` before/with | 0.4 / 0.6 | "with" is the interleaving within S (proposal 1), "before" the strict order |
| `suspectChance` | 0.35 of recoveries and invalidations | "favoured", per the user; below 0.5 because the coarse unknown state is common already (9.1) |
| `suspectVariantWeights` FALSE_SUSPECT/SUSPECT/ABOVE/EXCLUDE/CONFIRM | 0.4 / 0.15 / 0.1 / 0.15 / 0.2, CONFIRM only where possible (renormalised) | the user's main interest is the falsely suspected fast path; CONFIRM is unreachable for Unoptimised single-shard recoveries (2.2) |
| recovery anchors | X/PA#0 sent (NONE) 0.05; X/PA#0 delivered SUSPECT_FAST 0.2, FAST 0.1, ONE 0.1, QUORUM 0.05; X/PA#0 replies QUORUM 0.05; X/AC#0 delivered ONE 0.1, QUORUM-1 0.05; X/CM#0 delivered ONE 0.15, QUORUM-1 0.1; X/AP#0 delivered ONE 0.05; any shard / all shards 0.5 / 0.5 | 45% of anchors on an Accept or decision round (30-45% of recoveries once the suspect feature's own anchor is applied), against 27% begun after a decision today (`bench/R-suspect`: 456 of 1,717 begun after a decision), with straddling favoured (Q7) |
| coordinator anchors (agreed) | X/PA#0 delivered NONE 0.3, ONE 0.2, QUORUM-1 0.15, FAST 0.15; X/CM#0 delivered ONE 0.1; after X's flow ends 0.1 | conflicting transactions overlapping at the thresholds Q6/Q13 need |
| cut rank heads | ANY 0.5, ELECTOR 0.1, NON_ELECTOR 0.1, P_COORD/X_COORD 0.1, WITNESS 0.1, !WITNESS 0.1 (among present) | ANY keeps today's uniform cuts as the common case |
| `readSourceWeights` | X_COORD 0.25, STABLE(X) 0.25, !STABLE(X) 0.25, ANY 0.25 (among present) | a read at a replica that has or has not caught up is the read path's case split |
| `fetchSourceWeights` | DECIDED 0.3, VOTED & !DECIDED 0.25, ACCEPTED older 0.15, !VOTED 0.15, ANY 0.15 | the source's knowledge decides propagation (F-nap's general lesson); uninformed sources are 2.3% of runs today |
| `perShardChance` | 0.5 (today's default) | unchanged |

---

## 11. Compatibility, and the cleanup pass

**Until the pass.** `delivery` is a schedule option. Its absence maps to POSITIONS in `legacyScheduleArgs`, so every
schedule written before (KnownDetections, `bench/minimal`, reproducers in notes) replays with today's mechanics, and
the Fingerprints stay `d910738ed5a038d7` under POSITIONS. LEVELS becomes the default only after the screen (9.4),
clean controls and the coordinator's benchmark run; new schedules then print `delivery LEVELS`, and a new
Fingerprint baseline is recorded. All of LEVELS' genes draw from their own keyed streams, so POSITIONS runs draw
nothing new.

**The cleanup pass** (a later step, after LEVELS is the default):
1. **List** every benchmark config with a known reproducer (KnownDetections' schedule entries, `bench/minimal`),
   except the held-out groups (UNSEEN, `@heldout2`), which are never searched or trained on.
2. **Search** each config under LEVELS at its defaults, with a fixed budget per config (proposal: 0.5 CPU-hour, or
   10× its legacy mean time to detection, whichever is smaller). Record the time to first detection as a by-product.
3. **Transcribe** where the search fails: replay the legacy reproducer, record its delivery trace, and write it as a
   LEVELS genome. Round events come from the trace; each (S, P) gets an explicit `cu.` override that reproduces which
   pending messages were delivered between rounds; cuts are explicit; anchors come from the recoveries' actual
   starts. Then Minimisation replaces every override that is not needed by its default draw, leaving a genome in the
   model's own terms. This uses only that config's own known reproducer, so it stays inside the training rules.
4. **Verify** each new genome: it detects on several director seeds, and the three tests pass. Then replace the entries
   in KnownDetections and `bench/minimal` (no legacy parameters).
5. **Report** per config, plainly: found by search (with its time), found by transcription, or not found. A config
   not found under LEVELS is a coverage regression. The removal waits until each one is resolved, or the user accepts
   it.
6. **Remove** the replaced mechanics (section 7), their options, `legacyScheduleArgs` entries and text tokens. The
   parser then rejects legacy tokens with a message naming the last commit that supports them. Record the new
   Fingerprint, and run the three tests, `BurnTest -s 1` and the controls.
7. **Held-out.** The sealed UNSEEN and `@heldout2` reproducers keep replaying from a tagged legacy commit (proposal:
   tag the last commit with POSITIONS), not from retained code. The held-out groups are run afterwards as group
   scores only, and are used in no choice (agreed, 13.1).

CPU: roughly 0.5 CPU-hour per config for step 2, plus transcription for the misses: a request to the coordinator,
to be sized when the pass starts.

---

## 12. Implementation plan for Track A

Build LEVELS as a separate engine in the schedule package (e.g. `RoundEngine`, sharing `Parts`, `Flow`, `Round`,
`ScheduleContext` and the text parser), and leave `ScheduleDirector`'s POSITIONS path untouched. Each step is a commit
with the Fingerprints identical under POSITIONS, and each is measured before the next.

| Step | Content | Check |
|---|---|---|
| 0 | The director's `TopologySorter` (4.6), independent of LEVELS, under `-schedule-sources sorter` (legacy `implementation`): event context, validation, ranks for fetches, reads and recovery awaits | Fingerprints identical when off; the context mismatch count; source roles enacted (Inventory) |
| 1 | `Levels` (2.3-2.5 per round kind and shard: SUSPECT_FAST as the lower boundary of unknown, the unknown interval, EXCLUDE, CONFIRM where possible, per FastPath; voids) and `Roles` (3.1 predicates from `Parts`), as pure functions | unit tests: the table in 2.2 for rf 3-7, every |E| from r to n, the three FastPaths; a property test that, for random Q of r recorded replies and random votes, `RecoveryTracker.inferFastPathDecision` gives the state `Levels` predicts (Reject / Unknown / Accept) |
| 2 | Engine skeleton under `delivery LEVELS`: the round-event queue, the pending set with ages, windows, cuts (levels, ranks, cut seed), fates, order seeds, replies IMMEDIATE, every mode QUIET, the tail of section 6, the drain. Anchors: a single default (start once X's PreAccept is sent). Text: `delivery`, `cut`, `ord`, `fate` | runs complete; controls clean on a smoke run; Inventory deferrals and tail counts (expected tail-heavy at this step) |
| 3 | Catch-up outside the cut (requests): modes, keyed draws, `kindActivity`, placement; no-op, short and void counts. Text `mode`, `cu.` | Inventory 9.3; tail share falls |
| 4 | Replies: LEVELLED, S's reply level, reply catch-up. Text `replies`, `reply` | reply stalls and how they end |
| 5 | Compositions (inside levels, P-first and S-first) and the suspect feature with its variants (FALSE_SUSPECT first) | QuorumAudit 9.2: each variant enacted exactly; falsely suspected recoveries (the protocol's Unknown with dissent in truth) per CPU-hour; `RECOVER_INFERRED_FAST_PATH` above 0 in privileged configs |
| 6 | Anchors with levels (recoveries, invalidations, fetches, with fallback); crash points on round keys; coordinator and fault anchors (agreed) | anchors reached by level against through a release |
| 7 | Per shard: levels, anchors and the suspect variant per shard | Q8 and mixed-state counts at keys 2 |
| 8 | Mutations (CUT, MODE, LEVEL, ORDER, REPLY, ANCHOR, SUSPECT), Extraction (the trace to explicit overrides), Minimisation, Relaxation and OrderSensitivity on the new genes | KnownDetections-style replay of extracted genomes |
| 9 | The screen of 9.4 (R can run the QuorumAudit side), then the coordinator's benchmark run; then the defaults decision | pass marks of 9.4 |
| 10 | The cleanup pass (section 11) | its report |

Steps 2-5 are the bulk. Section 5's order is the engine's main loop: cut, composition, catch-up, order, then
enactment with the online reply thresholds.

---

## 13. Open questions for the user

### 13.1 Answered (2026-11-25)
1. Anchor every start, coordinators and node faults too: **yes** (4.4).
2. One window at a time: **yes** (section 5).
3. The suspect feature: invalidations included; after the user's correction, the variants favour **FALSE_SUSPECT**,
   and CONFIRM is conditional (4.5).
4. Levels count deliveries: **yes**; the audit reports votes too.
5. Drain the remaining deferrals at the end, with DROP as the explicit fate: **yes** (section 6).
6. Fetch sources: **not by FAIL or deferral but by a director-controlled `TopologySorter`** (4.6, revised).
7. Commit levels f and f + 1 at even rf: fine.
8. A tagged legacy commit for the held-out reproducers: **yes** (section 11).
9. The state leaking across runs in one JVM: Track A is investigating.
10. Keys by kind and occurrence: **yes**.
- SUSPECT_FAST is the lower boundary of the **unknown** state, with confirmed separate (2.2; the user's choice after
  the rf = 3 discussion).

### 13.2 Open
11. **rf = 3 under the settled definition.** Privileged has no unknown state at rf = 3 (every quorum that does not
    reject confirms), so SUSPECT_FAST is void there; Unoptimised is unknown at 2 votes (Q = {c, a}, 2.2). This is the
    reverse of "void only for Unoptimised". The coordinator reads the user's example as meant only to show that the
    kinds differ. The benchmark has no rf 3, so nothing depends on it.
12. **Degraded nodes.** `TopologySorter.status` (UNABLE_TO_CALCULATE_DEPS, UNREADABLE, ...) changes what coordinations
    send, which is a protocol case split of its own. Should a later feature let the director report a node as
    degraded? This design keeps it HEALTHY.
13. **The sorter's context.** If the validation in 4.6 shows more than about 1% of sorts made under a mismatched
    context, is an API change (the transaction passed to the sorter) acceptable in the test fork, or should those
    sorts fall back to the default?
14. **FALSE_SUSPECT through a later conflict** needs Y's t0 above X's. Anchoring Y's start after X's PreAccept makes
    that likely but not certain (hybrid logical clocks). Should Y's coordinator be chosen so that its clock is ahead
    (a role: a node that has seen X), or is the counted loss acceptable?

---

## 14. Review of Track A's implementation (steps 0-7, track-A `ba450900`..`29ce38f8`; session 5, 2026-11-26)

Read: A's Status, Design ("Interleaving model: implementation") and Open questions; `RoundEngine`, `Levels`,
`Roles`, `Sources`. Fault-switch lines were filtered. Checks: `Inventory`, 200 control runs per arm at keys 1 and
2, `-schedule-delivery levels`, Inventory's defaults otherwise (as A's step-6 files; 28-35 runs/s, about 10 s per
arm). Bench: `bench/R-review-levels/`.
- `bff2aecf` (track-R, on a merge of track-A) adds release counters (by flow kind, round kind, side and age) and six
  experiments switched only by `-Dr.exp`. They are for A to re-implement properly, not to merge.
- Fingerprints are identical to track-A (Scenario `0eb4d766afcbc06c`, schedule `d1c3c35082c56896` actions
  `88b64e5705e60cbd`).

### 14.1 Verdict
The engine follows the note closely and is careful:
- the resolution order of section 5;
- keyed draws;
- the self-in-cut fidelity fix;
- the property test against `inferFastPathDecision`;
- the suspect feature with honest partial counts;
- per shard;
- the sorter, with 0.2% context mismatches.

The tail share is the one real problem. Most of it comes from **two definitional gaps in my note**, and
from one ordering deviation, not from A's weights (14.3).

### 14.2 A's recorded deviations
| Deviation | Verdict |
|---|---|
| Coordination kind from the call stack (`StackWalker`) | **Accept.** It is test-only and avoids a main-code API change. Add a guard: a unit test that lists `ReadCoordinator`'s subclasses and fails on an unclassified one, plus an "unclassified" count |
| Source genes keyed per transaction, kind and occurrence (no slot token) | **Accept.** It is keyed and stable. Step 8's Extraction should write the drawn heads explicitly, so that reproducers carry them |
| Round-key genes (`round <key>` lines) instead of slot binding | **Accept.** `Round.key` is flow label + kind + occurrence, which is the note's keying (4.3). Add one test: mutating one `round` line leaves every other round's draws unchanged |
| Releases without waiters before the positions tail's timeouts | **Change** (14.3, rule C): unawaited releases only when the positions tail has nothing to do. The note's order was waiter → timeouts → unawaited |
| One catch-up weight vector per earlier round kind | **Accept** the simplification of [mode][side][scope], **but add the dimension that matters**: P's state, CURRENT (its flow waits on it) or SUPERSEDED (its flow has moved on or ended) (14.3, rule B) |
| Simple reply compositions (ALL / QUORUM-1 / ONE / none) | **Accept** |
| `cu.` overrides deferred to step 8 | **Accept.** They are needed for Extraction and Minimisation, not for the weight screen |
| Heals after 1 + fraction × 16 round events | **Accept** (it keeps the fraction gene meaningful) |
| (not recorded) The waiter is "a message of its flow's latest round" | **Change.** A finished flow's last round (Apply, InformDurable, a CheckStatus already answered) counts as a waiter, so the tail serves remainders that nobody needs. The waiter should be a flow that is not finished and whose current round's tracker (or reply level) is short (note section 6) |
| (not recorded) Inside levels drawn for pairs where they are undefined (e.g. SUSPECT_FAST for ACCEPT<ACCEPT: "void" in 16% of runs), falling back one step | **Change:** renormalise over the levels defined for the pair, as 2.6 and 10 say. The fallback inflates ONE |
| (not recorded) An anchor on a round that will never be sent waits for quiescence | **My gap** (4.4 said "falls back... if never sent", which is known only at the end). Resolve the fallback as soon as it is known: when X's coordinator flow crashes or ends without that kind. Today 2.1 coordinator and 3.1 recovery starts per run fall back at quiescence, i.e. **after the pending set has been drained**, so those recoveries see a complete X |

### 14.3 The tail share: diagnosis (keys 1; per run; `inv-k1-*.txt`)
- **Baseline at A's weights:** 219 round events, of which about 115 are aux rounds (AWAIT polls, CheckStatus,
  InformDurable); 227 requests and 121 replies deferred. The tail releases 189 for waiters and 72 unawaited, plus a
  drain of 8. Tail share (waiter + unawaited) / deferred = **75%**.
- **What the waiter releases deliver:**
  - aux rounds of adhoc and progress-log flows dominate: WAITING AWAIT 68 (requests 43, replies 25), HOME
    CheckStatus 49, client-poll CheckStatus 13, InformDurable 13. That is about 80% of the waiter releases;
  - planned protocol rounds are a small share (X's PreAccept 4.4);
  - 89 of the 189 are released at age 0, i.e. before any later round event could decide them.
- **Gap A, cuts and reply levels met by the sender alone.** With the sender counted (A's correct fidelity fix):
  - a cut of ONE at a replica sender delivers nothing in the window;
  - aux rounds draw QUORUM/QUORUM-1, which are void for aux and fall back to ONE (72 of 199 cuts per run);
  - an aux reply level of ONE is met by the sender's own local reply.

  So most aux rounds defer everything, their flow waits at once, and the tail delivers. Neither the protocol nor the
  note intends a round to reach nobody: a cut that the sender alone satisfies is a QUIET round in disguise.
- **Gap B, remainders above the top-up levels.** Catch-up levels mean "top up to", and a round's cut usually already
  reaches QUORUM. So the f-or-so messages beyond it are delivered by the model only at ALL (weight 0.05) or in
  DRAIN mode (0.05 × activity). 151 of 219 events are QUIET (aux activity 0.15). The superseded rounds' remainders
  (HOME Commit and BeginRecovery requests and replies are the top items) therefore wait until "unawaited" releases
  take them.
- **Ordering deviation C.** Unawaited releases come before the positions tail's timeouts, progress-log runs and
  clock advances. So remainders are delivered at the first quiescence instead of by the catch-up of the rounds those
  events would start.

**Experiments** (each arm adds a rule; tail share = (waiter + unawaited) / (requests + replies deferred), per run):

| Arm (`-Dr.exp`) | Rule | Deferred req + rep | Waiter | Unawaited | Drain | Catch-up deliveries (req + rep) | Tail share |
|---|---|---|---|---|---|---|---|
| none (A's weights) | — | 227 + 121 | 189 | 72 | 8 | 20 + 6 | 75% |
| `one,aux` | A1: a cut met by the sender alone reaches one other; A2: aux cuts draw no quorum levels | 115 + 106 | 93 | 55 | 7 | 16 + 6 | 67% |
| `+sup` | B: SUPERSEDED P draws catch-up NONE 0.4 / ALL 0.6 | 116 + 106 | 94 | 43 | 6 | 31 + 7 | 62% |
| `+auxr,rone` | A3: aux reply level ALL; A4: a reply level met by the sender's own reply hears one other | 116 + 49 | 43 | 40 | 6 | 32 + 5 | 50% |
| `+late` | C: unawaited releases only when the positions tail has nothing | 119 + 50 | 45 | 0 | 11 | 45 + 12 | **27%** (33% with the drain) |
| keys 2, none → all six | — | 142 + 110 → 124 + 50 | 110 → 45 | 63 → 0 | 5 → 9 | 18 + 7 → 49 + 14 | 69% → **26%** |

Reading:
- Gap A is half the problem, B and C the rest. With all six rules the model's own catch-up delivers more than the
  tail (57 against 45 per run at keys 1), and the tail share is near the 20% mark.
- The remaining waiter releases are mostly WAITING AWAIT requests (10.5 per run; A's anchored fetch polls) and
  HOME recovery rounds.
- These arms are single 200-run Inventory checks, without controls or the protocol-outcome screen. The direction is
  clear, but the numbers are not final.
- The experiments do not change the suspect counts (FALSE_SUSPECT enacted 1.6, dissent held 1.2 per run in every
  arm).

### 14.4 The arranged dissent (3.1 → 1.8 per run at 6a)
A attributes the fall to coordinators no longer all starting at once. I agree, and add two mechanisms, from the
counters (hypotheses, not yet isolated):
- **X's PreAccept remainder goes to the tail first.** It is "awaited" (X's latest round) and old, so the
  oldest-first waiter release delivers it at the first quiescence: 3.5-4.4 X PreAccept requests per run. That is
  before Y's PreAccept event, which needs exactly those pending messages. Dissent candidates at Y's event: 0.6 per
  run.
- **Quiescence-fallback starts come after the drain** (14.2, last row). A recovery or coordinator that falls back
  starts only once every pending message has been delivered, so X is complete and no dissent can be arranged.

Proposed (rules D-F):
- **D:** anchors and held submissions are waiters (note section 6). At quiescence, serve them before other waiters,
  by releasing the anchor round's messages on the anchor's side.
- **E:** once a FALSE_SUSPECT recovery of X is planned and Y is anchored on X, X's pending PreAccepts to the
  electors chosen for dissent are **reserved**: no release delivers them while Y is held. They are released, and
  counted, if Y cannot start.
- **F:** the fallback when an anchor's round can never be sent, as in 14.2.

Measure: "dissent candidates", "dissent held" and the protocol's falsely-suspected count (9.2) per CPU-hour.

### 14.5 A's design questions
1. **Cut ONE with the sender counted.** For **cuts and reply levels**, a level met by the sender alone means
   "one other" (rules A1 and A4). Every **knowledge level** (catch-up, anchors, compositions, the suspect counts)
   keeps counting the sender, because those are protocol thresholds (2.1). Re-weighting would not fix it: the
   void-to-ONE fallback of aux rounds makes ONE the commonest cut regardless of the weights. Aux rounds also get
   their own cut vector without quorum levels (A2), and reply level ALL by default (A3).
2. **Should X's PreAccepts to electors wait (not drop or fail) when a suspect recovery of X is planned?** Yes, as a
   named chance `suspectDeliverChance` (proposed 0.75), not always, so that drops and fails at electors still occur
   in such runs. It conditions X's fates on its own planned recovery. That is the feature's coherence, not fault
   steering, but it is a cross-flow coupling: **flag for the user.**
3. **Anchors without regard to keys** (keys 2 links non-conflicting transactions). The hold is applied when Y's
   client submission is in flight, so Y's keys are known then. Draw X among the earlier transactions whose keys
   intersect Y's, and fall back to any earlier one (counted) when none does. Keep a small share of non-conflicting
   anchors (0.1) on purpose, since unrelated interleavings matter for liveness.

### 14.6 Prioritised list for A
1. **Rules A1-A4** (cuts and reply levels met by the sender alone reach one other; aux cuts without quorum
   levels; aux reply level ALL). This is half the tail share.
2. **Rule C** (unawaited releases only when the positions tail has nothing), with a control smoke run for liveness.
   The experiment ran 200 runs at keys 1 and 2 without a stuck run, but the Inventory is not a pass/fail check.
3. **The waiter definition** (a flow not finished whose current round is short), and **rule D** (anchors and held
   submissions as waiters, served first).
4. **Rule B** (P CURRENT or SUPERSEDED, two catch-up vectors per kind; SUPERSEDED NONE 0.4 / ALL 0.6).
5. **Rules E and F** (reservations for the arranged dissent; an early anchor fallback on a crash or end), then
   re-measure the dissent.
6. **Renormalise** undefined inside levels; the `StackWalker` guard test; the key-stability test.
7. **Key-aware coordinator anchors** (14.5.3).
8. Then step 8, then the screen (9.4), where the pass mark of 20% should be read with the drain shown separately.

**For the user:**
- **(i)** ONE for cuts and reply levels means "one other" (14.5.1). It changes the note's level definition for cuts.
- **(ii)** Rule C means late messages nobody waits for arrive only after timeouts and clock advances. That is
  realistic, but it shifts when late messages land.
- **(iii)** Rule B gives superseded remainders ALL at 0.6, against "all at a low weight". That weight was for cuts
  and catch-up of rounds still in progress; for a remainder, ALL is the ordinary fate of a late message.
- **(iv)** `suspectDeliverChance` (14.5.2).

---

## 15. Addendum: C-rr-4a's third mechanism (Track B's check, `track-BC:plans/tracks/C-coverage.md`; 2026-11-26)

B finds mechanisms 1 (per-shard delivery of a decision) and 2 (a recovery quorum straddling it) expressed. It finds
mechanism 3 (a later transaction's recovery aimed at another transaction's re-proposal) short of two pieces. Answers:

**Do `WITNESS(P)` and compositions range over other transactions' rounds? Yes.**
- **Compositions and catch-up.** These act on every earlier round with pending messages, of any flow and any
  transaction (4.3, "each earlier round P"; 2.4's "all pairs"). A's `RoundEngine` does so: compositions group the
  pending messages to cut members by round, whatever their transaction. So T's BeginRecovery can already take
  T'.R1's Accept P-first at chosen members (inside levels ONE, QUORUM-1, ALL). That is "the member holds T'
  re-accepted when it answers T's recovery".
- **Role predicates.** `Roles` already takes the transaction as an argument (`voted`, `accepted`, `decided`,
  `promised`, `order`), so `ACCEPTED(Y, latest)` and `DECIDED(Y)` exist as functions.

What is missing is only in the **draws**: no default rank head refers to Y's knowledge beyond `VOTED(Y)`, and no
anchor draw names another transaction's recovery.

**Minimal general additions for A.** Each is drawn among present roles (3.3), keyed, and counted.
1. **Anchors on another transaction's rounds, at a recovery ballot.**
   - The `Anchor` already carries an op, and explicit `anchor` lines may name any `T<x>`. Add a ballot qualifier to
     the kind: `AC+` and `CM+` mean a round of that kind at ballot > 0, i.e. a recovery's re-proposal or its commit.
     Today's `AC` (any ballot, the union) is kept.
   - Let a recovery's keyed anchor draw target **a conflicting other transaction** Y, chosen as `placeNode` chooses
     Y and key-aware (14.5.3), with a small share: `anchorOtherChance` 0.1 of recovery anchors. Its kinds are
     Y/AC+ (delivered ONE or QUORUM-1) and Y/CM+ (delivered ONE).
   - If Y has no recovery, or it never re-proposes, the early fallback of 14.2 applies (counted).
   - Text: `anchor <label> T<y>/AC+:d:ONE:any`.
2. **Rank heads on Y's knowledge** for a recovery's cut, alongside the X heads of 3.4:
   - `ACCEPTED(Y, b>0) & VOTED(X) & !DECIDED(X)`: holds Y re-accepted by Y's recovery, while X is still undecided
     there. This is B's role, written generally.
   - `DECIDED(Y) & !DECIDED(X)`.
   - Weight 0.1 each among recovery cut heads, renormalised away when absent. `ACCEPTED(Y, b>0)` is `Roles.accepted`
     restricted to a recovery ballot. That is a one-line predicate; nothing else is new.
3. **`perShardChance`**: already 0.5 under the bench defaults in A's step 7, and in section 10. A `perShard` line
   absent from an old text means 0 only for replaying old texts. **No change**, but the screen must keep it nonzero.

Nothing here names a fault: these are anchors and roles over another transaction's protocol rounds, the
cross-transaction counterparts of what 4.4 and 3.4 give for X. B's point 4 (the order t0' < t0 < ts') needs no
addition either:
- a coordinator anchor (T on T'/PA#0) starts T after T';
- T's PreAccept composition S-first at T''s pending electors makes T' pre-accepted later than T there, hence a bumped
  executeAt and a slow path.

How often that happens is up to the default weights. Measure as B proposes: C-rr-4a per CPU-hour at `-keys 2`,
against `bench/BC-rr4a` (7-10 per 30 s on `control`).

**For A's list (14.6),** after item 5: additions 1 and 2 above (small: a kind qualifier, one keyed target draw, two
rank heads).

---

## 16. The order-diversity loss at the screen (Track A's step 9; session 7, 2026-11-27)

Inputs: A's screen (`bench/A-screen9/`, A-control.md "Step 9's screen"), and track-A `8c87a2c2`, merged into track-R
(`0bc8cd33`). `e0761a7c` adds counters and experiments switched only by `-Dr.exp` (for A to re-implement, not to
merge); Fingerprints are identical to track-A (schedule `e259a73de4bb7bd3`). Checks are in `bench/R-overlap/`:
- QuorumAudit, 600 control runs per arm, keys 1, default ops, `-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3`.
  Each arm runs in its own JVM, as the first arm.
- Inventory, 200 runs.
- FaultBench `control` directed, 30 s, keys 2, `-conformance true`, seeds 26-27. That is two seeds, not A's four,
  so compare per seed.

"Both orders" = the share of conflicting PreAccept pairs whose common voters saw X and Y in both orders. My levels
baseline reproduces A's: 17.9% (A 16%; positions 59%).

### 16.1 Diagnosis: the starts serialise the transactions
- **At Y's PreAccept event, X's PreAccept is almost always finished.**
  - A counter at each coordinator's PreAccept event, over the earlier coordinators' PreAccepts that share a node with
    its cut (34 pairs per run): X has a message pending to a member of Y's cut in only **18%** of pairs, and to any
    node in only **13%**.
  - In **66%** of pairs X's flow has already moved on (to Accept or Commit).
  - So the composition has nothing to split, and ONE/QUORUM-1 are no-ops by construction: Y's quorum already meets
    X's delivered quorum. A's reading (draws mostly ALL or NONE) is a symptom. Where something is pending, the
    non-ALL draws leave it S-first, so those pairs do get both orders.
- **Why X is finished:** coordinator anchors.
  - Each Y starts only once X's PreAccept has reached its anchor level (sent, ONE, QUORUM-1, FAST, Commit ONE, or X's
    end), with X uniform among earlier related ops.
  - If Y's coordinator replicates X, it also waits until it has seen X (answer 14).
  - The window has priority over client submissions (step 2 before step 3). So Y's submission is released only after
    X's whole cut has been delivered, and by then X's replies have often arrived and X has moved on.
  - Positions start every coordinator at an independent position, so lifetimes overlap.
- **The test** (both orders / Q6 per 600 runs):

  | Arm | Both orders | Q6 |
  |---|---|---|
  | levels default | 17.9% | 181 |
  | anchors off (`-schedule-params anchors=false`: every coordinator starts at once) | **50.0%** | 198 |
  | every coordinator anchored on X's PreAccept *sent*, still with the see-X wait | 29.2% | 175 |
  | the same, started before X's event opens and without the see-X wait (`batch`) | **49.4%** | 180 |
  | 80% concurrent (`batch`), 20% today's anchors | 36.7% | 180 |
  | 50% concurrent, 50% today's anchors | 24.2% | 182 |
  | anchors on the most recent related op instead of uniform (`recent`) | 10.7% | 143 |

- **Mechanisms inside the model help little** while starts serialise:
  - concurrent PreAccept remainders (`split`/`jsplit`/`yield`, resolved per node at the next conflicting round):
    +1-3 points;
  - keeping X's PreAccept remainder through X's own and aux rounds (`keep`): +1 point;
  - a per-node order coin at PreAccept<PreAccept (`pernode`): 0, also with concurrent starts (49.0%);
  - disabling the superseded-remainder rule (`nosup`): +5 points, but it **halves Q6** (181 → 83), because dropping
    superseded PreAccept remainders is what leaves both voter sets partial.
- **The C-rr cases fall for the same reason.** Per 30 s seed, at keys 2:

  | Arm | C-rr-4b | C-rr-3a | C-rr-4a | Runs |
  |---|---|---|---|---|
  | levels default | ~1,100 | ~63 | ~1 | ~610 |
  | anchors off | ~4,900 | ~1,400 | ~5 | ~640 |
  | all concurrent (`batch`) | ~9,100 | ~460 | 10 | ~870 |
  | 80% concurrent | ~6,300 | ~330 | 6 | ~920 |
  | positions (A, per seed) | ~8,500 | ~1,100 | ~14 | — |

  These cases need conflicting transactions in flight together, so that deps differ by replica. Rule C and the
  superseded weights are not the cause. I did not test them on C-rr; on the order measure they move it by ±5
  points.
- **Q6** ("both partial, excess 0, 1 common") is driven by partiality (the superseded drops), not by starts: 175-198
  across start modes, against 83 without the drops. The 15-25% gap A saw is within what start concurrency and noise
  move here (my baseline 181 per 600 runs against A's 160). It needs A's full screen to resolve.

So the answer to the coordinator's question: yes, X's cut is usually delivered (and X has usually moved on) before
Y's round event, but **the cause is the start rule**, not the composition weights or the cut sizes. Splitting levels
are no-ops because there is nothing pending at Y's event. Smaller first cuts or more splitting weight would act on
the 13-18% of pairs that overlap at all.

### 16.2 Recommendation (general, no fault steering)
1. **A concurrent start as the default coordinator start.**
   - Add a start mode CONCURRENT to the coordinator start gene: the submission is released as soon as it arrives,
     before the next PreAccept event opens, with no see-X wait.
   - `coordinatorStartWeights` CONCURRENT 0.8, ANCHORED 0.2. ANCHORED keeps today's six anchors and their weights,
     for the deliberate relative timings (Y after X's FAST, after X's Commit, and so on).
   - This mirrors positions, where starts are independent of other transactions' progress. Anchors remain the tool
     for chosen offsets.
   - Text: `anchor T<y> CONCURRENT`. Old texts replay with their anchors.
2. **The see-X wait only where it serves its purpose:** for a Y that is the planned dissenter of a FALSE_SUSPECT
   recovery of X (answer 14 was about its t0 being above X's), not for every anchored coordinator.
3. **Keep** compositions, the superseded weights and rule C as they are: changing them trades Q6 for order and does
   not touch the cause. Optionally, `yield` (a held coordinator whose anchor is reached mid-window starts at once, and
   the window's rest becomes concurrent pending for its first round) makes ANCHORED starts at PreAccept levels
   meaningful. It is worth +2 points; low priority.
4. **Do not** chain anchors to the most recent op; it serialises further (10.7%).

**Expected effect** (from the arms above; 1 and 2 are the `batch` arm at 0.8):
- both orders about **37%** (positions 59%, today 18%), and **49%** at CONCURRENT 1.0;
- C-rr-4b about 6x today's (6,300 against 1,100 per 30 s seed), near positions' at 1.0;
- C-rr-3a about 5x (positions is still higher; anchors off reaches it, so part of 3a needs the starts with no hold at
  all);
- C-rr-4a 1 → 6-10 per seed (positions 14);
- Q6 unchanged within noise.

The weight trades depth of chosen offsets against breadth of concurrency. 0.8 is a starting point for A's screen,
which should report both orders, Q6, and C-rr-3a/4a/4b per CPU-hour at 0.5, 0.8 and 1.0.

**For the user:**
- The concurrent start makes "starts relative to levels" a minority mode for coordinators. That reverses the
  agreed "anchor every start" for coordinators by default: anchors stay available, but are weighted 0.2.
- The see-X wait is narrowed to the dissent case (answer 14).
