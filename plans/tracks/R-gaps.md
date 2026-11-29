# Track R2: design notes for the capability gaps G3, G6, G1 and G5 (R-simplify.md section 3)

The coordinator (2026-11-26, after merging the review): write designs for G3 (slow replies as a slow level per
round, including the level that rules out the fast path) and G6 (coordinator timeouts counted in round events), and
brief ones for G1 (a reply fate) and G5 (another transaction's coordinator as a cut head). Each is levels-native,
reuses existing distributions, is keyed and restorable, and comes with its glossary entry text, its FeatureCoverage
claim and a cheap screen whose pass marks are fixed here, before any run. Track A implements; I implement nothing.

## 0. Conventions shared by all four

- **Off by default, so nothing changes at the defaults.** Each new parameter is a `Schedule.Options` weight vector
  that defaults to `null` (G5: a seventh-length `cutHeadWeights` vector, as `coordinatorAnchorWeights` already does
  for its optional seventh weight). With it null, nothing is drawn and no text line is printed, so all four
  Fingerprint lines stay identical. The only exception is `features`, which gains the new claim items. The draws are
  keyed (`mix(levelsSeed, key)`), not taken from the schedule's random stream, so turning a mechanism on does not
  shift any other gene.
- **Restorable.** Setting the vector to null (`-schedule-params name=null`) restores today's behaviour exactly. If a
  mechanism is adopted as a default, that happens in levels-defaults generation 5: `Options.levelsDefaults(4)` sets it
  back to null, so reproducers printing `-schedule-levels-defaults 4` replay unchanged.
- **Keys.** The salts continue the numbering of `Schedule.drawnRoundGenes`, which uses `u+1`..`u+9` with
  `u = mix(levelsSeed ^ mix(key.hashCode()))`, key = the round key:
  - `u+10`: G3's slow level;
  - `u+11`: G1's reply fate;
  - `u+12`: G6's timeout class;
  - `u+13`: G6's delay.

  G5 uses cut heads' existing draw (`"head:" + key`).
- **Text form.** Run-level lines are printed only when the vector is non-null; an absent line means off, because old
  texts predate the line:
  - `levelsSlow <weights>`;
  - `levelsTimeouts <weights>`;
  - `replyFates <weights>`;
  - G5 uses the existing `levelsHeads` line, with eight cut-head weights.

  An explicit `round` line gains optional tokens: `slow=<LEVEL>`, `to=<CLASS>[:<n>]`, `rfate=<FATE>`. In a materialised
  line that lacks a token, the gene is drawn by key, as if the line were absent, so materialising does not freeze it.
- **Mutations.** `LV_ROUND` already materialises a round and moves one field one step. Its field list gains the new
  genes only while their vectors are non-null, so with them off `LV_ROUND` draws exactly as today. `OperatorEffect`
  should show `LV_ROUND`'s effect rate up, or at least not down, in each screen arm.
- **Counts** use the prefix `levels slow`, `levels timeout` or `levels reply fate`, with `enacted`, `no-op`, `short` and
  `void` as elsewhere (R-interleaving 2.6). Those counts are the explainer's `match` strings, so ExplainerSyncTest
  needs the glossary entries below in the same commit.
- **Screen protocol** (one core, about 5 CPU-minutes per arm pair). Each arm pair runs the same 1,500 control
  genomes:
  - `Inventory -config control -runs 1500 -arms "<off>|<on>"` at keys 1 and at keys 2, NARROW options;
  - `QuorumAudit` with the same arms, 1,500 runs, keys 1 and 2.

  "Off" is the same commit with the vector null. **Use `bench/A-gaps/screen2.sh` (`-warmup 300` per arm, alternating
  arms)**: without a warm-up the first arm runs in a cold JVM, so runs/s and per-CPU-hour guards are biased against it
  (A found 47 against 55 runs/s for identical arms).

  Common guards, which every mechanism must pass:

  | guard | pass mark |
  |---|---|
  | control smokes | clean: 2 x 120s, both modes, keys 1 and 2, `-liveness-detects true` (the coordinator's smoke) |
  | inconclusive or limit runs | not up by more than 0.5 percentage points (pp) |
  | runs per second | not down more than 10% |
  | tail share (anchor + waiter + unawaited releases over deferred messages) | not up more than 2 pp |
  | Q6 per CPU-hour (QuorumAudit) | within ±15% |
  | pairs where common voters saw two PreAccepts in both orders | within ±3 pp |
  | C-rr-3a/4a/4b per 1,000 runs (keys 2) | each within ±25% (4a: counts at or below 10 are reported, not judged) |

  The mechanism-specific marks are in each section. A mechanism that passes goes to the coordinator's
  detection-level run (TUNED hard configs plus `@unseen`, against the same commit off) before any adoption, under
  the adoption rule of PLAN 5. A mechanism that fails a guard is reported with the guard and is not tuned in the
  screen: the marks are not moved after the run.

---

## 1. G3: slow replies as a slow level per round

### Why

A slow reply is the coordinator's soft timer firing for a replica that has not answered: `AwaitingReply` takes the
verb SLOW, which calls `callback.onSlow(to)`. The implementation acts on it:
- **PreAccept.** `CoordinatePreAccept.onSlowResponseInternal` calls `FastPathTracker.recordDelayed`, which counts the
  replica as delayed if it is an elector. Once a slow quorum has answered, the coordinator abandons the fast path:
  - under the implementation's default `AbandonFastPath.IF_ANY_DELAYED_OR_REJECTED`, once any elector is delayed or
    has rejected;
  - under `IF_FAST_QUORUM_DELAYED_OR_REJECTED`, once `Shard.rejectsFastPath(fq, delayed)`, i.e. more than
    `electorate - fq` electors are delayed.

  It then takes the medium or slow path while fast votes may still be in flight.
- **Reads and fetches.** `ReadTracker.recordSlowResponse` tries another replica, and so does `ExecuteSyncPoint`.

Under levels this path is never taken: in 300 control runs, 86 slow replies are planned per run and none is enacted.
No mechanism reaches "the coordinator gives up on the fast path with electors' votes still pending". The protocol
allows that state, and recovery must then infer what those pending votes might have done.

### Mechanism

**Levels.** A new level family on the existing `Levels.Reach` ladder, counted over the recipients whose reply the
coordinator awaits:

| level | target count per shard (PreAccept: electors; other kinds: recipients) | void when |
|---|---|---|
| NONE | 0 | never |
| ONE | 1 | no awaited recipient outside the cut |
| FAST_EXCLUDED (PreAccept only) | `Params.e + 1` = `electorate - fq + 1` electors: the fast quorum can no longer be met by prompt replies alone (`rejectsFastPath`) | the shard's electors outside the cut number at most `e` |
| ALL | every awaited recipient outside the cut | no awaited recipient outside the cut |

FAST_EXCLUDED is the protocol's threshold and holds under either AbandonFastPath setting. ONE is the implementation's
default trigger, and the protocol's "one vote missing" boundary. For kinds other than PreAccept, FAST_EXCLUDED is
zeroed and renormalised, as FAST is for cuts.

**Weights.** `slowLevelWeights` NONE/ONE/FAST_EXCLUDED/ALL, default null; screen value 0.7/0.1/0.15/0.05. This is a
new vector, but its form copies `replyLevelWeights` and its voiding copies `cutLevelWeights`' FAST rule.
`kindActivity` is reused unchanged as the chance that a round is considered at all, so aux rounds rarely draw a slow
level. This avoids a new per-kind vector.

**Gene.** `RoundGenes.slow`, a `Level`, drawn at `u+10` from the run's `slowLevelWeights` and applied per shard.
Per-shard genes (`ShardGenes`) are not extended in this minimal form; that is a possible later step.

**Who is marked.** The recipients outside the round's cut whose `AwaitingReply` still exists and is not slow: requests
with fate DELIVER, which stay pending, and DROP, which will time out. FAIL removes the awaiting, so those recipients
are not candidates. The cut's own members are excluded: their replies come in the window, and "slow" means the timer
fired before the reply. Candidates are ranked by the round's keyed order (`orderKey(ordSeed, m)`), electors only for
FAST_EXCLUDED and for ONE at PreAccept. The first `target` are marked.
- **Short** (fewer candidates than the target): mark them all, counted `short`.
- **Void:** one step down, counted `void`.

These are the conventions of catch-up.

**When.** In the round's window, after the cut's deliveries and with the fates. Window actions are enacted before
step 3 delivers any reply, so the tracker counts the delays before its quorum arrives and abandons the fast path when
the quorum is reached. This is one fixed timing; a "slow catch-up" at later events is not part of the minimal form.
`RoundEngine.Action` must accept a `Choice` (the `AwaitingReply`), not only an `InFlight`. Today's
`permits`/fallback logic generalises: SLOW is enacted only if `awaiting.verbs()` contains it, else counted `no-op`.

**The replies themselves** keep their fate: a pending request is still delivered later by catch-up, releases or the
drain, and its reply is heard as usual. The tracker then records a late success after a delay, as in a real slow
network.

**A round sent because of a slow mark** (a read retried at another replica, a fan-out) is a new `Round` (`Parts`
starts a new occurrence for a new send call). It gets its own event and genes, as any round does.

**Replaces** (with P1, in the re-baselining): `slowChance`, `minSlow`, `maxSlow`, `slowKey`, `Schedule.slow`,
`slowSeed`, `ScheduleDirector.considerSlow`, the SLOW/SLOW_REPLY parts and the SLOW operator. Until then both exist;
the old ones remain inert.

### Glossary entry (for `explainer/glossary.md`)

```
## slow-levels | Slow levels (soft timeouts)
- kind: gene
- match: `levels slow`
- params: slowLevelWeights, kindActivity
- code: RoundEngine#open, RoundEngine#slowMarks
- design: R-gaps §1
- see: cut, fate, level

At a round's event, its coordinator may be told that some recipients outside the cut are slow (their soft timer
fired before they answered): for PreAccept, up to FAST_EXCLUDED electors (enough that prompt replies cannot form a
fast quorum, so the coordinator takes the medium or slow path once a quorum answers), or ONE or ALL; for reads and
fetches the coordinator then asks another replica. The slow requests keep their fate and may still be answered.
**Randomised:** a level per round from `slowLevelWeights`, keyed by the round key (FAST_EXCLUDED only for PreAccept,
voids one step down); the replicas by the round's keyed order. Off by default (null).
```

### FeatureCoverage claim

```java
feature("slow-levels", " -schedule-params slowLevelWeights=0.5/0.2/0.2/0.1", 40, "slowLevelWeights"),
feature2("slow-levels-keys2", " -schedule-params slowLevelWeights=0.5/0.2/0.2/0.1", 40, "slowLevelWeights"),
```

The perturbation (halved or reversed weights) changes the level drawn. Because the draw is keyed and not taken from
the schedule's stream, a change shows that the engine reads the field (R-simplify P3). Add `OperatorEffect`'s check
that `LV_ROUND` still changes some child.

### Screen (arms: `slowLevelWeights` null vs 0.7/0.1/0.15/0.05; pass marks fixed now)

New counts needed (measurement only):
- **`levels slow abandoned fast path`:** the coordinator's PreAccept round completes on the medium or slow path (as
  QuorumAudit classifies coordinator outcomes) while at least one elector of some shard is marked slow and the
  fast path was not already ruled out by received rejects (fewer than `e + 1` rejecting electors).
- **`levels slow fast votes pending`:** the number of slow-marked electors whose request was still pending at that
  moment (votes in flight).

| measure | pass mark |
|---|---|
| `levels slow PA FAST_EXCLUDED enacted` per run, keys 1 | ≥ 0.3 |
| void + short as a share of PreAccept slow draws above NONE | ≤ 40% |
| `levels slow abandoned fast path` per run, keys 1 / keys 2 | ≥ 0.2 / ≥ 0.2 (off arm: 0 by definition) |
| of those, with at least one slow elector's vote still pending | ≥ 50% |
| medium paths taken (QuorumAudit MEDIUM, per 1,000 runs) | not down more than 10% |
| fast paths taken | reported, no mark (they are expected to fall; a fall above 50% relative is flagged for the user) |
| reads/fetches retried at another replica (`levels slow READ|AUX enacted` followed by a new round of the flow) | reported |
| common guards | as in section 0 |

---

## 2. G6: coordinator timeouts counted in round events

### Why

A request with fate DROP is lost. Its sender's `AwaitingReply` then waits for a timeout, and under levels the timeout
fires only in the liveness tail, at quiescence: 16.7 `tail AWAITING_REPLY` per run, picked from the director's
positional stream, which R-simplify P2 proposes to key. FAIL gives the other extreme, "told at once". The state in
between never occurs: a coordinator that gives up on a replica while other flows' rounds are still in progress, and
then retries, fails its coordination (`Timeout` and then, e.g., an invalidation proposal), or is overtaken. Real
timeouts fire at a time, not when nothing else is left to do.

### Mechanism

**Gene.** Per round, at its event, a timeout class for its requests with fate DROP:

| class | meaning |
|---|---|
| TAIL | as today: the timeout is left to the liveness tail |
| EVENTS | the awaited replies of the round's dropped requests time out `n` round events after this event |

`n = 1 + floor(u13 x HEAL_EVENTS)`, where u13 is the unit value of the `u+13` draw. This reuses the heal delay's
ladder (`RoundEngine.HEAL_EVENTS` = 16) and its unit draw, so timeouts and heals are measured in the same currency. (An
AT_ONCE class is omitted: FAIL already gives "at once".)

**Weights.** `timeoutDelayWeights` TAIL/EVENTS, default null (= TAIL always); screen value 0.5/0.5. The class is drawn
at `u+12`, `n` at `u+13`, keyed by the round key, so all dropped requests of one round time out together, the way a
coordinator's per-round timer would.

**Enactment.** At the event, for each DROP-fated request, register `requestKey(src, requestId)` with
`due = eventCount + n`. In `redecide`, a new step after 1a (node faults and heals), before the window:
- for each registration with `eventCount >= due` whose `AwaitingReply` is still in `choices.awaitingReplies`, return
  `Decision.of(awaiting, TIMEOUT, "levels timeout")`;
- one per decision, oldest due first; ties by the round's keyed order;
- registrations whose awaiting is gone (the coordination completed and dropped its callbacks) are discarded, counted
  `levels timeout no-op`.

This mirrors heals, which also fire within windows.

**Counted** as `levels timeout fired`, split by whether the flow is short (`RoundEngine.isShort` of the round: still
waiting for its quorum or reply level) or not.

**Scope.** Only the round's own fate DROP. Requests dropped by superseded remainders (their flow has moved on) and by
isolation (`lost`, timed out by `tail lost timeout` once the node is reachable) keep their tail timeouts. Either
could later take the same gene, but that is not part of the minimal form.

### Glossary entry

```
## timeouts | Coordinator timeouts (counted in round events)
- kind: gene
- match: `levels timeout`
- params: timeoutDelayWeights
- code: RoundEngine#timeoutsDue, RoundEngine#open
- design: R-gaps §2
- see: fate, releases, tail

A round's requests that its fate drops leave their sender waiting for replies that never come. With TAIL (the
default) the sender times out only once nothing else can happen; with EVENTS it times out a drawn number of round
events after the round's event, while other flows are still running, so a coordinator may give up on a replica,
fail or retry before the others finish.
**Randomised:** the class and the number of events (1 to 16, as heals) per round from `timeoutDelayWeights`,
keyed by the round key. Off by default (null: always TAIL).
```

### FeatureCoverage claim

```java
feature("timeout-delays", " -schedule-params timeoutDelayWeights=0.3/0.7", 40, "timeoutDelayWeights"),
```

### Screen (arms: `timeoutDelayWeights` null vs 0.5/0.5)

| measure | pass mark |
|---|---|
| `levels timeout fired` per run, keys 1 | ≥ 3 |
| of those, with the flow short (still waiting) | ≥ 30% |
| `tail AWAITING_REPLY` per run | down at least 25% against the off arm |
| decisions per run | not up more than 10% |
| coordinations failing with `Timeout` before quiescence (new count: the coordinator's failure callback runs with work still pending) | ≥ 0.3 per run |
| recoveries and invalidations begun (direct starts done, Inventory) | reported (expected up) |
| common guards | as in section 0 |

---

## 3. G1: a reply fate (brief)

**Why.** Under LEVELLED replies, a reply beyond its round's reply level is held pending (107.6 per run). It is later
heard through reply catch-up, a release or the drain, or dropped once the flow has moved on (superseded replies). No
gene expresses "the replica processed the request, and the reply is lost while its coordinator still waits": the
coordinator then times out, retries, or fails, although the replica's state has changed.

**Mechanism.** `RoundGenes.rfate`, a `Fate` drawn at `u+11` from `replyFateWeights` DELIVER/DROP (the `Fate` enum and
`lateFateWeights`' first two entries; FAIL is not offered for replies: a reply has no sender callback of its own
to fail). It applies only under `Replies.LEVELLED`, at step 3, where `shouldHear` returns false:
- DELIVER: the reply joins the pending set, as today;
- DROP: the reply is dropped (`levels reply fate drop`), and its request joins `lost` (`requestKey(dst, requestId)`),
  so the existing `tail lost timeout`, or G6's EVENTS class if on, times the awaiting out.

One draw per round, so all of a round's held replies share its fate, as requests outside the cut share theirs. The
replies the reply level makes the coordinator hear are never dropped. So the drop affects the coordinator only when
it needs more than its level: e.g. a reply level of ONE when the round needs a quorum, which makes the flow a waiter
whose replies are gone. That is the state sought; when the level already meets the quorum, the drop is the familiar
"processed, never heard".

Default null (off). Screen value 0.85/0.15, kept low because 0.15 of rounds losing all their held replies is already
strong. Text `replyFates <weights>`, round token `rfate=`.

**Glossary entry.**

```
## reply-fates | Reply fates
- kind: gene
- match: `levels reply fate`
- params: replyFateWeights
- code: RoundEngine#redecide
- design: R-gaps §3
- see: reply-levels, timeouts

Under levelled replies, the replies a round's coordinator does not hear at once are held (DELIVER) or lost (DROP):
a lost reply's replica has processed the request, but its coordinator never learns it and times out, while waiting
if it still needs the reply.
**Randomised:** one fate per round from `replyFateWeights`, keyed by the round key. Off by default (null).
```

**FeatureCoverage claim.** `feature("reply-fates", " -schedule-params replyFateWeights=0.7/0.3", 40,
"replyFateWeights")`. Its runs must draw LEVELLED replies, which about 70% of runs do. The claim's 40 runs give about
28 LEVELLED runs; raise the run count if the perturbation proves insensitive.

**Screen** (arms null vs 0.85/0.15; guards as in section 0):

| measure | pass mark |
|---|---|
| `levels reply fate drop` per run, keys 1 | ≥ 3 |
| of those, the flow short at the drop (lost while waiting) | ≥ 20% |
| `tail lost timeout` per run | up (reported) |
| decisions per run | not up more than 10% |

---

## 4. G5: another transaction's coordinator as a cut head (brief)

**Why.** Positions' probes could take "another transaction's coordinator" (`ReplicaKind.OTHER_COORDINATOR`) as a
round's single first recipient. Under levels, catch-up heads have that role (`Y_COORD`), but cut heads do not.
`P_COORD` is the sender of X's latest earlier round of another flow: often Y's coordinator in a recovery, but not for
a coordinator's own rounds. Reaching Y's coordinator first matters because that node has Y's state locally, and with
a privileged coordinator it votes for Y.

**Mechanism.** An eighth cut-head role, `Y_COORD`: the coordinators of other issued transactions sharing a key with
X, as `catchUpHead` computes them (`yCoords`, minus X's coordinator). It is appended to `RoundEngine.cutHead`'s role
list and to `CUT_HEADS`. With today's seven-weight `cutHeadWeights` it is never drawn, because the loop and `pick` run
over the vector's length, so the default is unchanged. With eight weights it is drawn among present roles, voided as
the others are (`void-absent`). Screen value 0.45/0.1/0.1/0.05/0.05/0.1/0.1/0.05, taking 0.05 from ANY. The text
uses the existing `levelsHeads` line with eight weights.

**Glossary.** Extend the `rank-heads` entry's role list:

> ... X's or P's coordinator, Y_COORD (the coordinator of another transaction sharing a key; drawn only with an
> eighth weight), WITNESS or !WITNESS of the latest round P ...

**FeatureCoverage claim.** `feature2("cut-head-y", " -schedule-params
cutHeadWeights=0.45/0.1/0.1/0.05/0.05/0.1/0.1/0.05", 100, "cutHeadWeights")`, at keys 2 so that some rounds have
unrelated transactions and the role is sometimes absent. The reversed perturbation puts 0.45 on Y_COORD.

**Screen** (arms seven vs eight weights; guards as in section 0):

| measure | pass mark |
|---|---|
| `levels cut head Y_COORD in cut` per run, keys 1 / keys 2 | ≥ 1.0 / ≥ 0.5 |
| Y_COORD void-absent, as a share of its draws | ≤ 60% |
| PreAccept deliveries at Y's coordinator before Y's own PreAccept event (QuorumAudit's order measures) | reported |

---

## 5. Order, cost and the batch

- **Implementation order for A**, by value: G3, then G6, then G1, then G5 (G5 is one weight and one role; it can
  go with any of them).
- **Shared plumbing:**
  - `Action` must accept an `AwaitingReply` (G3);
  - a due-list step in `redecide` (G6, also used by G1's drops when G6 is on);
  - the round-line tokens and run-level lines (section 0).
- **Cost.** About a day of A's work for all four. Each screen is two Inventory and two QuorumAudit runs of 1,500
  genomes, about 5 CPU-minutes per mechanism, plus the coordinator's control smoke.
- **Gates.** Each commit leaves the four Fingerprint lines identical except for the new `features` items. It also
  needs the five tests (the new glossary entries keep ExplainerSyncTest passing) and `BurnTest -s 1` unchanged.
- **Adoption** of any of them as a default belongs in levels-defaults generation 5, together with the re-baselining
  batch (R-simplify P1, P2), since adoption changes the defaults' schedule line.

---

## 6. G6 after its screen: the scope widened to lost messages, and the failed mark restated (2026-11-26)

**What happened** (A-control.md Status, 13:00 task; `bench/A-gaps/g6-*`). As built (`f7ae7c55`), G6 passed every mark
but one:
- passed: 8.2 timeouts fired per run, 77% of them while the flow was short; recoveries' `Timeout` failures before
  quiescence went from 0.083 to 0.435 per run; decisions per run fell 1.4%; all guards held;
- failed: `tail AWAITING_REPLY` per run fell 8.8% (keys 1) and 8.1% (keys 2), against a mark of at least 25%.

**Why the mark failed: my error in the mark, not a weakness of the mechanism.** The mark assumed that a round's
fate-DROP requests make up most of the tail's reply timeouts. They do not, for two reasons:
- Most of the awaitings that G6 times out (8.2 per run) are never timed out at all in the off arm. The tail stops
  once the work is complete (`ScheduleDirector.tail` returns before its timeout picks), so a dropped request whose
  coordination finished through other replicas is left awaiting when the run ends. Those timeouts were added, not
  moved, so the tail fell by only about 1.2 per run.
- The tail's 13 timeouts per run come mostly from sources outside G6's minimal scope: superseded remainders' drops
  (old rounds of flows that have moved on), replies lost to isolation (counted `tail lost timeout`, a separate
  category), and crashed flows (`tail crashed timeout`, 16.6 per run, also separate).

I should have split the tail's timeouts by source before fixing that mark. Under the rule that marks are not moved
after a run, G6 as built stays **not accepted**. What follows is a new proposal with marks fixed now, for a new
screen.

### Decision: widen the scope to lost messages, keep the rest in the tail

Each source of a coordinator waiting on a reply that will never come:

| source | today | in G6's scope? | why |
|---|---|---|---|
| a round's fate DROP (requests outside the cut) | G6 as built | **yes** (kept) | the gap's core case |
| G1's reply drops (processed, never heard) | G6 as built, via `lost` | **yes** (kept) | the same state, seen from the reply side |
| **a reply dropped because its sender (the replica) is isolated** (`isolated sender`, `lost.add` in `ScheduleDirector.prelude`) | the tail (`tail lost timeout`), only once nothing else can happen | **add** | a coordinator giving up on a partitioned replica *while the partition holds* is the protocol's ordinary failure case, and today it never happens: the tail runs only at quiescence, and by then heals have usually happened |
| a request from an isolated sender, or a reply to an isolated recipient (`ScheduleDirector.deliver`) | the tail, once the waiter is reachable | **add**, with the waiter rule kept | the waiter is the isolated node, so its timer fires once it is healed (A's `timeoutDue` already skips a waiter that is isolated); this keeps today's semantics, only keyed |
| superseded remainders' DROP (the flow has moved on) | the tail | no | the coordination they belonged to has moved to a later round, so its tracker no longer acts on the old round's failures; timing them out early changes timing, not protocol state. To be checked by the source counts below |
| crashed flows' awaitings (`tail crashed timeout`) | the tail, first | no | the coordinator is dead; these timeouts exist only so that its client learns to ask elsewhere (client liveness) |
| requests to an isolated recipient | FAIL at once | no (already immediate) | |

**How it is keyed (no new draw).**
- The message lost to isolation belongs to a round R: a request of R, or a reply to R's request.
- Its awaiting takes R's G6 genes: the class at `u+12` and `n` at `u+13`, from `timeoutDelayWeights`, keyed by R's
  round key (or R's explicit `to=`).
- `due = eventCount + n`, counted from the event count *at the loss*, not R's event, because isolation losses happen
  after R's event. G1's drops already do this.
- TAIL-class rounds, and messages of no round, keep today's tail timeout.

**Implementation (for A).**
- One helper, `lose(message)`, replaces the three `lost.add` sites (isolated sender in `prelude`, delivery to an
  isolated recipient in `deliver`, G1's drop in `RoundEngine.replyFate`). It adds to `lost` as now, and, if
  `timeoutDelayWeights` is set and the message has a round drawn EVENTS, also registers a `DueTimeout` at
  `eventCount + n`.
- `timeoutDue` already discards awaitings that are gone and skips isolated waiters.
- Both `lost` and `timeoutsDue` hold such an awaiting; whichever fires first removes it, and the other then finds it
  gone. The tail's lost-timeout pick already checks `lost.remove`; `timeoutDue` should `lost.remove` its key when it
  fires.

**Restorable.** A boolean `timeoutLost` (default true, read only while `timeoutDelayWeights` is non-null) switches the
isolation sources off, which gives back G6 exactly as built. With the weights null, nothing changes, so the
defaults' Fingerprints stay identical. It needs a FeatureCoverage claim, which the screen's third arm serves:

```java
feature("timeout-lost", " -schedule-params timeoutDelayWeights=0.3/0.7,timeoutLost=false", 40, "timeoutLost=false"),
```

The existing `timeout-delays` item claims `timeoutLost=true`. Its runs must include node faults; at the defaults
(`faultChance` 0.5), half of all runs do.

**Glossary (`timeouts` entry), appended sentence:**

> The same holds for messages lost to isolation (a reply from an isolated replica, or messages of an isolated node,
> once it is healed): they time out by their round's class, counted from the loss; `timeoutLost` false leaves them
> to the tail.

### Measurement needed first (measurement only, both arms)

Classify every TIMEOUT decision on an awaiting, and every registered loss:
- the source: FATE_DROP, REPLY_DROP, ISOLATED_REPLY, ISOLATED_WAITER, SUPERSEDED, CRASHED, OTHER;
- what decided it: `tail` or `levels`.

Counts: `timeout source <SOURCE> by <tail|levels>`, plus `timeout source <SOURCE> never` for awaitings still present
at the end of the run. Record the source at each loss site, whatever the weights are. Count-only: no decision
changes, so Fingerprints stay identical (A's measurement commit `87a3a434` did the same).

### Screen (fixed now, before any run)

Three arms, same commit, `screen2.sh` (warm-up 300) and `crr.sh`, keys 1 and 2, 1,500 genomes each:
- **off:** `timeoutDelayWeights` null;
- **as built:** `timeoutDelayWeights=0.5/0.5,timeoutLost=false`;
- **widened:** `timeoutDelayWeights=0.5/0.5`.

"In scope" means the sources FATE_DROP, REPLY_DROP, ISOLATED_REPLY and ISOLATED_WAITER.

| # | measure (widened against off, unless stated) | pass mark |
|---|---|---|
| M1 | in-scope timeouts decided by the tail, per run (the restated form of the failed mark) | down ≥ 30% at keys 1 and at keys 2 |
| M2 | `levels timeout fired` per run, keys 1; share fired while the flow is short | ≥ 3; ≥ 30% (unchanged) |
| M3 | ISOLATED_REPLY timeouts fired by `levels` per run, keys 1; of those, fired while the replica is still isolated | ≥ 0.3; ≥ 30% |
| M4 | recoveries' `Timeout` failures before quiescence, per run, keys 1 | ≥ 0.3 (unchanged) |
| M5 | decisions per run | not up more than 10% |
| G | the common guards (section 0) | as there |

Reported, with no mark:
- `tail AWAITING_REPLY` per run (the retired mark);
- `tail lost timeout`;
- the `never` counts per source;
- SUPERSEDED and CRASHED counts. These check the exclusions: if SUPERSEDED timeouts decided by the tail turn out to
  hit trackers that still act (to be seen as coordinator failures following them), that is a finding for a later
  widening, not part of this screen.

**Verdicts, fixed now:**
- **Widened accepted** if M1-M5 and the guards pass.
- **As built accepted instead** if the widened arm fails only M3, and the as-built arm passes M1 restricted to its own
  sources (FATE_DROP and REPLY_DROP, at least 30% down), M2, M4, M5 and the guards.
- **Otherwise G6 is not accepted**, and the failure is reported as it stands.

Any accepted form goes with G3, G5 and G1 into the generation-5 batch (the defaults' schedule line changes).
