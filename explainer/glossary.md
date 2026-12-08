# Glossary of the schedule director (source of the explainer's glossary)

<!--
How to edit: one entry per "## id | Title" heading, then metadata lines, then 2-4 sentences and a "Randomised:" line.
  - kind:    concept | rule | gene | tail | legacy | measurement   (measurement notes are hidden in the viewer by default)
  - match:   prefixes of decision categories and counted notes (the strings RoundEngine/ScheduleDirector pass to
             counts.merge / deliver / Decision.of); the longest matching prefix wins
  - params:  Schedule.Options fields (defaults and javadoc are read from the code; rows from plans/parameters.md)
  - code:    Class or Class#method in accord.test.impl.directed[.schedule]
  - design:  citations (R = git show track-R:plans/tracks/R-interleaving.md; A = plans/tracks/A-control.md)
  - see:     related entry ids
ExplainerSyncTest fails when a category, note or Options field has no entry, or an entry names something that no
longer exists. Adding a mechanism: add (or extend) one entry here; regenerate with ExplainerSite.
-->

## run | Run
- kind: concept
- params: coordinatorRoleWeights, electorateChance, electorateExcessWeights, electorateGenes, electorateEdit, voteChance, voteCountWeights, voteRoleWeights, voteRejectDrawChance, voteMaxRejectChance
- code: DirectedBurn#run, Genome#random, ScheduleConfig
- see: decision, flow, keyed-draws, oracles

One deterministic simulation of a small cluster (3-9 nodes, a few shards, 1-3 transactions on 1-2 keys) from a
**genome**: seeds, per-transaction plans and a schedule. A reproducer line (`DirectedBurn -config ... -genome L`)
replays it exactly. The clock is frozen except for timed work, so everything that happens is a director decision.
**Randomised:** replication factor, nodes and shards from the base seed; with `config schedule` (the default) the
schedule also draws the coordinators' roles and the electorates (proposal 8).
**Generations:** the schedule director's defaults are a generation (`-schedule-defaults <g>`, printed in every
reproducer). Generation 6 (the default; `Schedule.GEN6` over generation 5's field values) is late SEQUENCE with TOTAL
fates and the tail only after the schedule (`idle=JUMP`), placement LOW with S4bO's options, RUN crashes with per-run
laws (crash chances, the handoff/race structure, `recSameNodeChance`, the SHARED fate mode `fateSharedShare`
0.1/0.35/0.6 and the relation gene's MR weights), G6 in every run and electorate excess 1/1/2
(and `electorateEdit=READ`: the ELECTORATE mutation redraws an entry the run's shards read, not one of all 8);
generation 5 (the legacy) replays its reproducers. The benchmarks' workload (`ScenarioOptions.BENCH_OPTIONS`) is
1 key (`-keys 1`), 1-4 transactions (`-ops 1-4`) and blind writes (`-blind-writes 0/0.2/0.5`); a separate keys-2 bench set
(`BENCH_KEYS2_OPTIONS`, `-keys 2`, on `@keys2`: `ParallelBench -workload keys2`) keeps multi-key behaviour measured.

## decision | Decision (a step of the viewer)
- kind: concept
- match: `advance`, `end`
- code: DirectedSimulation#run, RoundEngine#redecide
- see: cheat-sheet, window

Each call the director picks one enabled choice: deliver, drop or fail a message, run a progress log entry, fire a
timeout, start a flow, or advance the clock. Local work then drains before the next call. Every decision has a
**category** (the rule that chose it) and the counted notes of how it was reached.
**Randomised:** not itself; it follows from the genes and keyed draws below.

## cheat-sheet | Cheat sheet: one decision of the levels model
- kind: concept
- code: RoundEngine#redecide, ScheduleDirector#prelude
- design: R §5, §6
- see: round-event, releases, tail

Each call, after the prelude (crash and isolation enforcement, yielded timeouts), `RoundEngine.redecide` takes the
first of the steps below that yields a decision. The steps are read from the numbered comments in `redecide` when
the site is generated.
**Randomised:** see each step's entries.

## flow | Flow
- kind: concept
- params: coordinatorCrashChance, secondRecoveryChance, competingRecoveryChance, firstRecoveryCrashChance, waitingChance, crossRecoveryChance
- code: Flow, Rounds, Schedule#random
- see: round, unplanned, direct-starts, anchors

A chain of rounds driven by one coordinator about one transaction: `T0.COORD` (the transaction's coordinator),
`T0.REC1` (its first recovery), `T0.W` (a Waiting fetch), or an unplanned flow. The schedule plans each flow's genes
(its crash's round index, a recovery's placement and entry point) before the run; its rounds' genes are keyed draws.
**Randomised:** which recoveries and fetches are planned, by the chances listed, per transaction.

## unplanned | Unplanned flows
- kind: concept
- match: `unplanned`
- params: unplannedChance
- code: ScheduleDirector
- see: flow

Flows the schedule did not plan (client polls, progress-log Home or Waiting runs, retries) get genes when they first
appear, so that nothing is delivered "unscheduled".
**Randomised:** a seeded draw keyed by the flow's label, with the run's options.

## round | Round and round key
- kind: concept
- code: Round, Rounds, RoundEngine#keyOf
- design: R §1, §4.3
- see: round-event, flow

One protocol step of one flow: the requests one coordinator sends for PreAccept, Accept, Commit/Stable, Apply,
BeginRecovery, CheckStatus, ... to every shard the step addresses. Its **key** is the flow's label, the kind's
abbreviation and its occurrence of that kind, e.g. `T0.COORD/PA#0`, `T0.REC1/BR#0`. Genes are keyed by it, so a
fast path turning slow keeps `CM#0`'s genes.
**Randomised:** no; the key is what the round's keyed draws are keyed by.

## round-event | Round event
- kind: concept
- match: `levels event placed`, `levels unrounded`
- code: RoundEngine#open, RoundEngine#redecide, RoundEngine#enqueue
- design: R §1, §5
- see: cut, fate, composition, catch-up, window, anchors

The moment the director takes a round's requests (the levels model has no positions: time advances by round events).
In order it resolves the round's **cut**, the **fate** of its other recipients, the **composition** and the
**catch-up** of earlier rounds' pending messages, and the **order** of the deliveries so decided (the window). Rounds
sent meanwhile are queued and opened after the window closes, so decisions never nest. **Event order:** every queued
event is inserted at a keyed position among the queued ones (the legacy first-sent-first-opened order was retired in
the cleanup pass). **Unrounded messages:** client submissions and messages of no round are delivered as they come
(under anchors, a later coordinator's submission is held until its anchor).
**Randomised:** by the round's genes (cut, fate, mode, reply, order seed), keyed by its round key; the event's queue
position, a keyed uniform draw.

## window | Window (decided, not yet enacted)
- kind: rule
- code: RoundEngine#open, RoundEngine#redecide
- design: R §5 step 4
- see: round-event, cut

The actions a round event decided, enacted one per decision before the next event opens: the before-group (catch-up
placed before), then the cut's deliveries interleaved with P-first and with-S deliveries by the order seed, then
drops and fails. The viewer lists the window's remaining actions.
**Randomised:** the order is `mix(ordSeed, round key, destination)`; the order seed is a round gene.

## cut | Cut
- kind: gene
- match: `levels cut`
- params: cutLevelWeights, preAcceptCutWeights
- code: RoundEngine#cutOf, Schedule#drawnRoundGenes
- design: R §2, §4.2
- see: level, rank-heads, fate, per-shard

The recipients a round reaches at its event, per shard, as a protocol level: ONE, QUORUM_1, QUORUM, FAST (PreAccept,
electors), ALL, RANDOM (a fraction), or NONE (PreAccept only: the sender's local delivery). The places are filled by
a keyed rank, led by drawn role heads. A cut met by the sender alone reaches one other (R 14.5.1).
**Randomised:** the level from `preAcceptCutWeights` (PreAccept) or `cutLevelWeights` (others; FAST zeroed), keyed by
`mix(levelsSeed, hash(round key))`; an explicit `cut` in the schedule text overrides.

## rank-heads | Rank heads (roles)
- kind: gene
- match: `levels cut head`, `levels catch-up head`, `levels recovery Y head`
- params: cutHeadWeights, cutHeadYCoordWeights, catchUpHeadWeights, recoveryYHeadWeights, recoveryCoordHeadWeight, neitherHeadChances, neitherQuorum
- code: RoundEngine#anchorHeads, Roles
- design: R §3, §15
- see: cut, catch-up

Which recipients a cut or top-up takes first: a role drawn among those present (ANY, ELECTOR, NON_ELECTOR, X's or P's
coordinator, WITNESS or !WITNESS of the latest round P; for cuts in a run with G5 on (`cutHeadYCoordWeights`, see `gaps`), Y_COORD: the coordinator of another
transaction sharing a key), then the keyed order. "drawn" / "in cut" / "void-absent"
notes say whether the role was present and enacted. With `neitherHeadChances` (off by default), a cut's head is first
NEITHER_COORD (members neither X's coordinator nor another key-sharing transaction's) at a chance for coordinators' and
for recoveries' rounds; with `neitherQuorum`, a recovery round's cut so headed is exactly a quorum in that shard.
**Randomised:** per round and shard from the weights, keyed by the round key (NEITHER_COORD by its own keyed draw).

## level | Levels (the vocabulary)
- kind: concept
- code: Levels
- design: R §2
- see: cut, catch-up, composition, reply-levels

Protocol thresholds of a round in a shard, read from the topology and electorate: ONE, QUORUM_1 (one short of a
quorum), QUORUM, SUSPECT_FAST and FAST (PreAccept, electors), ALL. A level already met is a **no-op**; one the shard
cannot express is **void** (renormalised away or one step down); one not reachable from the pending messages is
**short**. All are counted.
**Randomised:** each use draws its level from its own weights (the entries that use them).

## fate | Fate of the rest
- kind: gene
- match: `levels fate`, `levels deferred`
- params: fateWeights, fateSharedShare, fateFinalShare, fateSplitShare
- code: RoundEngine#open, RoundEngine#fateOf, Schedule#drawKey
- design: R §5 step 1
- see: pending-set, cut

The round's recipients outside its cut get the round's fate: DELIVER joins the pending set (deferred, aged by this
event); DROP drops now (the sender times out later); FAIL fails now (the sender is told at once).
**Randomised:** from `fateWeights`, keyed by the round key; per shard with per-shard genes.
**Fate structure per flow** (Track A R52, off by default): each planned flow draws a mode, keyed by its label:
FRESH (every round its own genes), SHARED (`fateSharedShare`: all the flow's rounds draw with the flow's key, so each
recipient keeps one rank, sequence and rest fate across them, e.g. a replica misses a whole recovery) or FINAL
(`fateFinalShare`: the flow's COMMIT and APPLY rounds share one key, the others FRESH) or SPLIT (`fateSplitShare`,
R54: two fates per recipient, one shared by the ballot rounds PreAccept, BeginRecovery/BeginInvalidation,
Accept/NotAccept and Commit/Stable/StableThenRead/CommitInvalidate, an independent one by Apply; others FRESH, e.g. a
replica that misses a recovery's ballot rounds but receives its Apply); text `fateModes s f [p]`. Blind
writes (scenario option `-blind-writes`: a share of writes read no keys, appended at apply) are a workload option.

## pending-set | Pending set
- kind: concept
- match: `levels reply deferred`
- code: RoundEngine#pendingSet
- design: R §1, §6
- see: catch-up, composition, releases, superseded

Sent, undelivered messages of fate DELIVER: requests outside their round's cut, and replies held by reply levels.
Each has an **age**, the round event that deferred it. Later round events decide them again (composition, catch-up);
otherwise the liveness releases deliver them, oldest first. Shown in the viewer with its age.
**Randomised:** no; membership follows from cuts, fates and reply levels.

## mode | Mode of a round
- kind: gene
- match: `levels mode`
- params: modeWeights, kindActivity
- code: RoundEngine#open
- design: R §4.3
- see: composition, catch-up

How much a round event involves earlier rounds: NONE (nothing), COMPOSE (compositions only), CATCH_UP (catch-up
only), BOTH (both), DRAIN (everything earlier first).
**Randomised:** active (not NONE) with `kindActivity[kind]` (NONE is decided only there, R-simplify.md O2), then the active mode from `modeWeights` (COMPOSE, CATCH_UP, BOTH, DRAIN), keyed by the round key.

## gaps | Gap mechanisms (per-run shares)
- kind: concept
- match: `gap `, `gaps on`
- params: gapShares
- code: Schedule#gaps
- design: R-gaps; A "The single re-baselining"
- see: slow-levels, rank-heads, reply-fates, timeouts

The four capability-gap mechanisms (G3 slow levels, G5 another transaction's coordinator as a cut head, G1 reply
fates, G6 timeouts counted in round events) are each on in a run with its share (0.5 each: all four in 1/16 of runs,
none in 1/16), at their screened weights. A run's text says which are on: the weights' lines are present.
**Randomised:** per run and mechanism, independently, keyed by the levels seed.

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

## timeouts | Coordinator timeouts (counted in round events)
- kind: gene
- match: `levels timeout`
- params: timeoutDelayWeights
- code: RoundEngine#timeoutDue, RoundEngine#open
- design: R-gaps §2
- see: fate, tail

A round's requests that its fate drops leave their sender waiting for replies that never come. With TAIL (the
default) the sender times out only once nothing else can happen; with EVENTS it times out a drawn number of round
events after the round's event, while other flows are still running, so a coordinator may give up on a replica,
fail or retry before the others finish.
**Randomised:** the class and the number of events (1 to 16, as heals) per round from `timeoutDelayWeights`,
keyed by the round key. Off by default (null: always TAIL).

## reply-fates | Reply fates
- kind: gene
- match: `levels reply fate`
- params: replyFateWeights
- code: RoundEngine#redecide, RoundEngine#replyFate
- design: R-gaps §3
- see: reply-levels, timeouts

Under levelled replies, the replies a round's coordinator does not hear at once are held (DELIVER) or lost (DROP):
a lost reply's replica has processed the request, but its coordinator never learns it and times out, while waiting
if it still needs the reply.
**Randomised:** one fate per round from `replyFateWeights`, keyed by the round key. Off by default (null).

## composition | Composition (P-first / S-first)
- kind: rule
- match: `levels composition`
- params: insideLevelWeights
- code: RoundEngine#compose
- design: R §1.1, §2.4
- see: catch-up, mode

For pending messages of an earlier round P to members of S's cut: deliver some **P-first** (before S's request at
that member, in S's window) until an inside level is met; the rest are **S-first** (stay pending). Notes read
`levels composition <kind S><<kind P> <level> ...`.
**Randomised:** the inside level per (S, P, shard) from `insideLevelWeights`, keyed by `mix(modeSeed(S), key(P), shard)`.

## sequence | Delivery sequence
- kind: gene
- match: `levels seq`, `levels idle jump`
- params: late, lateLengthWeights, lateHorizonPerFlow, restSupersededDrop, seqHeadRank, seqOlderFirst, seqClock, seqFate, idle
- code: RoundEngine#fire, RoundEngine#arrivals, RoundEngine#early, RoundEngine#olderFirst, RoundEngine#tailArrivals, Schedule#drawnSequence
- design: A "Late messages per message, and recovery placement"
- see: fate, pending-set, catch-up, releases

Under `late` SEQUENCE, a round's late part (its recipients outside the cut) follows the round's own sequence: 0 to 2
further cuts, each topping its reach up to a level, then the rest, which takes the round's fate (DELIVER, DROP or FAIL).
Each segment fires at a slot drawn uniformly over the round events left after the previous one (the run's horizon,
`lateHorizonPerFlow` x planned flows, estimates them); its deliveries go before the event's cut or with it. A liveness
rule that needs a held message brings the next segment forward (counted `early anchor`, `early waiter`, `at
quiescence`, `drain`); it never changes it. Catch-up and composition do not act (the drawn mode is NONE); deferred
replies follow one rest segment of their own. Options (off by default): `restSupersededDrop`, a request round's rest
that fires once its flow has moved on is dropped at that chance (rule B's analogue, `rest superseded drop|fate`), else
takes its fate; `seqHeadRank`, further cuts take the held messages in the cut's rank (its heads first);
`seqOlderFirst`, when a round of another flow of the same transaction (e.g. a recovery's) opens its event, each held
request of an earlier round of that transaction to a member of its cut (fate DELIVER, the earlier round still its
flow's latest) is delivered before the event's deliveries at that keyed chance (`levels seq older first <kind>:
delivered|kept`), so a request is rarely overtaken at its recipient by its transaction's later requests;
`seqClock=TAIL` (R-tail.md P3), the slots' clock counts the liveness tail's decisions as well as the round events
opened, and segments it brings due with no event to open fire at the window's head (`at tail slot`), so that fewer
segments whose slot lies past the run's last event wait for the drain (measured as `levels late end ...`: once, as
the work completes, the events opened against the horizon and the sequences still holding messages).
**Randomised:** the length from `lateLengthWeights`, the levels from the round kind's catch-up weights (without NONE),
each segment's slot by its u; keyed by the round key; text `seq=`.
Option `seqFate=TOTAL` (R-tail.md P5, the user's decision of 2026-11-30; off by default, RULES): a round's delivery
plan is complete when its round opens (its cuts at their slots, then its rest's fate at its own slot: DELIVER, else
DROP with its timeout or FAIL), so no liveness rule (anchor, waiter, callback) brings a sequence's segment forward: a
waiter waits for the next slot or times out, an anchor waits or falls back. The earliest due segment still fires when
nothing else can happen, and the drain at the end is unchanged; pair it with `seqClock=TAIL` so that slots past the
run's events fire between the tail's actions.
Option `idle=JUMP` (the user's decision of 2026-12-01: the tail acts only once the run's schedule is exhausted; off
by default, TAIL): when nothing scheduled can proceed before the work is complete, the clocks first jump to the
earliest scheduled slot left, a segment still holding messages or a registered coordinator timeout (G6) still awaited,
and what is then due fires (counted `at idle jump`, `levels idle jumps to a segment|to a timeout`), before quiescence
fallbacks and the liveness tail: fates are unchanged, only idle time is compressed, and the tail acts only when no
such slot remains. Under TAIL the tail acts first (its decisions moving the clock under `seqClock=TAIL`), and the
earliest due segment fires only once the tail has nothing to do.

## catch-up | Catch-up
- kind: rule
- match: `levels catch-up`
- params: catchUpPreAccept, catchUpAccept, catchUpCommit, catchUpAux, placeBeforeChance, levelsCatchUpOwn
- code: RoundEngine#catchUp
- design: R §1.1, §2.3, §5 step 3
- see: composition, superseded, level

For pending messages of an earlier round P to nodes outside S's cut: top P up to a level of its total reach, per
shard, each delivery placed **before** S or **with** S; the rest stay pending. Notes: `levels catch-up <kind P>
<level> no-op|enacted|short|void`.
**Randomised:** the level per (S, P, shard) from the weights for P's kind, keyed by `mix(modeSeed(S), key(P), shard)`;
before/with by `placeBeforeChance`, keyed alike.

## superseded | Superseded remainders
- kind: rule
- match: `levels superseded`
- params: supersededWeights
- code: RoundEngine#superseded
- design: R §14.3 rule B
- see: catch-up

When P's flow has moved on (P is not its latest round), P's pending messages are, at a later event, left pending
(LINGER), dropped (DROP) or all delivered (DELIVER), instead of a catch-up level.
**Randomised:** one keyed draw per (S, P, side) from `supersededWeights` (by P's kind and side).

## reply-levels | Reply levels
- kind: gene
- match: `levels reply`, `levels reply catch-up`
- params: replyImmediateChance, replyLevelWeights, replyCatchUpWeights
- code: RoundEngine#shouldHear, RoundEngine#replyCatchUp
- design: R §2.5
- see: pending-set

Replies are IMMEDIATE (delivered as they come, by keyed order) or LEVELLED per run. Under LEVELLED a round's
coordinator hears replies until its reply level is met; the rest are pending, and later events top them up (reply
catch-up).
**Randomised:** the run's reply mode from `replyImmediateChance`; a round's level from `replyLevelWeights`, keyed by
the round key.

## anchors | Anchors (starts relative to levels)
- kind: gene
- match: `levels anchor`, `levels anchor recovery`, `levels anchor fallback`, `rec same node as previous`
- params: recoveryAnchorWeights, coordinatorAnchorWeights, anchorAllChance, anchorUnrelatedChance, anchorOtherChance, faultAnchorWeights, otherAnchorWeights, anchorOtherCoordChance, otherCoordAnchorWeights, recSameNodeChance
- code: RoundEngine#anchorOf, RoundEngine#recoveryReady
- design: R §4.4, §15, §16
- see: direct-starts, suspect, fetches

A flow starts once a named round of another has reached a level (e.g. a recovery at `X/PA#0:del:SUSPECT_FAST`, a
second coordinator at `T0/PA#0:del:ONE`), in every shard or some shard. An anchor never reached falls back (early
when it can never be, else at quiescence), counted with why.
A recovery's anchor may be on another transaction's recovery rounds (`anchorOtherChance`) or, at
`anchorOtherCoordChance` (off by default), on another transaction Y's coordinator rounds (Y sharing a key with X; Y/PA
sent, delivered ONE or QUORUM, replies QUORUM, Y/AC delivered ONE by `otherCoordAnchorWeights`): X's recovery while Y
is mid-flight; void (the own draw) without such a Y. At `recSameNodeChance` (off in generation 5; generation 6 draws it per run, 0/0.1/0.2) a transaction's later
planned recovery (index 2 on) starts at the previous recovery's node once that one has started there (as a progress
log retries at its node; counted `rec same node as previous`, `... void`), else as placed.
**Randomised:** per flow, keyed by its label: the anchor from the recovery or coordinator anchor weights, all/any
shards by `anchorAllChance`.

## holds | The hold across a recovery
- kind: gene
- match: `hold drawn`, `hold held`, `hold released`, `levels release hold`
- params: holdChance, holdAllChance, holdKindWeights, holdReleaseWeights, holdInvalidationChance
- code: Relations#holds, RoundEngine#holdState, RoundEngine#holdsAtDecision, RoundEngine#fetchAnsweredSince, RoundEngine#invalidationHolds
- design: B-rules.md "(c), round search"; A-control.md "The hold across a recovery", "The hold's fetch release and invalidation holders"
- see: pending-set, relations

A planned recovery R of X may carry a hold (off by default: `holdChance` 0): the requests of one kind (PreAccept,
Accept/NotAccept or Commit/Stable, by `holdKindWeights`) of its holder (X's coordinator, or X's previous recovery)
are held to each recipient outside the round's cut (or, at `holdAllChance`, to every recipient but the sender) until
R's BeginRecovery or BeginInvalidation has reached that recipient; then delivered at once (stale: after R's promise).
A hold whose recipient R can no longer reach (R crashed, X complete, or R's request to it resolved otherwise) ends
unmet and its message rejoins the pending set; while live no other rule releases it, except at quiescence.
Two options (R74, off by default): `holdReleaseWeights` MET/AFTER_FETCH (default 1/0) draws a hold's release:
AFTER_FETCH releases the held request once the recipient's next fetch of the transaction is answered after it was
held (a reply delivered to it in a Waiting or Home flow's auxiliary round run there), whatever R's rounds did (counted
`hold released after fetch, R at/not at the recipient`); `holdInvalidationChance` makes the holder any flow of X other
than R that has sent a BeginInvalidation (its NotAccept or CommitInvalidate rounds; counted `hold held by invalidation`).
**Randomised:** per planned recovery, keyed by its label: whether it holds, the holder, the kind, the scope, the
release. Text `holds chance PA,AC,CM all [release=MET,AFTER_FETCH] [inv=chance]`.

## relations | The relation gene (steering relationships between conflicting transactions)
- kind: gene
- match: `relation request`, `relation void`, `relation anchor`, `relation head`, `relation focus`, `relation contrast`, `relation partner`, `relation start`, `relation PRIVILEGED_BLIND`, `relation NONE`, `relation trace`, `relation crash exempt`
- params: relLateBlindDecided, relLateBlindAccepted, relEarlyAboveDep, relEarlyAboveBlindDecides, relEarlyCommittedBlind, relBridge, relPrivilegedBlind, relFocusChance, relContrast, relVersion, relQuiesceHolds, relPartnerNoCrash
- code: Relations#compute, Relations#headsFor, RoundEngine#relationRequests
- design: R-coverage.md Part C; A-control.md "The relation gene"
- see: anchors, rank-heads

Per planned recovery R of X and key k of X shared with a conflicting planned transaction (either a write), a value
naming a relationship at R's quorum (off by default: all weights 0): LATE_BLIND_DECIDED (a later L, started at X's
PreAccept, reaches first the replicas X's PreAccept has not; R starts once L's Commit is delivered to one,
quorum-minus-one or all (its spread), its BeginRecovery ranking first one or all of L's deciders), LATE_BLIND_ACCEPTED
(R at L's Accept delivered to a quorum; L's Commit first outside R's promises; R first at L's acceptors), and
EARLY_ABOVE_DEP (an earlier E, X started at E's PreAccept, E's PreAccept first at X's voters; R at E's Accept delivered
to one or a quorum, first at E's acceptors); with a third Z (R56): EARLY_ABOVE_BLIND_DECIDES and EARLY_COMMITTED_BLIND
(E < X < Z; E's PreAccept held to each recipient until Z's has reached it, so E lands above t0(X) without X; R at E's
Accept delivered to a quorum, E's Commit first outside R's promises, or at E's Commit delivered to one) and BRIDGE
(X < Z < L; Z first at X's voters, L first where Z's PreAccept has been and X's has not; R at L's Commit); and
PRIVILEGED_BLIND (X's PreAccept first at all but L's coordinator; R at L's PreAccept delivered to one). The heads are knowledge-relative (REACHED/UNREACHED of another
transaction's phase), ranked first in the shard holding the key; the partner is a keyed choice by order, key and
kind, else the gene is void (counted, never replaced). A flow's anchor is set by the first gene naming it.
At `relVersion` 2 (R57, the default; 1 = R55-R56's, texts without the token): the LATE values hold X's PreAccept
from every recipient, and L's PreAccept from those X's has reached, until L has decided; R starts at a reachable
replica X's PreAccept has reached, as a Recover; R's anchor follows the partner's recovery rounds when its coordinator
can no longer reach the point; and R's partner is re-resolved by TxnId order once both are issued, if inverted.
At `relVersion` 3 (R59): R's anchor on the partner's Accept or decision counts any flow's rounds (a
decision also by Apply), unreachable only once the partner is complete (anchor text kind suffix `*`); and a relation
hold still live is released before any quiescence start. `relPartnerNoCrash` (off by default): a coordinator whose
decision a gene needs (LATE_BLIND_DECIDED's and BRIDGE's L, EARLY_COMMITTED_BLIND's E) does not crash (counted
`relation crash exempt`); text: a sixth `relations` token `noPartnerCrash`.
At `relVersion` 4 (R60, the default): the LATE values and BRIDGE also hold L's Accept from the recipients X's PreAccept
has reached until L has decided (an Accept's replies add deps). At `relVersion` 5 (R62, not the default): EARLY_ABOVE_DEP anchors R on E's
Commit delivered to one or quorum-minus-one (E's PreAccept deps are bounded by t0(E): X enters E's deps only at
Commit), R's BeginRecovery first at E's committed-not-stable replicas, E's decision rounds first outside R's promises. `relQuiesceHolds` (R60; texts without the token:
OLDEST, R59's) orders the releases before a quiescence start: OWN_FIRST (the default) first the holds of the flow the
release anchor waits on (its own messages), then the others; OWN_ONLY only those, the others kept through the
quiescence start (released by their anchor, or when nothing else can happen); OLDEST the oldest of any (counted
`hold released before quiescence starts own|other`); text: a `relations` token `quiesce=<value>`.
**Randomised:** per gene, keyed by R's label and k: the value (NONE at least 0.2; a focus run, `relFocusChance`, gives
one value 0.6), its spread and partner; a later key redraws without an earlier key's value at `relContrast`. Text
`relations w,w,w focus contrast`, explicit genes `relation <label> <k> <VALUE>[/<spread>] T<partner>`.

## run-profiles | Run profiles (metarandomised weights)
- kind: gene
- params: preAcceptCutProfileWeights, coordinatorAnchorProfileChance, coordinatorAnchorProfileWeights
- code: Schedule#preAcceptCutProfile, Schedule#preAcceptCutProfileIndex
- see: cut, anchors

A run first draws which weights it uses, so that no one setting is chosen for every run (swarm testing). It may draw
its PreAccept first-cut profile (PRIMARY = `preAcceptCutWeights`, HALF = its mean with `cutLevelWeights`, BASE =
`cutLevelWeights`) and whether its coordinator anchors use the alternative weights, whose seventh weight anchors a
coordinator on X's PreAccept delivered to a quorum (medium paths). The drawn weights are written to the schedule text
(`levelsCuts`, `anchors`), so a run replays as drawn.
**Randomised:** per run, keyed by `mix(levelsSeed, constant)`; on by default since levels defaults 4 (profiles
0.5/0.25/0.25, anchor profile chance 0.25); off (null, 0) under `-schedule-levels-defaults 3` and earlier.

## suspect | The suspect feature
- kind: gene
- match: `levels suspect`
- params: suspectChance, suspectWeights, suspectDeliverChance
- code: RoundEngine#suspectCut
- design: R §2.2, §4.5, §14.4
- see: anchors, cut

A recovery's first round built at the boundary of the fast-path inference: its quorum holds just enough fast votes
that it can neither confirm nor exclude X's fast path (variants FALSE_SUSPECT, SUSPECT, ABOVE, EXCLUDE, CONFIRM), with
any needed dissent arranged outside it.
**Randomised:** per recovery with `suspectChance`, keyed by its label; the variant per shard from `suspectWeights`.

## timestamps | Timestamp genes and TxnId skew
- kind: gene
- match: `levels timestamps`
- params: pairTimestampChance, pairTimestampWeights, txnIdSkewWeights
- code: RoundEngine#pairTimestamps, TxnIdSkew#choose, TxnIdSkew#offset
- design: R §16; A Results "Part 2, step 1"
- see: anchors, run-profiles

For a pair of transactions sharing a shard, at Y's PreAccept, each shared replica's proposal is raised above X's
TxnId (HIGHER), X's above Y's (LOWER), or left natural, by injecting MaxConflicts. Off by default (chance 0).
**Randomised:** per pair with `pairTimestampChance`; per replica from `pairTimestampWeights`.
**TxnId skew** (off by default, null `txnIdSkewWeights`): the scenario issues TxnIds from a logical clock, 100 apart per planned transaction in the order coordinators start, so
under levels TxnId order equals send order except for the TxnId order gene. With a skew scale, each node adds a keyed
offset in [0, scale) to the timestamps it issues (TxnIds and executeAt proposals), as a coordinator's HLC skew, so a
later-sent PreAccept may carry the lower TxnId. The run's scale is in the schedule text (`levelsSkew`).
Randomised: per run, the scale among 0/100/250/600 by `txnIdSkewWeights`, keyed by `mix(levelsSeed, constant)`;
per node, its offset keyed by `mix(levelsSeed, node id)`. Off by default (null).

## crashes | Crash points and crash reply levels
- kind: gene
- match: `levels crash`, `crash `, `crashed`, `coordinations ended`
- params: crashReplyWeights, crashEndsCoordination, crashNodeChance, deadCrashAt, crashModel, crashLaw, coordCrashMax, coordCrashMode, coordCrashMin, crossCrash, recCrashSuccessorOnly, handoffCrashChance, recCrashLow, laws, recCrashMax, recCrashMode, recCrashMin, recCrashPerDoubling, recoveryCrashDecay, crashChanceCap
- code: RoundEngine#fireArmedCrashes, RoundEngine#fireDeadCrashes
- design: A "Crash reply levels", "Medium paths and dead crashes"
- see: flow, node-faults

A flow with a crash gene crashes after its k-th round is sent, once it has heard a drawn reply level of it (NONE: at
the send; ONE; QUORUM_1; QUORUM; FAST; ALL). A crash at a round the flow never sends fires at its last round (dead
crashes). A crash may also take the node down (`crashNodeChance`).
A crash at a slot its flow never sends (a dead crash) fires once nothing of the flow is in flight (`deadCrashAt` IMMEDIATE, legacy) or only once the director and its tail have nothing else to do (QUIESCENT: not between a coordinator's last reply and its next send).
Which flows get crash genes (`crashModel`, generation only): LEGACY, each original coordinator at
`coordinatorCrashChance`, drawn again for a transaction that interleaved recoveries give a recovery (about 0.675 per
transaction), and a recovery followed by another planned at `firstRecoveryCrashChance` (at the defaults about 7.4
crashed flows per run at the control configs, 6.4 of them original coordinators). RUN (per transaction, the user's
decisions of 2026-12-01, off by default; meta-randomised): each run draws the original coordinators' crash chance and
the first recoveries' by `crashLaw`: TRIANGULAR (default) triangular over [`coordCrashMin` 0, `coordCrashMax` 0.9]
with mode `coordCrashMode` 0.25, and over [0, `recCrashMax` 0.3] with mode `recCrashMode` 0.02 (a high maximum, modest rates
most often); DOUBLING (21ef6526's, then with coordCrashMax 0.6) uniform over [0, `coordCrashMax`] (capped at
`crashChanceCap`) and, for recoveries, between `recCrashMin` and `crashChanceCap` with each doubling
`recCrashPerDoubling` times as likely as the previous. Each transaction's coordinator crashes at its chance (drawn
once); its k-th planned recovery (any, the last included) at the first's chance times decay^(k-1), the decay uniform in
[0, min(0.9, 2 `recoveryCrashDecay`)]. Two structural options of RUN (Track A R50, off by default) reproduce LEGACY's
shape: `crossCrash` (interleaved recoveries crash a live coordinator at the run's chance first, LEGACY's second draw)
and `recCrashSuccessorOnly` (only a recovery followed by another planned one crashes, so a recovery's crash is a
handoff to a planned successor); `recCrashLow` is the recoveries' triangular lower bound (0). `handoffCrashChance` (negative: the first recoveries' chance) is a handoff's own crash
chance under `recCrashSuccessorOnly`. **Per-parameter laws** (`laws`, Track A R51, off by default; class `Laws`):
`name:spec+name:spec...` draws, in every run and before its other draws, each named float parameter from its law
(`lo/mode/hi` triangular, tapering to zero at both ends; `lo/hi` flat; `v` fixed) and each named boolean (a
structural option) as a per-run coin with its share; the drawn values are the schedule's `laws` line (texts replay
without the laws; mutations use them); a crash chance with a law is not redrawn by `crashLaw`. (Until 2026-12-01 RUN drew per-run targets divided over the transaction count.)
Unplanned flows never draw crashes.
**Randomised:** crash and slot from `coordinatorCrashChance` and the flow's genes; the reply level from
`crashReplyWeights`, keyed by the flow's label.

## node-faults | Node faults (isolation and heal)
- kind: gene
- match: `levels isolate`, `levels heal`, `levels fault`, `isolated sender`, `levels cut isolated`, `levels drain isolated`, `levels reply isolated`
- params: faultChance, maxFaults, healChance, targetWeights, faultLateChance, faultRecoveryWeights, faultCountWeights
- code: RoundEngine#faultsAndHeals
- see: crashes

A node is isolated (its requests fail or drop, replies to it are lost) at an anchor relative to a flow (its
coordinator, a recipient, a recoverer, any), and healed after a number of round events. A delivery to an isolated
node becomes a fail or drop (`... isolated fail|drop`).
**Randomised:** up to `maxFaults` per run with `faultChance`; targets from `targetWeights`; heal with `healChance`.

## data-store | Timed data store
- kind: concept
- code: TimedDataStore#wrap
- see: run, crashes

Off by default: every data-store operation (a list read or write) is a task on its command store's queue, run in
order at the same instant. With scenario option `-data-latency` (Track BC, proposal 20; a law `v|lo/hi|lo/mode/hi`
of the genome's chance per operation) an operation instead runs on the node's scheduler after 1 to the genome's
maximum milliseconds (`-data-latency-ms`, a law; default 100), so it completes at a later clock advance, after other
decisions and out of order with the store's other work (a replica's own read can race an Apply). Bootstrap fetches
are not delayed.
**Randomised:** chance and maximum per genome, each delay per operation (a stream of its own).

## bank | Bank workload
- kind: concept
- code: BankOracle#onResult
- see: run, data-store

Off by default: the workload is the list workload alone. With scenario option `-bank` (Track R Part F; a law
`v|lo/hi|lo/mode/hi` of the genome's share) a transaction is instead a bank operation on the same keys (accounts):
a transfer (2 to `-transfer-keys` accounts, deltas summing to zero; blind or read-modify-write, `-bank-blind`) or an
audit (a read of every account, `-bank-audits`). The deltas exist only in the oracle (a list value's delta), so the
protocol sees list operations; the oracle checks every read for atomic visibility of each transfer and every read of
all accounts for a conserved total. `-bank-final-audit true` adds a last, uncontrolled audit, held back from the
director until every other transaction's client has its outcome.
**Randomised:** the shares per genome, then each transaction's kind and accounts (a stream of their own).

## per-shard | Per-shard genes
- kind: gene
- match: `levels per shard`
- params: perShardChance
- code: Schedule#drawnRoundGenes, RoundEngine#cutOf
- design: R §4.7
- see: cut, fate

A multi-shard round's shards after the first may draw their own cut, fate and reply level, so that a decision can
straddle shards (reach a quorum in one and not another).
**Randomised:** with `perShardChance` per round; then per shard as the round's genes.

## releases | Liveness releases
- kind: tail
- match: `levels release`, `levels drain`, `release throttled`
- params: waiter
- code: RoundEngine#oldestPending, RoundEngine#anchorPending, RoundEngine#oldestAwaitedByCallback
- design: R §6, §14.2-14.4
- see: pending-set, tail

Work conservation: when nothing else is decided, release the oldest pending message an anchor needs ("release
anchor"), else one a waiter needs (a flow whose latest round is short of its quorum or reply level: "release
waiter"), else, only when the tail has nothing to do, any ("release unawaited"). At the end the rest are drained.
Option `waiter=CALLBACK` (off by default; R-tail.md P1): after the waiter rule, the oldest held message whose reply a
live coordination awaits (a registered callback, its flow not crashed: a status check's or an Await's full quorum, the
fast path's votes, a superseded round still awaited), "release callback" (`levels release callback by <kind>
request|reply`; under SEQUENCE its sequence's next segment, `early callback`).
**Randomised:** no: oldest first, ties by keyed order.

## tail | Liveness tail (prelude and tail)
- kind: tail
- match: `tail `, `schedule local timeout`, `client `, `levels home `
- params: tailActionChance, progressLogChance, localTimeoutChance, homeCoordChance, homeRuns, homeRunChance, homeRunSpread, homeRunMax, homeProtocolShare
- code: Tail#tail, ScheduleDirector#prelude
- see: releases

Inherited from the positions model: timeouts of crashed or lost requests, progress log runs, the coordinators'
local timeouts (live: a LocalExecute timeout fires as soon as it is registered, about 1.6 per run), the clock, and
telling clients their outcome from a reachable replica. Repeated rounds (retry loops) are throttled here.
With `homeCoordChance` below 1, a Home progress log run is at a node coordinating a key-sharing transaction only at that keyed chance when another node's entry exists (`tail home at ...` counts where they run).
Option `homeRuns=GENES` (R-tail.md P2, the user's decision of 2026-11-30; off by default, TAIL): Home progress log
runs become scheduled genes, drawn lazily by keyed hashes as a planned transaction's Home entries appear: its j-th run
is planned at `homeRunChance` (at most `homeRunMax`; once one is not, its scheduled runs end), its slot uniform over the
next `homeRunSpread` ticks of a clock of round events opened and tail decisions, its node by a placement role drawn from
`placeWeights` as a recovery's (placeCoord=LOW and placeAway apply) among the reachable nodes holding its entry (a
void role falls back as a recovery's: a holder coordinating nothing sharing a key, else not X's coordinator, else it). The
tail then runs Home entries of transactions with scheduled runs pending only at `homeProtocolShare` (a keyed coin per
pick, the protocol's own choice) or when it has nothing else, and as before once they end (counts `levels home ...`,
`tail home protocol share`, `unplanned flow HOME from <origin>`, `unplanned HOME recovered from <origin>`).
**Randomised:** tail actions against throttled releases with `tailActionChance`, keyed: every pick of the tail (its benign actions too) is the least hash of the tail seed, the candidate's stable key and the pick's number (R-simplify.md P2).

## direct-starts | Direct starts of recoveries
- kind: gene
- match: `direct `, `schedule start direct`
- params: placeWeights, placeCoord, entryWeights, invalidateHomeWeight, placeAwayFromCoords
- code: Starts#directStart, Roles
- design: A "A2 as built", "Recovery placement by role", "Direct Invalidate's shard"
- see: anchors, flow

The director starts a planned recovery itself, at a node chosen by a role gene (X's coordinator, intersection,
witness of one side, neither), through `Recover`, `Invalidate`, `PrepareRecovery` or `MaybeRecover`, by what the
start node knows. With `placeAwayFromCoords`, BOTH, X_ONLY, Y_ONLY, NEITHER and the void fallback avoid every coordinator of a key-sharing transaction.
**Randomised:** the role from `placeWeights` (under `placeCoord` LOW, X's original coordinator is a role of its own, X_COORD, at NEITHER's weight, and excluded from the others and, unless it is the only witness, from the void fallback; recovery rounds' cut heads name it at `recoveryCoordHeadWeight`); the entry point from `entryWeights` (one row of four per start knowledge: witness, unseen, neither; drawn once, R-simplify.md O8); keyed by the flow (its start index).

## fetches | Fetches and sources
- kind: gene
- match: `fetch `, `levels anchor fetch`
- params: fetchChances, fetchPhaseWeights, sources, fetchSourceWeights, readSourceWeights, awaitSourceWeights
- code: RoundEngine#fetchStart, Sources
- design: A "Fetch chances by phase"; R §4.6
- see: anchors, flow

A planned Waiting fetch starts at its anchor through a progress log run at its node; it is planned at the
transaction's phase with that phase's chance. Sources (opt-in) let the director choose which replica a fetch, read or
await asks.
**Randomised:** the anchor's phase from `fetchPhaseWeights` (keyed); the tail's gate by `fetchChances`; sources from
their weights when `sources` is SORTER.

## keyed-draws | Keyed draws and genes
- kind: concept
- code: Schedule#drawnRoundGenes, Schedule#toText, Mutations
- design: PLAN §1 principle 4; R §4
- see: round, schedule-text

A **gene** is a value in the schedule (its text form); a **keyed draw** is a pure function `mix(seed, stable key)`
of a run seed and a stable key (a round key, a flow label, a pair), never a position in a random stream. So a
mutation changes only what it touches, and replays are exact. Explicit genes in the text override the draw.
**Randomised:** every draw above is keyed; the viewer shows a round's genes with their source ("keyed draw" or
"explicit").

## schedule-text | Schedule text
- kind: concept
- code: Schedule#toText, Schedule#parse
- see: keyed-draws

The genome's schedule as text: run-level lines (`delivery LEVELS <seed> <weights>`, `replies`, `anchors`, ...;
present only when not the defaults) and one `flow` line per planned flow with its `slot` lines. The viewer shows it
in the run panel.
**Randomised:** drawn from the schedule seed when the genome is created.

## oracles | Oracles and detection
- kind: concept
- code: ChosenValues, ReplicaAgreement, RecoveryConformance, FaultBench
- see: run

Checks that report a protocol violation: values decided against values that may already be chosen
(`ChosenValues`), replicas' agreement on executeAt, deps and data (`ReplicaAgreement`), the burn test's verifier,
liveness (`-liveness-detects`), and the opt-in conformance oracle (`-conformance true`). A detection counts only if
the same genome passes with the faults off. `-hard-oracles true` turns off the oracle features written for a specific
known fault (conformance rules RR8 and RA2, `ReplicaAgreement`'s REJECTED executeAt check, `MaxConflictOracle`), to
confirm what is found without tuned oracle assistance (`RecoveryConformance.Provenance`, plans/tracks/B-rules.md).
**Randomised:** no.

## measurement | Measurement notes
- kind: measurement
- match: `levels gap`, `levels overlap`, `levels PA `, `levels anchor coordinator X`, `levels anchor reached through a release`, `levels late `, `direct placed at`, `levels scan `, `levels part `
- code: RoundEngine#count, Inventory, QuorumAudit
- see: decision

Counts kept for Inventory and QuorumAudit (order gaps between transactions, overlaps of their rounds, how PreAccepts
were delivered; how much of a round's late part has arrived 1, 2, 4 and 8 events on, and whether a narrow PreAccept
stays narrow; recoveries placed at X's coordinator; `levels scan`: messages in flight and held pending, summed over
decisions, the director's per-decision scan lengths; `levels part`: where a recovery's heard quorum gained a coordinator). They describe a decision; they do not decide anything. Hidden in the viewer unless asked for.
**Randomised:** no.

## positions | Positions model (retired)
- kind: legacy
- see: keyed-draws

History: the model before the interleaving model (slots' early and late parts at positions in [0, 1], with probes,
late replies, scatter and slow replies), retired in Track A's removal and its genes in the re-baselining
(generation 5, R-simplify.md P1).

## meta | Meta-randomised options
- kind: concept
- params: metaChance, metaModels, metaExclude, metaGroupChance
- code: Meta
- see: run-profiles

Swarm testing: with `metaChance`, a run first draws the options it draws its schedule with (which features it uses at
all, and at what density: crashes, faults, heals, fates, local timeouts, recoveries, Waiting fetches).
**Randomised:** per run, from the schedule seed.
