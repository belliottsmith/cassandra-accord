# Track R: review of stall detection and the liveness tail (ROUND and SEQUENCE)

Owner: Track R (`worktrees/wt-R`, branch `track-R2`). Task: the coordinator, 2026-11-30 19:30 (the user's request).
Findings and proposals only; Track A implements. Measurement code `098bace5` (not to merge: `RoundEngine` census
under `-Dr.census=true`, experiment `-Dr.exp=callbacks`; Fingerprints identical: Scenario 3b97ed3b913d544d,
schedule 083921c2eb400c45, known-schedule 89c18d243ec7d15d, features 420248c767cc26ac). Bench `bench/R-tail/`
(`tot.py <regex> <files>`: per-run totals = share x conditional mean).

## Status
- 2026-11-30, session 8: **checkpoint.** Code read (`RoundEngine.redecide`, `Tail`, the waiter/anchor rules, `Seq`),
  4 Inventory runs (control, 300 runs warm-up 100, keys 1, baseline args; P = `placeCoord=LOW`, S3 =
  `late=SEQUENCE,placeCoord=LOW,restSupersededDrop=0.6`; PX, S3X = the same + `-Dr.exp=callbacks`). Keys 2 not
  run. Next (if wanted): the two small checks in section 5.

## Decisions
- A "tail decision" is one `Tail.tail` returns at the end of `redecide` (after every engine rule); an **episode**
  is a run of consecutive tail decisions (calls). The drain (after the work is complete) is counted separately.
- "Held" = in the engine's `pendingSet` (under SEQUENCE, also in a `Seq`). "Awaited by a callback" = a live
  `AwaitingReply` (its flow not crashed) whose request or reply is held (matched by request id and node).
- Held-out integrity: I read no fault switches; output filtered as the brief says. No sightings.

## 1. When the engine decides that nothing scheduled can proceed (both models)
`RoundEngine.redecide`, in order; each step returns if it acts:
0. prelude (`ScheduleDirector.prelude`): run budget, redraws, yielded local timeouts, crash and isolation drops.
1. new rounds become events (rounds repeated more than MAX_REPEATS=8 go to the tail's throttled list); armed
   crashes; faults and heals at anchors; G6 coordinator timeouts due; recovery starts at anchors; planned fetches.
2. the open window's next action. 3. client submissions (unless held by an anchor), messages of no round, replies
   (beyond the reply level deferred to `pendingSet`; under SEQUENCE into a reply `Seq`).
4. open the next queued event (SEQUENCE: due segments fire there, `arrivals`). 4a. dead crashes (IMMEDIATE).
6. liveness rules: rule D (oldest held message an unreached anchor needs), the waiter rule (oldest held message of a
   live flow's **latest** round that `isShort`), the drain (only once the work is complete), quiescent heals,
   held-coordinator fallback, recovery fallback (anchor never reached), **then `Tail.tail`**, then (only if the tail
   has nothing) unawaited releases "at quiescence".
`Tail.tail`: client told by a replica / client lost; **clock ADVANCE if possible**; crashed-flow timeouts; lost
timeouts; `unstall` (a keyed pick, **uniform over the categories present**: timeout an awaited reply, Waiting run,
Home run, local timeout) against a throttled release (`tailActionChance`); gated fetch; local timeouts.

So "nothing scheduled can proceed" means: window empty, no event queued, and no held message an anchor or a *short
latest round* needs. Held messages that no such waiter needs do not count (rule C, R-interleaving 14.3, the user's
decision: they arrive after the tail's timeouts, clock and progress-log runs). Under SEQUENCE a held segment's slot
is an event number, and events open only when rounds are sent; with the queue empty, only tail actions (and the
rounds they cause) move the event clock, so a segment due later fires only after the tail has acted.
`Seq` fires `at quiescence` never happen (0 per run): the tail always has something while the work is incomplete.

## 2. Held work while the tail acts (per run, keys 1, 300 runs)
| | P (ROUND) | S3 (SEQUENCE) |
|---|---|---|
| decisions / tail decisions / episodes | 1258 / 77.5 / 42.7 | 1309 / 72.3 / 40.2 |
| episodes starting with messages held | 38.3 (90%) | 36.2 (90%; 36.2 with future slots) |
| ... some held message awaited by a live callback | 29.8 (70%) | 34.4 (86%) |
| ... a live flow awaits a held reply and the waiter rule calls its round not short or not latest | 24.6 (58%) | 25.4 (63%) |
| Home runs (tail) / unplanned HOME flows sending BeginRecovery | 13.65 / 7.48 | 12.56 / 7.17 |
| drain decisions (after the work) | 15.6 | 41.6 |

**Finding 2a: design consequence, in both models, about the same in each.** The tail nearly always acts while
deliverable work is held, and SEQUENCE does not make this more frequent: episodes 40 vs 43, Home runs 12.6 vs 13.7,
tail-started BeginRecoveries 7.2 vs 7.5. The user's hypothesis (SEQUENCE's held slots make the director think the run
is stuck, so the tail fires more) is **refuted for frequency**. SEQUENCE's higher tail share comes from the **drain**
(41.6 vs 15.6 decisions): 21 of 170 segment firings per run (12%) come at the drain (slot beyond the run's last
event: the horizon estimate, `lateHorizonPerFlow` x planned flows, exceeds the events the run has). Those messages
are delivered after the work, so for the protocol they are lost: under SEQUENCE the effective loss is about the
fateWeights' DROP+FAIL plus about a tenth of DELIVER remainders. Bug-like (unintended), small; see proposal P3.

**Finding 2b: the waiter rule misses real waiters (a fidelity bug, effect small).** `isShort` asks for
max(protocol quorum, reply level) replies on the flow's latest round, but (i) AUX rounds count a quorum of 1, while
MaybeRecover's CheckStatus and the Waiting flows' Await need a quorum (CheckShards: ApproveIfQuorum; Await:
QuorumTracker); (ii) a PreAccept coordinator with a slow quorum still waits for the fast path; (iii) a flow's
superseded round can still be awaited. The top unseen waiters at episode starts (P): unplanned WAITING Await held,
"not short" 20.7; unplanned HOME / REC Commit held, "short (not latest)" 9.3 / 1.4 (S3: 16.3 / 22.3).
**Experiment X (`-Dr.exp=callbacks`: any held message a live callback awaits is released before the tail):** 35
callback releases per run, but Home runs 13.6 -> 12.4 (-9%) and tail BeginRecoveries 7.48 -> 7.02 (-6%) under ROUND;
12.5 -> 11.0 and 7.17 -> 6.43 (-10%) under SEQUENCE; drain 14.5 -> 6.8 (P), seq drain 19.6 -> 12.3 (S3). So the
misses explain about a tenth of the tail's recoveries, not the bulk.

## 3. Why so many recoveries come from the tail
progressLogChance is 0, so every Home run is the tail's. Per run (P): 13.65 Home runs over 4.8 distinct
transactions (2.8 each); every Home run's CheckStatus is an unplanned HOME flow (13.6), and **7.5 of them go on to
BeginRecovery** (A's "13 unplanned recoveries" counts the flows; about 55% become recoveries; repeats are the
protocol's: MaybeRecover reports a progress token, and the next run recovers if nothing moved). At the Home runs:
- **T's coordinator had crashed in 67%** (all Home runs: 9.2 of 13.65); not awaiting 19%; awaiting an unheld reply
  (dropped) 11%; **awaiting a held reply: 0.05 per run (≈0)**. The generator crashes 6.3 original coordinators per
  run (7.3 crashed flows).
- **T's planned recovery had always started** (anchor or quiescence fallback runs before the tail), and in 54% had
  ended (after AUX 0.87, Commit 0.77, BeginRecovery 0.73, Accept 0.37 per run); ended recoveries are those failed by
  fates and isolation (Recover failed Exhausted in 51% of runs, SimulatedFault 61%, Preempted 51%).
- **T's decision had been sent and every decision round had finished (fetch level DISSEMINATED) in 64%**; no
  decision sent (NONE) 34%. So most Home runs are at a home replica the decision never reached (dropped or failed
  by a fate), and the rest are transactions whose coordinator crashed and whose planned recoveries failed.
- Under SEQUENCE, at T's first Home run some of T's own messages are still held in 74% (ROUND 24%): the tail's
  recovery is sent while T's late messages wait for slots, which is A's R39 overtaking (4.5 vs 2.2 per run).

**Finding 3: design consequence, not a bug.** The tail's recoveries are the protocol's liveness path for what the
schedule deliberately breaks (coordinator crashes, failing fates on recovery and decision rounds), run by the tail
because progressLogChance is 0. They are unplanned in the sense of principle 2 (they fire "because nothing else
could"), and they are numerous because the schedule plans many crashes and failures and few successful recoveries.

## 4. The held-message data structure (the user's second question)
Per decision the engine scans: every in-flight message 3-5 times (`inFlight` set rebuild, round registration,
crash/isolation enforcement, the reply/submission pass, `anchorPending`'s submission pass); every held message 2-4
times (`retainAll`, `reservations` per held coordinator, `oldestPending` x2, `anchorPending`); every round of the
run (`parts.rounds`) for each flow's latest round in `oldestPending`, `fire`'s superseded check, `olderFirst`,
`preAcceptSent`; and under SEQUENCE every `Seq` per event (`arrivals`, `olderFirst`, `early`). In flight per decision
averages 25 (P) vs 55 (S3), held 11 vs 49 (A's `levels scan` counts); runs/s -8%.
**Why a list is kept:** fates and slots are *not* independent of other messages today. A cut segment tops each shard
up to a level counted over the round's witnesses at firing time (others' catch-ups and compositions change it), so
which held messages it delivers is decided then, by rank; the slot of segment k+1 is drawn when segment k fires
(from the events opened then, and the queue length); the superseded drop depends on whether the flow has moved on
then; liveness rules (waiter, anchor, rule E reservations, older-first) pull individual messages out early; crashes
and isolation remove them.
**What genuinely needs a search:** the liveness rules' dynamic predicates (a short latest round; an anchor's round
and side; rule E's X-PreAccepts to unvoted electors) and the top-up's witness count. None needs a scan of all
messages. Proposed structure (Track A; behaviour-preserving, Fingerprints identical if tie-breaks are kept):
- a **slot heap**: `PriorityQueue<Seq>` by (due, creation order), re-inserted when a segment fires (`arrivals` pops
  due ones instead of scanning `seqs`);
- **held index by round**: `Map<Round, LinkedHashSet<InFlight>>` (insertion = age order), plus `Map<Flow, Round>
  latestRound` maintained as rounds register (removes every `parts.rounds` scan), and a **dirty set** of rounds whose
  replies or latest status changed, so `isShort` is recomputed only for those; the waiter rule then takes the oldest
  over the (few) short latest rounds;
- **held index by wait key** (`requestKey`): matching awaited replies (G6 timeouts, the census, proposal P1) in O(1);
  by (transaction, kind, recipient) for rule D's "X's requests to its node" and rule E;
- **new-message delta**: classify only messages not seen before (`partOfMessage` already caches; an id watermark
  avoids the per-decision pass), and drop a crashed flow's held messages once, at the crash, instead of checking
  every message at every decision.
If the user's decision of 2026-11-29 is taken further (each late message's own keyed slot and fate, no top-up at
fire time), the held set becomes just the slot heap plus the round index for the rules.

## 5. Proposals (ranked; general; for Track A)
1. **P1 (bug fix, small): a waiter is any live coordination awaiting a held message** (the network's `AwaitingReply`
   set, flow not crashed), replacing `isShort`'s quorum estimate, which is wrong for AUX rounds and the fast path.
   Option `waiter=CALLBACK|SHORT` (legacy SHORT). Effect measured above: -6..-10% tail recoveries, drain halved,
   35 releases per run move from the tail into the rules. Screen: control clean, tail share, Q6, both orders,
   R39's overtaking (expected to fall), hard and @heldout2 groups (it changes when late messages land).
2. **P2 (principle 2, the main lever for the tail's recoveries): schedule the progress log.** The tail's Home runs
   (13.7 per run, 7.5 recoveries) are unplanned because progressLogChance is 0. Either give each (transaction, home
   node) a keyed Home-run gene (anchored like recoveries: after N events once undecided at that node, or at a level of
   its decision's reach), so the tail's Home runs become a counted fallback; or make the tail's category pick
   (uniform today, hard-coded) a named parameter `tailCategoryWeights`. Not a bug; a vocabulary gap.
3. **P3 (bug-like, small): the SEQUENCE horizon.** Fire segments whose slot passed the run's last event *before*
   the drain, i.e. at quiescence before the tail, in slot order, or measure the horizon from the run itself
   (e.g. rescale slots as unplanned flows add events). Measure: drained segments per run (21 -> ~0), effective loss.
4. **P4 (performance/clarity): the index structures of section 4**, behaviour-preserving.
5. **For the user, not a fix:** rule C (tail before unawaited held messages) is what makes late messages land after
   timeouts and recoveries in both models; SEQUENCE's slots add that a held segment due later waits for tail-caused
   events. If the user wants late messages to land *before* the tail more often, make that order a keyed per-message
   chance rather than a fixed rule.

## 6. Requests
None. Optional checks (each about 2 CPU-minutes): keys 2 for the table in section 2; P1 + P3 together on S3.

## 7. Open questions
- Should the drained tenth of SEQUENCE's late messages count as intended loss (then document it) or be fixed (P3)?
- Is P2's scheduled progress log wanted, given that progressLogChance 0 was chosen to keep the tail rare?
